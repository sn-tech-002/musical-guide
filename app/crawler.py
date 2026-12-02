"""Queue-based, resumable, polite crawler. State lives in PostgreSQL, so restarts continue jobs."""
from __future__ import annotations

import asyncio
import logging
import re
from urllib.parse import urlsplit

import aiohttp

from .config import Config
from .db import Database
from .extractors import analyze, classify, Found
from .net import FetchError, Net, Transient, is_texty
from .security import UnsafeURL, normalize_url, same_site, source_key, validate_url

log = logging.getLogger(__name__)

CLAIM_SQL = """
UPDATE crawl_queue SET state='processing', attempts=attempts+1
WHERE id = (SELECT id FROM crawl_queue
            WHERE job_id=$1 AND state='pending' AND (not_before IS NULL OR not_before<=now())
            ORDER BY depth, id LIMIT 1 FOR UPDATE SKIP LOCKED)
RETURNING id, url, depth, attempts
"""
UPSERT_SOURCE = """
INSERT INTO video_sources(website_id,page_url,video_url,source_key,cdn_domain,video_type,format)
VALUES($1,$2,$3,$4,$5,$6,$7)
ON CONFLICT (website_id, source_key) DO UPDATE SET
    last_seen=now(),
    video_url=EXCLUDED.video_url,
    status=CASE WHEN video_sources.status='expired' THEN 'pending' ELSE video_sources.status END,
    attempts=CASE WHEN video_sources.status='expired' THEN 0 ELSE video_sources.attempts END
RETURNING (xmax = 0) AS inserted
"""
UPSERT_PAGE = """
INSERT INTO pages(website_id,url,depth,state,http_status) VALUES($1,$2,$3,$4,$5)
ON CONFLICT (website_id,url) DO UPDATE SET state=EXCLUDED.state, http_status=EXCLUDED.http_status,
    last_checked=now(), depth=LEAST(pages.depth, EXCLUDED.depth)
"""


class Crawler:
    def __init__(self, db: Database, net: Net, cfg: Config, notify) -> None:
        self.db, self.net, self.cfg, self.notify = db, net, cfg, notify
        self.tasks: dict[int, asyncio.Task] = {}
        self.rules = None  # set by main: CdnRules

    # ---------- control ----------
    async def start(self, website_id: int, mode: str = "full") -> str:
        web = await self.db.fetchrow("SELECT * FROM websites WHERE id=$1", website_id)
        if not web:
            return "Website not found."
        active = await self.db.fetchrow(
            "SELECT id,status FROM scan_jobs WHERE website_id=$1 AND status IN ('running','paused') "
            "ORDER BY id DESC LIMIT 1", website_id)
        if active:
            return ("A scan is already running for this site." if active["status"] == "running"
                    else "A scan is paused for this site. Use ▶️ Resume Scan.")
        depth = web["max_depth"] if web["max_depth"] is not None else int(
            await self.db.setting("max_depth", str(self.cfg.default_max_depth)))
        job_id = await self.db.fetchval(
            "INSERT INTO scan_jobs(website_id,mode,status,max_depth) VALUES($1,$2,'running',$3) RETURNING id",
            website_id, mode, depth)
        seeds = [(web["base_url"], 0)]
        if mode == "incremental":
            rows = await self.db.fetch(
                "SELECT url, depth FROM pages WHERE website_id=$1 AND (depth<=1 OR state<>'done')", website_id)
            seeds += [(r["url"], min(r["depth"], 1)) for r in rows]
        await self._enqueue(job_id, seeds)
        self._spawn(job_id)
        label = "Incremental re-scan" if mode == "incremental" else "Scan"
        return f"▶️ {label} started for {web['host']} (depth {depth})."

    async def pause(self, website_id: int) -> str:
        n = await self.db.fetchval(
            "WITH u AS (UPDATE scan_jobs SET status='paused' WHERE website_id=$1 AND status='running' "
            "RETURNING 1) SELECT count(*) FROM u", website_id)
        return "⏸️ Scan paused. Progress is saved." if n else "No running scan for this site."

    async def resume(self, website_id: int) -> str:
        job = await self.db.fetchrow(
            "SELECT id FROM scan_jobs WHERE website_id=$1 AND status='paused' ORDER BY id DESC LIMIT 1",
            website_id)
        if not job:
            return "No paused scan for this site."
        old = self.tasks.get(job["id"])
        if old and not old.done():
            await asyncio.wait({old}, timeout=60)
        await self.db.execute("UPDATE scan_jobs SET status='running' WHERE id=$1", job["id"])
        self._spawn(job["id"])
        return "▶️ Scan resumed."

    async def pause_all(self) -> None:
        await self.db.execute("UPDATE scan_jobs SET status='paused' WHERE status='running'")
        tasks = [t for t in self.tasks.values() if not t.done()]
        if tasks:
            await asyncio.wait(tasks, timeout=60)

    async def resume_interrupted(self) -> None:
        for r in await self.db.fetch("SELECT id FROM scan_jobs WHERE status='running'"):
            log.info("Resuming interrupted scan job %s", r["id"])
            self._spawn(r["id"])

    async def shutdown(self) -> None:
        for t in self.tasks.values():
            t.cancel()
        await asyncio.gather(*self.tasks.values(), return_exceptions=True)

    def _spawn(self, job_id: int) -> None:
        if job_id in self.tasks and not self.tasks[job_id].done():
            return
        self.tasks[job_id] = asyncio.create_task(self._run(job_id), name=f"scan-{job_id}")

    # ---------- job runner ----------
    async def _run(self, job_id: int) -> None:
        try:
            job = await self.db.fetchrow("SELECT * FROM scan_jobs WHERE id=$1", job_id)
            web = await self.db.fetchrow("SELECT * FROM websites WHERE id=$1", job["website_id"])
            await self._seed_sitemaps(job, web)
            n = int(await self.db.setting("concurrency", str(self.cfg.crawl_concurrency)))
            await asyncio.gather(*[self._worker(job_id) for _ in range(max(1, n))])
            row = await self.db.fetchrow("SELECT status FROM scan_jobs WHERE id=$1", job_id)
            left = await self.db.fetchval(
                "SELECT count(*) FROM crawl_queue WHERE job_id=$1 AND state IN ('pending','processing')", job_id)
            if row and row["status"] == "running" and left == 0:
                await self.db.execute("UPDATE scan_jobs SET status='done', finished_at=now() WHERE id=$1", job_id)
                await self.db.execute("UPDATE websites SET last_scan_at=now() WHERE id=$1", web["id"])
                j = await self.db.fetchrow("SELECT pages_scanned, sources_found FROM scan_jobs WHERE id=$1", job_id)
                await self.notify(f"✅ Scan finished for {web['host']}\n"
                                  f"Pages: {j['pages_scanned']:,} · new video sources: {j['sources_found']:,}")
        except asyncio.CancelledError:
            raise
        except Exception as e:
            log.exception("Scan job %s crashed", job_id)
            await self.db.execute("UPDATE scan_jobs SET status='paused', last_error=$2 WHERE id=$1",
                                  job_id, type(e).__name__)
        finally:
            self.tasks.pop(job_id, None)

    async def _worker(self, job_id: int) -> None:
        while True:
            status = await self.db.fetchval("SELECT status FROM scan_jobs WHERE id=$1", job_id)
            if status != "running":
                return
            row = await self.db.fetchrow(CLAIM_SQL, job_id)
            if not row:
                left = await self.db.fetchval(
                    "SELECT count(*) FROM crawl_queue WHERE job_id=$1 AND state IN ('pending','processing')", job_id)
                if not left:
                    return
                await asyncio.sleep(0.5)
                continue
            try:
                await self._process(job_id, row)
            except asyncio.CancelledError:
                await self.db.execute("UPDATE crawl_queue SET state='pending' WHERE id=$1", row["id"])
                raise
            except Transient as e:
                await self._retry(job_id, row, str(e))
            except Exception as e:
                log.exception("Unexpected page error")
                await self._retry(job_id, row, type(e).__name__)

    async def _retry(self, job_id: int, row, err: str) -> None:
        if row["attempts"] < self.cfg.max_retries:
            delay = 3 * 2 ** row["attempts"]
            await self.db.execute(
                "UPDATE crawl_queue SET state='pending', last_error=$2, "
                "not_before=now()+make_interval(secs=>$3) WHERE id=$1", row["id"], err[:200], float(delay))
        else:
            web_id = await self.db.fetchval("SELECT website_id FROM scan_jobs WHERE id=$1", job_id)
            await self.db.execute("UPDATE crawl_queue SET state='failed', last_error=$2 WHERE id=$1",
                                  row["id"], err[:200])
            await self.db.execute(UPSERT_PAGE, web_id, row["url"], row["depth"], "error", None)
            await self.db.execute("UPDATE scan_jobs SET pages_scanned=pages_scanned+1 WHERE id=$1", job_id)

    async def _finish(self, job, row, state: str, http: int | None, new_sources: int = 0) -> None:
        await self.db.execute(UPSERT_PAGE, job["website_id"], row["url"], row["depth"], state, http)
        await self.db.execute("UPDATE crawl_queue SET state='done' WHERE id=$1", row["id"])
        await self.db.execute(
            "UPDATE scan_jobs SET pages_scanned=pages_scanned+1, sources_found=sources_found+$2 WHERE id=$1",
            job["id"], new_sources)

    async def _process(self, job_id: int, row) -> None:
        job = await self.db.fetchrow("SELECT * FROM scan_jobs WHERE id=$1", job_id)
        web = await self.db.fetchrow("SELECT * FROM websites WHERE id=$1", job["website_id"])
        url, depth = row["url"], row["depth"]
        if not await self.net.robots.allowed(url):
            return await self._finish(job, row, "blocked", None)
        try:
            r = await self.net.get(url, max_bytes=self.cfg.max_html_kb * 1024)
        except UnsafeURL:
            return await self._finish(job, row, "blocked", None)
        except (aiohttp.ClientError, asyncio.TimeoutError, OSError, FetchError) as e:
            raise Transient(type(e).__name__)
        if r.status in (408, 425, 429) or r.status >= 500:
            raise Transient(f"http {r.status}")
        if r.status >= 400:
            return await self._finish(job, row, "error", r.status)
        ct = r.content_type
        direct = classify(r.url, ct)
        if direct and (direct[0] in ("hls", "dash") or ct.startswith("video/")):
            new = await self._save(job, url, [Found(r.url, direct[0], direct[1], "page-is-media")])
            return await self._finish(job, row, "done", r.status, new)
        if not is_texty(ct):
            return await self._finish(job, row, "done", r.status)
        an = await asyncio.to_thread(analyze, r.url, r.text(), ct)
        found = list(an.found)
        for probe in an.probes[:5]:
            if same_site(probe, web["host"]):
                f = await self._probe(probe)
                if f:
                    found.append(f)
        if self.rules:
            found = await self._real_sources(r.url, r.text(), found, an, web["host"])
        new = await self._save(job, url, found)
        if depth < job["max_depth"]:
            links = [u for u in an.links if same_site(u, web["host"])]
            links += [u for u in an.scripts if same_site(u, web["host"])]
            await self._enqueue_links(job, links, depth + 1)
        await self._finish(job, row, "done", r.status, new)

    async def _real_sources(self, page_url: str, text: str, found: list, an, host: str) -> list:
        """Keep only real video sources. If the page shows none, look inside player iframes, then rebuild the
        CDN link from the page id with the template learned from the admin's example."""
        kept = self.rules.apply(page_url, found)
        if kept or not self.rules.rules_for(page_url):
            return kept
        for fr in an.frames[:2]:
            if same_site(fr, host):
                continue
            try:
                if not await self.net.robots.allowed(fr):
                    continue
                fr_page = await self.net.get(fr, max_bytes=self.cfg.max_html_kb * 1024)
                if fr_page.status == 200 and is_texty(fr_page.content_type):
                    sub = await asyncio.to_thread(analyze, fr_page.url, fr_page.text(), fr_page.content_type)
                    kept += self.rules.apply(page_url, list(sub.found))
            except (UnsafeURL, FetchError, aiohttp.ClientError, asyncio.TimeoutError, OSError):
                continue
        return kept or await self.rules.discover(self.net, page_url, text)

    async def _probe(self, url: str) -> Found | None:
        """Redirect-based sources: /download/123 -> 302 -> CDN file. Headers only, body never read."""
        try:
            if not await self.net.robots.allowed(url):
                return None
            resp, chain = await self.net.open_stream(url)
            async with resp:
                ct = resp.headers.get("Content-Type", "").split(";")[0].strip().lower()
                c = classify(chain[-1], ct)
                if c and resp.status in (200, 206) and (len(chain) > 1 or ct.startswith("video/")):
                    return Found(chain[-1], "redirect", c[1], "probe")
        except (UnsafeURL, FetchError, aiohttp.ClientError, asyncio.TimeoutError, OSError):
            pass
        return None

    async def _save(self, job, page_url: str, found: list) -> int:
        new = 0
        if self.rules:
            found = self.rules.apply(page_url, found)
        for f in found:
            try:
                validate_url(f.url)
            except UnsafeURL:
                continue
            ins = await self.db.fetchval(
                UPSERT_SOURCE, job["website_id"], page_url, f.url, source_key(f.url),
                urlsplit(f.url).hostname or "", f.vtype, f.fmt)
            new += 1 if ins else 0
        return new

    # ---------- queue helpers ----------
    async def _enqueue(self, job_id: int, items: list) -> None:
        if not items:
            return
        urls = [normalize_url(u) for u, _ in items]
        depths = [d for _, d in items]
        await self.db.execute(
            "INSERT INTO crawl_queue(job_id,url,depth) SELECT $1,u,d FROM unnest($2::text[],$3::int[]) AS t(u,d) "
            "ON CONFLICT (job_id,url) DO NOTHING", job_id, urls, depths)

    async def _enqueue_links(self, job, urls: list, depth: int) -> None:
        urls = list(dict.fromkeys(urls))
        if not urls:
            return
        if job["mode"] == "incremental":
            known = {r["url"] for r in await self.db.fetch(
                "SELECT url FROM pages WHERE website_id=$1 AND state='done' AND url=ANY($2::text[])",
                job["website_id"], urls)}
            urls = [u for u in urls if u not in known]
        total = await self.db.fetchval("SELECT count(*) FROM crawl_queue WHERE job_id=$1", job["id"])
        room = max(self.cfg.max_pages_per_site - total, 0)
        await self._enqueue(job["id"], [(u, depth) for u in urls[:room]])

    async def _seed_sitemaps(self, job, web) -> None:
        base = web["base_url"]
        try:
            maps = await self.net.robots.sitemaps(base) or [base.rstrip("/") + "/sitemap.xml"]
            locs: list[str] = []
            for sm in maps[:3]:
                locs += await self._read_sitemap(sm, web["host"], follow=True)
                if len(locs) >= 2000:
                    break
            await self._enqueue_links(job, locs[:2000], 1)
        except Exception as e:
            log.info("Sitemap seeding skipped (%s)", type(e).__name__)

    async def _read_sitemap(self, url: str, host: str, follow: bool) -> list[str]:
        try:
            r = await self.net.get(url, max_bytes=3_000_000)
        except (UnsafeURL, FetchError, aiohttp.ClientError, asyncio.TimeoutError, OSError):
            return []
        if r.status != 200:
            return []
        locs = [re.sub(r"<!\[CDATA\[|\]\]>", "", m).strip()
                for m in re.findall(r"<loc>\s*(.*?)\s*</loc>", r.text(), re.S | re.I)]
        if follow and "<sitemapindex" in r.text()[:2000].lower():
            out: list[str] = []
            for child in locs[:5]:
                if same_site(child, host) and not child.endswith(".gz"):
                    out += await self._read_sitemap(child, host, follow=False)
            return out
        return [u for u in locs if same_site(u, host) and not u.endswith(".gz")]
