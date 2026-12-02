"""Quick Save: the admin pastes many links at once -> every video found is queued and archived.

Accepts direct video files (.mp4/.webm/.mov/.mkv), HLS playlists (.m3u8) and normal public web pages
that embed a video. Sources go through the same verify -> download -> channel pipeline as crawled ones,
but they are archived even when "Auto Archive" is OFF and they jump ahead of the crawl backlog.
"""
from __future__ import annotations

import asyncio
import html
import logging
import re
import time
from urllib.parse import urlsplit

import aiohttp

from .extractors import analyze, classify
from .net import FetchError
from .security import UnsafeURL, host_of, source_key, validate_url

log = logging.getLogger(__name__)

URL_RE = re.compile(r"https?://[^\s<>\"'`]+", re.I)
MAX_LINKS = 200
MANUAL_BASE = "manual://quick-save"
FAILED = ("failed", "invalid", "expired", "skipped")

UPSERT = """
INSERT INTO video_sources(website_id,page_url,video_url,source_key,cdn_domain,video_type,format,manual,batch)
VALUES($1,$2,$3,$4,$5,$6,$7,true,$8)
ON CONFLICT (website_id, source_key) DO UPDATE SET
    last_seen=now(), manual=true,
    video_url=EXCLUDED.video_url,
    batch=CASE WHEN video_sources.status='archived' THEN video_sources.batch ELSE EXCLUDED.batch END,
    status=CASE WHEN video_sources.status IN ('failed','invalid','expired','skipped') THEN 'pending'
                ELSE video_sources.status END,
    attempts=CASE WHEN video_sources.status IN ('failed','invalid','expired','skipped') THEN 0
                  ELSE video_sources.attempts END,
    next_try=NULL
RETURNING (xmax = 0) AS inserted, status
"""


def extract_urls(text: str) -> list[str]:
    seen, out = set(), []
    for m in URL_RE.finditer(text or ""):
        u = m.group(0).rstrip(".,;:!?)]}>")
        if u not in seen:
            seen.add(u)
            out.append(u)
    return out


class QuickSave:
    def __init__(self, db, net, cfg, rules=None) -> None:
        self.db, self.net, self.cfg, self.rules = db, net, cfg, rules
        self._tasks: set[asyncio.Task] = set()

    async def site_id(self) -> int:
        # not cached: a backup restore recreates the websites table rows
        return await self.db.fetchval(
            "INSERT INTO websites(base_url,host) VALUES($1,'quick-save') "
            "ON CONFLICT (base_url) DO UPDATE SET host=EXCLUDED.host RETURNING id", MANUAL_BASE)

    # ---------- link -> video sources ----------
    async def resolve(self, url: str) -> list[tuple[str, str, str]]:
        """Return [(video_url, vtype, fmt)]. Raises UnsafeURL / FetchError / aiohttp errors."""
        url = validate_url(url)
        hit = classify(url)
        if hit:
            return [(url, hit[0], hit[1])]
        head = await self.net.get(url, method="HEAD", delay=0.2)
        hit = classify(head.url, head.content_type)
        if hit and head.status < 400:
            return [(head.url, hit[0], hit[1])]
        r = await self.net.get(url, max_bytes=self.cfg.max_html_kb * 1024, delay=0.2)
        if r.status >= 400:
            raise FetchError(f"http {r.status}")
        hit = classify(r.url, r.content_type)
        if hit:
            return [(r.url, hit[0], hit[1])]
        an = await asyncio.to_thread(analyze, r.url, r.text(), r.content_type)
        cands = self.rules.apply(r.url, list(an.found)) if self.rules else list(an.found)
        if not cands and self.rules and self.rules.rules_for(r.url):
            for fr in an.frames[:2]:  # player iframes on another host
                try:
                    page = await self.net.get(fr, max_bytes=self.cfg.max_html_kb * 1024, delay=0.2)
                    if page.status == 200:
                        sub = await asyncio.to_thread(analyze, page.url, page.text(), page.content_type)
                        cands += self.rules.apply(r.url, list(sub.found))
                except (UnsafeURL, FetchError, aiohttp.ClientError, asyncio.TimeoutError, OSError):
                    continue
            cands = cands or await self.rules.discover(self.net, r.url, r.text())
        found, seen = [], set()
        for f in cands:
            k = source_key(f.url)
            if k not in seen:
                seen.add(k)
                found.append((f.url, f.vtype, f.fmt))
        return found

    async def submit(self, urls: list[str], batch: int) -> dict:
        sid = await self.site_id()
        sem = asyncio.Semaphore(5)
        res = {"links": len(urls), "new": 0, "dup": 0, "requeued": 0, "none": [], "bad": [], "ids": 0}

        async def one(u: str) -> None:
            async with sem:
                try:
                    vids = await self.resolve(u)
                except UnsafeURL as e:
                    res["bad"].append((u, f"blocked ({e})"))
                    return
                except (aiohttp.ClientError, asyncio.TimeoutError, OSError, FetchError) as e:
                    res["bad"].append((u, type(e).__name__ if not isinstance(e, FetchError) else str(e)))
                    return
                except Exception as e:  # never let one weird page stop the batch
                    log.exception("Quick save resolve failed")
                    res["bad"].append((u, type(e).__name__))
                    return
                if not vids:
                    res["none"].append(u)
                    return
                for vurl, vtype, fmt in vids[:100]:
                    row = await self.db.fetchrow(UPSERT, sid, u, vurl, source_key(vurl), host_of(vurl),
                                                 vtype, fmt, batch)
                    if row["inserted"]:
                        res["new"] += 1
                    elif row["status"] in ("pending", "verifying", "verified", "processing"):
                        res["requeued"] += 1
                    else:
                        res["dup"] += 1  # already archived earlier

        await asyncio.gather(*(one(u) for u in urls))
        return res

    # ---------- ID-range scan: https://cdn.example.com/5000/{i}/{i}.mp4, 50 IDs per step ----------
    async def probe(self, url: str) -> bool:
        """True when the URL really serves a video file (HEAD, then a 1-byte ranged GET)."""
        try:
            r = await self.net.get(url, method="HEAD", delay=0.1)
            if r.status >= 400 or r.status == 0:
                r = await self.net.get(url, headers={"Range": "bytes=0-0"}, max_bytes=1024, delay=0.1, binary=True)
            ct = r.content_type
            return r.status in (200, 206) and (ct.startswith(("video/", "application/octet-stream",
                                                            "binary/octet-stream", "application/mp4")) or not ct)
        except (UnsafeURL, FetchError, aiohttp.ClientError, asyncio.TimeoutError, OSError):
            return False

    async def id_batch(self, template: str, start: int, count: int = 50) -> tuple[list[str], int]:
        """Probe IDs start..start+count-1. Returns (urls that exist, next start id)."""
        sem = asyncio.Semaphore(5)
        urls = [template.replace("{i}", str(i)) for i in range(start, start + count)]

        async def one(u: str):
            async with sem:
                return u if await self.probe(u) else None

        hits = [u for u in await asyncio.gather(*(one(u) for u in urls)) if u]
        return hits, start + count

    # ---------- progress reporting ----------
    async def counts(self, batch: int) -> dict:
        rows = await self.db.fetch("SELECT status, count(*) c FROM video_sources WHERE batch=$1 GROUP BY 1", batch)
        d = {r["status"]: r["c"] for r in rows}
        done = d.get("archived", 0)
        bad = sum(d.get(k, 0) for k in FAILED)
        total = sum(d.values())
        return {"total": total, "done": done, "bad": bad, "left": total - done - bad}

    async def failures(self, batch: int, limit: int = 8) -> list:
        return await self.db.fetch(
            "SELECT page_url, status, last_error FROM video_sources WHERE batch=$1 AND status = ANY($2::text[]) "
            "ORDER BY id LIMIT $3", batch, list(FAILED), limit)

    def track(self, msg, batch: int) -> None:
        t = asyncio.create_task(self._track(msg, batch))
        self._tasks.add(t)
        t.add_done_callback(self._tasks.discard)

    async def _track(self, msg, batch: int) -> None:
        last, started = None, time.monotonic()
        try:
            while time.monotonic() - started < 6 * 3600:
                c = await self.counts(batch)
                text = (f"📥 <b>Quick Save</b>\n✅ Saved to channel: <b>{c['done']}</b> / {c['total']}\n"
                        f"⏳ In progress: {c['left']}\n❌ Failed/skipped: {c['bad']}")
                if text != last:
                    try:
                        await msg.edit_text(text)
                    except Exception:
                        pass
                    last = text
                if c["total"] and c["left"] == 0:
                    break
                await asyncio.sleep(5)
            c = await self.counts(batch)
            fails = await self.failures(batch)
            out = (f"🏁 <b>Quick Save finished</b>\n✅ Saved to channel: <b>{c['done']}</b> / {c['total']}\n"
                   f"❌ Failed/skipped: {c['bad']}")
            if fails:
                out += "\n\n" + "\n".join(
                    f"• {html.escape(urlsplit(f['page_url']).netloc)} — {html.escape(f['last_error'] or f['status'])}"
                    for f in fails)
            try:
                await msg.edit_text(out)
            except Exception:
                await msg.answer(out)
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("Quick save tracker failed")
