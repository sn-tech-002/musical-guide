"""JSON export/import (auto-detecting formats), history, restore, daily auto backup."""
from __future__ import annotations

import asyncio
import gzip
import io
import json
import logging
from dataclasses import dataclass, field
from datetime import datetime, timezone
from urllib.parse import urlsplit

from aiogram.types import BufferedInputFile

from .db import Database
from .extractors import classify
from .security import UnsafeURL, source_key, validate_url

log = logging.getLogger(__name__)
SCHEMA = "video-cdn-collector"
STATUSES = {"pending", "verified", "archived", "failed", "invalid", "expired", "skipped"}
NEVER_EXPORT = {"archive_channel_id", "archive_channels"}  # the private channel id never leaves the database
URL_KEYS = ("video_url", "url", "src", "cdn_url", "cdn", "link", "file", "stream", "m3u8", "mp4", "source")
PAGE_KEYS = ("page_url", "page", "source_page", "referrer", "origin", "parent_url")
SITE_KEYS = ("website", "site", "base_url", "domain", "host")
LIST_KEYS = ("video_sources", "sources", "videos", "items", "cdn", "cdn_sources", "data", "results", "links", "urls")


class ImportFormatError(ValueError):
    pass


@dataclass
class Parsed:
    fmt: str = ""
    websites: dict = field(default_factory=dict)   # base_url -> max_depth|None
    pages: list = field(default_factory=list)
    sources: list = field(default_factory=list)
    settings: dict = field(default_factory=dict)
    errors: int = 0
    samples: list = field(default_factory=list)


def _ts(v):
    if not isinstance(v, str):
        return None
    try:
        d = datetime.fromisoformat(v.replace("Z", "+00:00"))
        return d if d.tzinfo else d.replace(tzinfo=timezone.utc)
    except ValueError:
        return None


def _origin(url: str) -> str:
    p = urlsplit(url)
    return f"{p.scheme}://{p.netloc.lower()}"


def _site(v) -> str | None:
    if not isinstance(v, str) or not v.strip():
        return None
    v = v.strip()
    v = v if "://" in v else "https://" + v
    try:
        return _origin(validate_url(v))
    except UnsafeURL:
        return None


def _first(rec: dict, keys, want_url=False):
    for k in keys:
        v = rec.get(k)
        if isinstance(v, str) and v.strip():
            if want_url:
                try:
                    return validate_url(v.strip() if "://" in v else "https:" + v.strip() if v.startswith("//") else v.strip())
                except UnsafeURL:
                    continue
            return v.strip()
    return None


def _record(rec, site: str | None, native: bool, out: Parsed) -> None:
    try:
        if isinstance(rec, str):
            rec = {"url": rec}
        if not isinstance(rec, dict):
            raise ValueError("record is not an object or string")
        url = _first(rec, URL_KEYS, want_url=True)
        if not url:
            raise ValueError("no valid public video URL")
        page = _first(rec, PAGE_KEYS, want_url=True) or url
        website = _site(rec.get("website") if native else _first(rec, SITE_KEYS)) or site or _origin(page)
        c = classify(url, "")
        vtype = (rec.get("video_type") if native else None) or (c[0] if c else "direct")
        fmt = (rec.get("format") if native else None) or (c[1] if c else "unknown")
        status = rec.get("status") if native and rec.get("status") in STATUSES else "pending"
        out.sources.append({
            "website": website, "page_url": page, "video_url": url, "key": source_key(url),
            "cdn": (urlsplit(url).hostname or ""), "vtype": str(vtype)[:20], "fmt": str(fmt)[:20],
            "status": status, "first_seen": _ts(rec.get("first_seen")), "last_seen": _ts(rec.get("last_seen")),
            "last_verified": _ts(rec.get("last_verified")),
        })
        out.websites.setdefault(website, None)
    except Exception as e:
        out.errors += 1
        if len(out.samples) < 5:
            out.samples.append(str(e)[:120])


def parse_import(obj) -> Parsed:
    """Detect the structure, normalise to canonical records. Pure function: touches no database."""
    out = Parsed()
    if isinstance(obj, dict) and obj.get("schema") == SCHEMA:
        out.fmt = "native backup"
        for w in obj.get("websites", []):
            site = _site(w.get("base_url")) if isinstance(w, dict) else None
            if site:
                out.websites[site] = w.get("max_depth") if isinstance(w.get("max_depth"), int) else None
        for p in obj.get("pages", []):
            try:
                out.pages.append({"website": _site(p["website"]), "url": validate_url(p["url"]),
                                  "depth": int(p.get("depth", 0)), "state": str(p.get("state", "done"))[:12]})
            except (KeyError, UnsafeURL, ValueError, TypeError, AttributeError):
                out.errors += 1
        out.pages = [p for p in out.pages if p["website"]]
        for rec in obj.get("video_sources", []):
            _record(rec, None, True, out)
        out.settings = {k: str(v) for k, v in (obj.get("settings") or {}).items() if k not in NEVER_EXPORT}
        return out
    if isinstance(obj, dict):
        key = next((k for k in LIST_KEYS if isinstance(obj.get(k), list)), None)
        if key:
            out.fmt = f"object with '{key}' list"
            for rec in obj[key]:
                _record(rec, None, False, out)
        elif obj and all(isinstance(v, list) for v in obj.values()):
            out.fmt = "mapping of website -> sources"
            for site, items in obj.items():
                s = _site(site)
                for rec in items:
                    _record(rec, s, False, out)
        else:
            raise ImportFormatError("Unrecognised JSON structure (no list of video sources found).")
    elif isinstance(obj, list):
        out.fmt = "plain list"
        for rec in obj:
            _record(rec, None, False, out)
    else:
        raise ImportFormatError("JSON root must be an object or a list.")
    if not out.sources and not out.pages and not out.websites:
        raise ImportFormatError("File contains no importable records.")
    return out


UPSERT_IMPORT = """
INSERT INTO video_sources(website_id,page_url,video_url,source_key,cdn_domain,video_type,format,status,
                          first_seen,last_seen,last_verified)
VALUES($1,$2,$3,$4,$5,$6,$7,$8,COALESCE($9::timestamptz,now()),COALESCE($10::timestamptz,now()),$11::timestamptz)
ON CONFLICT (website_id,source_key) DO UPDATE SET
    last_seen=GREATEST(video_sources.last_seen, COALESCE($10::timestamptz, video_sources.last_seen)),
    first_seen=LEAST(video_sources.first_seen, COALESCE($9::timestamptz, video_sources.first_seen)),
    last_verified=GREATEST(video_sources.last_verified, $11::timestamptz),
    video_url=CASE WHEN $10::timestamptz > video_sources.last_seen THEN EXCLUDED.video_url
                   ELSE video_sources.video_url END
WHERE ($10::timestamptz IS NOT NULL AND $10::timestamptz > video_sources.last_seen)
   OR ($9::timestamptz IS NOT NULL AND $9::timestamptz < video_sources.first_seen)
RETURNING (xmax = 0) AS inserted
"""


async def apply_import(conn, parsed: Parsed, replace: bool = False) -> dict:
    """Run inside a transaction: any exception rolls everything back."""
    res = {"imported": 0, "updated": 0, "skipped": 0, "errors": parsed.errors, "pages": 0, "websites": 0}
    if replace:
        await conn.execute("DELETE FROM websites")  # cascades pages/sources/jobs/queue
    ids: dict[str, int] = {}

    async def site_id(base: str) -> int:
        if base not in ids:
            depth = parsed.websites.get(base)
            ids[base] = await conn.fetchval(
                "INSERT INTO websites(base_url,host,max_depth) VALUES($1,$2,$3) ON CONFLICT (base_url) DO UPDATE "
                "SET max_depth=COALESCE(EXCLUDED.max_depth, websites.max_depth) RETURNING id",
                base, urlsplit(base).hostname or base, depth)
        return ids[base]

    for base in parsed.websites:
        await site_id(base)
    res["websites"] = len(ids)
    for p in parsed.pages:
        await conn.execute(
            "INSERT INTO pages(website_id,url,depth,state) VALUES($1,$2,$3,$4) ON CONFLICT DO NOTHING",
            await site_id(p["website"]), p["url"], p["depth"], p["state"])
        res["pages"] += 1
    for s in parsed.sources:
        row = await conn.fetchrow(
            UPSERT_IMPORT, await site_id(s["website"]), s["page_url"], s["video_url"], s["key"], s["cdn"],
            s["vtype"], s["fmt"], s["status"], s["first_seen"], s["last_seen"], s["last_verified"])
        if row is None:
            res["skipped"] += 1
        elif row["inserted"]:
            res["imported"] += 1
        else:
            res["updated"] += 1
    for k, v in parsed.settings.items():
        await conn.execute("INSERT INTO admin_settings(key,value) VALUES($1,$2) ON CONFLICT (key) "
                           "DO UPDATE SET value=EXCLUDED.value, updated_at=now()", k, v)
    return res


def _iso(v):
    return v.isoformat() if v else None


async def build_export(db: Database) -> bytes:
    sites = await db.fetch("SELECT id, base_url, max_depth FROM websites ORDER BY id")
    by_id = {s["id"]: s["base_url"] for s in sites}
    pages = await db.fetch("SELECT website_id,url,depth,state FROM pages ORDER BY id")
    srcs = await db.fetch("SELECT * FROM video_sources ORDER BY id")
    settings = await db.fetch("SELECT key,value FROM admin_settings")
    doc = {
        "schema": SCHEMA, "version": 1, "exported_at": datetime.now(timezone.utc).isoformat(),
        "websites": [{"base_url": s["base_url"], "max_depth": s["max_depth"]} for s in sites],
        "pages": [{"website": by_id[p["website_id"]], "url": p["url"], "depth": p["depth"], "state": p["state"]}
                  for p in pages],
        "video_sources": [{
            "website": by_id[r["website_id"]], "page_url": r["page_url"], "video_url": r["video_url"],
            "cdn_domain": r["cdn_domain"], "video_type": r["video_type"], "format": r["format"],
            "status": r["status"], "first_seen": _iso(r["first_seen"]), "last_seen": _iso(r["last_seen"]),
            "last_verified": _iso(r["last_verified"])} for r in srcs],
        "settings": {s["key"]: s["value"] for s in settings if s["key"] not in NEVER_EXPORT},
    }
    return json.dumps(doc, ensure_ascii=False, separators=(",", ":")).encode()


def read_json_bytes(data: bytes, limit: int = 300 * 1024 * 1024):
    if data[:2] == b"\x1f\x8b":
        with gzip.GzipFile(fileobj=io.BytesIO(data)) as g:
            data = g.read(limit + 1)
        if len(data) > limit:
            raise ImportFormatError("Decompressed file is too large.")
    try:
        return json.loads(data.decode("utf-8-sig"))
    except (ValueError, UnicodeDecodeError):
        raise ImportFormatError("File is not valid JSON.")


class BackupService:
    def __init__(self, db: Database, bot, cfg) -> None:
        self.db, self.bot, self.cfg = db, bot, cfg
        self.task: asyncio.Task | None = None

    async def create(self, kind: str = "manual") -> tuple[int, int]:
        raw = await build_export(self.db)
        payload = await asyncio.to_thread(gzip.compress, raw)
        bid = await self.db.fetchval("INSERT INTO backups(kind,size_bytes,payload) VALUES($1,$2,$3) RETURNING id",
                                     kind, len(payload), payload)
        if kind != "manual":
            await self.db.execute(
                "DELETE FROM backups WHERE kind=$1 AND id NOT IN "
                "(SELECT id FROM backups WHERE kind=$1 ORDER BY id DESC LIMIT $2)", kind, self.cfg.backup_keep)
        return bid, len(payload)

    async def file_for(self, backup_id: int):
        row = await self.db.fetchrow("SELECT payload, created_at FROM backups WHERE id=$1", backup_id)
        if not row:
            return None
        name = f"cdn_backup_{backup_id}_{row['created_at']:%Y%m%d_%H%M}.json.gz"
        return BufferedInputFile(bytes(row["payload"]), filename=name)

    async def restore(self, backup_id: int, crawler) -> dict:
        row = await self.db.fetchrow("SELECT payload FROM backups WHERE id=$1", backup_id)
        if not row:
            raise ImportFormatError("Backup not found.")
        data = await asyncio.to_thread(read_json_bytes, bytes(row["payload"]))
        parsed = await asyncio.to_thread(parse_import, data)  # validate fully BEFORE touching live data
        await crawler.pause_all()
        await self.create("pre-restore")
        async with self.db.tx() as conn:
            return await apply_import(conn, parsed, replace=True)

    async def start(self) -> None:
        self.task = asyncio.create_task(self._daily())

    async def stop(self) -> None:
        if self.task:
            self.task.cancel()

    async def _daily(self) -> None:
        while True:
            try:
                if await self.db.setting("auto_backup", "1") == "1":
                    age = await self.db.fetchval(
                        "SELECT extract(epoch FROM now()-max(created_at)) FROM backups WHERE kind='auto'")
                    if age is None or age >= 86400:
                        bid, size = await self.create("auto")
                        log.info("Daily backup #%s created (%s bytes)", bid, size)
                        if await self.db.setting("backup_to_admin", "1") == "1" and size < 45 * 1024 * 1024:
                            f = await self.file_for(bid)
                            for admin in self.cfg.admin_ids:
                                try:
                                    await self.bot.send_document(admin, f, caption="💾 Daily automatic backup")
                                except Exception:
                                    log.warning("Could not send backup to admin")
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("Daily backup failed")
            await asyncio.sleep(600)
