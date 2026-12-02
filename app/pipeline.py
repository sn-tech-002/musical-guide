"""Validate -> fetch/process -> verify media -> Telegram upload -> private archive channel."""
from __future__ import annotations

import asyncio
import contextvars
import html
import json
import logging
import os
import re
import shutil
import tempfile
from dataclasses import dataclass
from urllib.parse import urljoin, urlsplit

import aiohttp
from aiogram import Bot
from aiogram.exceptions import TelegramBadRequest, TelegramForbiddenError, TelegramNetworkError, TelegramRetryAfter
from aiogram.types import FSInputFile, InlineKeyboardButton, InlineKeyboardMarkup

from .config import Config
from .db import Database
from .extractors import analyze
from .bigupload import CLOUD_LIMIT_MB
from .postmeta import build_markup, get_buttons, get_caption
from .net import FetchError, Net, Transient
from .security import UnsafeURL, source_key


log = logging.getLogger(__name__)
MAX_SEGMENTS = 6000
OK_TYPES = ("video/", "application/octet-stream", "binary/octet-stream", "application/mp4",
            "application/x-mpegurl", "application/vnd.apple.mpegurl", "application/dash+xml")


# Referer of the page a source was found on; many CDNs answer 403 to hotlinked requests without it.
_REFERER: contextvars.ContextVar = contextvars.ContextVar("referer", default=None)


def _hdr(extra: dict | None = None) -> dict | None:
    h = dict(extra or {})
    ref = _REFERER.get()
    if ref and ref.startswith(("http://", "https://")) and "Referer" not in h:
        h["Referer"] = ref
    return h or None


class Expired(Exception): ...
class Skip(Exception): ...
class TooLarge(Exception): ...
class InvalidMedia(Exception): ...
class ChannelError(Exception): ...


@dataclass
class Verdict:
    ok: bool
    reason: str = ""
    expired: bool = False
    transient: bool = False
    skip: bool = False


CLAIM_VERIFY = """UPDATE video_sources SET status='verifying' WHERE id=(
  SELECT id FROM video_sources WHERE status='pending' AND (next_try IS NULL OR next_try<=now())
  ORDER BY manual DESC, id LIMIT 1 FOR UPDATE SKIP LOCKED) RETURNING *"""
CLAIM_ARCHIVE = """UPDATE video_sources SET status='processing' WHERE id=(
  SELECT id FROM video_sources WHERE status='verified' AND (next_try IS NULL OR next_try<=now())
  ORDER BY manual DESC, id LIMIT 1 FOR UPDATE SKIP LOCKED) RETURNING *"""
# Links the admin sends directly are archived even when Auto Archive is OFF.
CLAIM_ARCHIVE_MANUAL = """UPDATE video_sources SET status='processing' WHERE id=(
  SELECT id FROM video_sources WHERE status='verified' AND manual AND (next_try IS NULL OR next_try<=now())
  ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED) RETURNING *"""


class Pipeline:
    def __init__(self, db: Database, net: Net, bot: Bot, cfg: Config, notify) -> None:
        self.db, self.net, self.bot, self.cfg, self.notify = db, net, bot, cfg, notify
        self.tasks: list[asyncio.Task] = []
        self._warned_channel = False
        self._warned_extra: set[int] = set()
        self.uploader = None  # set by main: BigUploader

    def limit_mb(self) -> int:
        """Largest file we can actually upload right now."""
        big = bool(self.cfg.local_bot_api) or bool(self.uploader and self.uploader.ready)
        return self.cfg.max_file_mb if big else min(self.cfg.max_file_mb, CLOUD_LIMIT_MB)

    def limit_bytes(self) -> int:
        return self.limit_mb() * 1024 * 1024

    def _too_big(self, what: str) -> TooLarge:
        hint = ""
        if self.cfg.max_file_mb > CLOUD_LIMIT_MB and self.limit_mb() <= CLOUD_LIMIT_MB:
            hint = " - set API_ID and API_HASH to upload files over 49 MB (up to 2 GB)"
        return TooLarge(f"{what} (limit {self.limit_mb()} MB{hint})")

    def start(self) -> None:
        os.makedirs(self.cfg.tmp_dir, exist_ok=True)
        for d in os.listdir(self.cfg.tmp_dir):  # stale temp files from a previous crash
            if d.startswith("arc_"):
                shutil.rmtree(os.path.join(self.cfg.tmp_dir, d), ignore_errors=True)
        for _ in range(3):
            self.tasks.append(asyncio.create_task(self._loop(CLAIM_VERIFY, self._verify, False)))
        for _ in range(self.cfg.archive_concurrency):
            self.tasks.append(asyncio.create_task(self._loop(CLAIM_ARCHIVE, self._archive, True)))

    async def stop(self) -> None:
        for t in self.tasks:
            t.cancel()
        await asyncio.gather(*self.tasks, return_exceptions=True)

    async def channel_id(self) -> int | None:
        v = await self.db.setting("archive_channel_id")
        if v is not None:  # set in the bot ("" = deliberately none, the env value is then ignored)
            return int(v) if v.lstrip("-").isdigit() else None
        return self.cfg.archive_channel_id

    async def extra_ids(self) -> list[int]:
        """Extra channels that get a copy of every video, in addition to the active one."""
        raw = await self.db.setting("archive_extra_channels")
        try:
            data = json.loads(raw) if raw else []
        except ValueError:
            data = []
        return [int(x) for x in data if str(x).lstrip("-").isdigit()]

    async def set_extra_ids(self, ids: list[int]) -> None:
        await self.db.set_setting("archive_extra_channels", json.dumps([int(i) for i in ids]))

    async def mirror_ids(self) -> list[int]:
        primary = await self.channel_id()
        out: list[int] = []
        for i in await self.extra_ids():
            if i != primary and i not in out:
                out.append(i)
        return out

    async def _mirror(self, from_chat: int, message_id: int) -> None:
        """Copy the already-posted message to every extra channel (no re-upload, so it is fast).
        Best effort: a broken extra channel never makes the main archive step fail or repeat."""
        targets = await self.mirror_ids()
        if not targets:
            return
        markup = build_markup(await get_buttons(self.db))
        for t in targets:
            for _ in range(3):
                try:
                    await self.bot.copy_message(t, from_chat, message_id, reply_markup=markup)
                    break
                except TelegramRetryAfter as e:
                    await asyncio.sleep(e.retry_after + 1)
                except (TelegramForbiddenError, TelegramBadRequest) as e:
                    log.warning("Extra channel copy failed: %s", type(e).__name__)
                    if t not in self._warned_extra:
                        self._warned_extra.add(t)
                        await self.notify("⚠️ One of your extra archive channels is not usable (bot not admin / "
                                          "no post permission). Open 🔒 Archive Channels and tap 🔍 Verify.")
                    break
                except (TelegramNetworkError, asyncio.TimeoutError):
                    await asyncio.sleep(2)
                except Exception:
                    log.exception("Extra channel copy error")
                    break

    async def _loop(self, claim_sql: str, handler, needs_archive: bool) -> None:
        while True:
            try:
                sql = claim_sql
                if needs_archive:
                    if await self.channel_id() is None:
                        await asyncio.sleep(5)
                        continue
                    if await self.db.setting("auto_archive", "0") != "1":
                        sql = CLAIM_ARCHIVE_MANUAL
                src = await self.db.fetchrow(sql)
                if not src:
                    await asyncio.sleep(2 if sql is CLAIM_ARCHIVE_MANUAL or not needs_archive else 5)
                    continue
                await handler(src)
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("Pipeline loop error")
                await asyncio.sleep(5)

    # ---------- verification ----------
    async def _verify(self, src) -> None:
        url = src["video_url"]
        _REFERER.set(src["page_url"])
        v = Verdict(False, "unknown")
        for attempt in range(2):
            v = await self._check(url, src["video_type"], bool(src["manual"]))
            if v.ok or not v.expired:
                break
            fresh = await self.reresolve(src) if attempt == 0 else None
            if fresh and fresh != url:
                url = fresh
                await self.db.execute("UPDATE video_sources SET video_url=$2 WHERE id=$1", src["id"], url)
                continue
            break
        sid = src["id"]
        if v.ok:
            await self.db.execute("UPDATE video_sources SET status='verified', last_verified=now(), "
                                  "last_error=NULL, attempts=0 WHERE id=$1", sid)
        elif v.skip:
            await self.db.execute("UPDATE video_sources SET status='skipped', last_error=$2 WHERE id=$1", sid, v.reason)
        elif v.expired and v.reason in ("http 401", "http 403"):
            # Access-restricted CDN (token / hotlink protection): the source is real, so keep it.
            # The archive step tries the download and falls back to saving the CDN link in the channel.
            await self.db.execute("UPDATE video_sources SET status='verified', last_error=$2 WHERE id=$1",
                                  sid, v.reason + " (link will be saved)")
        elif v.expired:
            await self.db.execute("UPDATE video_sources SET status='expired', last_error=$2 WHERE id=$1", sid, v.reason)
        elif v.transient:
            await self._backoff(src, v.reason, "pending")
        else:
            await self.db.execute("UPDATE video_sources SET status='invalid', last_error=$2 WHERE id=$1", sid, v.reason)

    async def _backoff(self, src, reason: str, back_to: str) -> None:
        tries = src["attempts"] + 1
        if tries >= self.cfg.max_retries:
            await self.db.execute("UPDATE video_sources SET status='failed', attempts=$2, last_error=$3 WHERE id=$1",
                                  src["id"], tries, reason[:200])
        else:
            await self.db.execute(
                "UPDATE video_sources SET status=$4, attempts=$2, last_error=$3, "
                "next_try=now()+make_interval(mins=>$5) WHERE id=$1",
                src["id"], tries, reason[:200], back_to, float(5 * tries))

    async def _check(self, url: str, vtype: str, manual: bool = False) -> Verdict:
        try:
            # Links the admin sent by hand are never blocked by robots.txt. For crawled ones we do not
            # touch the media URL; it is kept as a link-only entry instead of being skipped.
            if not manual and not await self.net.robots.allowed(url):
                return Verdict(True, "robots.txt: link only")
            if vtype in ("hls", "dash"):
                r = await self.net.get(url, max_bytes=512_000, delay=0.2, headers=_hdr())
                if r.status in (401, 403, 404, 410):
                    return Verdict(False, f"http {r.status}", expired=True)
                if r.status != 200:
                    return Verdict(False, f"http {r.status}", transient=r.status >= 429)
                head = r.body.lstrip()[:4096]
                good = head.startswith(b"#EXTM3U") if vtype == "hls" else b"<MPD" in head
                return Verdict(good, "" if good else "not a valid manifest")
            r = await self.net.get(url, method="HEAD", delay=0.2, headers=_hdr())
            if r.status >= 400 or r.status == 0:
                r = await self.net.get(url, headers=_hdr({"Range": "bytes=0-0"}), max_bytes=1024, delay=0.2,
                                       binary=True)
            if r.status in (401, 403, 404, 410):
                return Verdict(False, f"http {r.status}", expired=True)
            if r.status == 429 or r.status >= 500:
                return Verdict(False, f"http {r.status}", transient=True)
            if r.status not in (200, 206):
                return Verdict(False, f"http {r.status}")
            ct = r.content_type
            if ct and not ct.startswith(OK_TYPES):
                return Verdict(False, f"not media ({ct[:40]})")
            return Verdict(True)
        except UnsafeURL:
            return Verdict(False, "blocked URL")
        except (aiohttp.ClientError, asyncio.TimeoutError, OSError, FetchError) as e:
            return Verdict(False, type(e).__name__, transient=True)

    async def reresolve(self, src) -> str | None:
        """Signed/temporary URL expired: find a fresh one on the original public page."""
        try:
            page = src["page_url"]
            if not await self.net.robots.allowed(page):
                return None
            r = await self.net.get(page, max_bytes=self.cfg.max_html_kb * 1024)
            if r.status != 200:
                return None
            an = await asyncio.to_thread(analyze, r.url, r.text(), r.content_type)
            for f in an.found:
                if source_key(f.url) == src["source_key"]:
                    return f.url
        except Exception:
            return None
        return None

    # ---------- archiving ----------
    async def _archive(self, src) -> None:
        sid = src["id"]
        _REFERER.set(src["page_url"])
        tmp = tempfile.mkdtemp(prefix="arc_", dir=self.cfg.tmp_dir)
        try:
            url = src["video_url"]
            path = None
            for attempt in range(2):
                try:
                    path = await asyncio.wait_for(
                        self._fetch_media(url, src["video_type"], tmp, bool(src["manual"])), 7200)
                    break
                except Expired:
                    fresh = await self.reresolve(src) if attempt == 0 else None
                    if not fresh or fresh == url:
                        raise
                    url = fresh
                    await self.db.execute("UPDATE video_sources SET video_url=$2 WHERE id=$1", sid, url)
            path = await self._to_mp4(path)
            meta = await self._probe_media(path)
            size = os.path.getsize(path)
            if size > self.limit_bytes():
                raise self._too_big(f"file is {size // 1048576} MB")
            msg = await self._send(path, meta, src)
            await self.db.execute("UPDATE video_sources SET status='archived', tg_message_id=$2, archived_at=now(), "
                                  "last_error=NULL WHERE id=$1", sid, msg.message_id)
            self._warned_channel = False
        except (Skip, TooLarge) as e:
            await self._save_link(src, str(e))  # nothing is skipped: the CDN link goes to the channel
        except Expired as e:
            if str(e) in ("http 401", "http 403"):
                await self._save_link(src, str(e))
            else:
                await self.db.execute("UPDATE video_sources SET status='expired', last_error=$2 WHERE id=$1",
                                      sid, str(e)[:200])
        except InvalidMedia as e:
            await self._save_link(src, str(e))
        except ChannelError:
            await self.db.execute("UPDATE video_sources SET status='verified' WHERE id=$1", sid)
            if not self._warned_channel:
                self._warned_channel = True
                await self.notify("⚠️ Archive channel is not usable. Add the bot as an admin that can post, "
                                  "or set the channel again in ⚙️ Settings. Archiving will retry automatically.")
            await asyncio.sleep(60)
        except (Transient, aiohttp.ClientError, asyncio.TimeoutError, OSError, FetchError, TelegramNetworkError) as e:
            await self._backoff(src, type(e).__name__ if not isinstance(e, Transient) else str(e), "verified")
        except UnsafeURL:
            await self.db.execute("UPDATE video_sources SET status='invalid', last_error='blocked URL' WHERE id=$1", sid)
        except Exception as e:
            log.exception("Archive failed")
            await self.db.execute("UPDATE video_sources SET status='failed', last_error=$2 WHERE id=$1", sid, type(e).__name__)
        finally:
            shutil.rmtree(tmp, ignore_errors=True)

    async def _fetch_media(self, url: str, vtype: str, tmp: str, manual: bool = False) -> str:
        if not manual and not await self.net.robots.allowed(url):
            raise Skip("robots.txt disallows downloading")
        if vtype == "hls":
            return await self._download_hls(url, tmp)
        if vtype == "dash":
            raise Skip("DASH stream cannot be downloaded")
        return await self._download_direct(url, tmp)

    async def _download_direct(self, url: str, tmp: str) -> str:
        resp, _chain = await self.net.open_stream(url, delay=0, headers=_hdr({"Accept": "*/*"}))
        async with resp:
            self._check_status(resp.status)
            ct = resp.headers.get("Content-Type", "").lower()
            if ct.startswith("text/") or "html" in ct:
                raise InvalidMedia("response is not media")
            if resp.content_length and resp.content_length > self.limit_bytes():
                raise self._too_big(f"file is {resp.content_length // 1048576} MB")
            ext = os.path.splitext(urlsplit(url).path)[1].lower()
            path = os.path.join(tmp, "video" + (ext if re.fullmatch(r"\.[a-z0-9]{2,4}", ext) else ".mp4"))
            written = 0
            with open(path, "wb") as f:
                async for chunk in resp.content.iter_chunked(1 << 18):
                    written += len(chunk)
                    if written > self.limit_bytes():
                        raise self._too_big("file is larger than the limit")
                    f.write(chunk)
        return path

    @staticmethod
    def _check_status(status: int) -> None:
        if status in (401, 403, 404, 410):
            raise Expired(f"http {status}")
        if status == 429 or status >= 500:
            raise Transient(f"http {status}")
        if status not in (200, 206):
            raise InvalidMedia(f"http {status}")

    async def _text(self, url: str) -> str:
        r = await self.net.get(url, max_bytes=2_000_000, delay=0, headers=_hdr())
        self._check_status(r.status)
        return r.text()

    async def _download_hls(self, url: str, tmp: str) -> str:
        text = await self._text(url)
        if not text.lstrip().startswith("#EXTM3U"):
            raise InvalidMedia("not an HLS playlist")
        if "#EXT-X-STREAM-INF" not in text:
            raw = await self._hls_media(url, tmp, None, "v", text)
            return await self._ffmpeg_out(tmp, [raw])
        variants, audio_by_group = [], {}
        lines = text.splitlines()
        for i, line in enumerate(lines):
            if line.startswith("#EXT-X-MEDIA") and "TYPE=AUDIO" in line:
                g, u = re.search(r'GROUP-ID="([^"]+)"', line), re.search(r'URI="([^"]+)"', line)
                if g and u:
                    audio_by_group.setdefault(g.group(1), urljoin(url, u.group(1)))
            elif line.startswith("#EXT-X-STREAM-INF"):
                bw = re.search(r"BANDWIDTH=(\d+)", line)
                grp = re.search(r'AUDIO="([^"]+)"', line)
                nxt = next((x.strip() for x in lines[i + 1:] if x.strip() and not x.startswith("#")), None)
                if nxt:
                    variants.append((int(bw.group(1)) if bw else 0, urljoin(url, nxt), grp.group(1) if grp else None))
        variants.sort(key=lambda v: -v[0])
        last: Exception = InvalidMedia("no playable variant")
        for bw, uri, grp in variants[:4]:
            try:
                parts = [await self._hls_media(uri, tmp, bw, "v")]
                if grp and grp in audio_by_group:
                    parts.append(await self._hls_media(audio_by_group[grp], tmp, None, "a"))
                return await self._ffmpeg_out(tmp, parts)
            except TooLarge as e:
                last = e
        raise last

    async def _hls_media(self, uri: str, tmp: str, bandwidth: int | None, tag: str, text: str | None = None) -> str:
        text = text or await self._text(uri)
        segs, init, dur, ended = [], None, 0.0, False
        for line in (x.strip() for x in text.splitlines()):
            if line.startswith("#EXT-X-KEY") and "METHOD=NONE" not in line:
                raise Skip("encrypted HLS stream (not archived)")
            if line.startswith("#EXT-X-MAP"):
                m = re.search(r'URI="([^"]+)"', line)
                init = urljoin(uri, m.group(1)) if m else init
            elif line.startswith("#EXTINF"):
                try:
                    dur += float(line.split(":", 1)[1].split(",")[0])
                except ValueError:
                    pass
            elif line.startswith("#EXT-X-ENDLIST"):
                ended = True
            elif line and not line.startswith("#"):
                segs.append(urljoin(uri, line))
        if not ended:
            raise Skip("live stream (not archived)")
        if not segs:
            raise InvalidMedia("empty playlist")
        cap = int(self.limit_bytes() * 1.15)
        if len(segs) > MAX_SEGMENTS or (bandwidth and dur and bandwidth * dur / 8 > cap):
            raise TooLarge("stream too large for upload limit")
        raw, total = os.path.join(tmp, f"raw_{tag}.bin"), 0
        urls = ([init] if init else []) + segs
        with open(raw, "wb") as f:
            for i in range(0, len(urls), 6):
                for part in await asyncio.gather(*[self._segment(u, cap) for u in urls[i:i + 6]]):
                    total += len(part)
                    if total > cap:
                        raise TooLarge("stream exceeds upload limit")
                    f.write(part)
        return raw

    async def _segment(self, url: str, cap: int) -> bytes:
        for attempt in range(3):
            try:
                r = await self.net.get(url, max_bytes=cap, delay=0, binary=True, headers=_hdr())
                self._check_status(r.status)
                return r.body
            except (aiohttp.ClientError, asyncio.TimeoutError, OSError, Transient):
                if attempt == 2:
                    raise
                await asyncio.sleep(1 + attempt)
        raise Transient("segment failed")

    # ---------- ffmpeg / media verification ----------
    @staticmethod
    async def _run(cmd: list[str], timeout: int = 900) -> tuple[int, bytes]:
        proc = await asyncio.create_subprocess_exec(*cmd, stdout=asyncio.subprocess.PIPE,
                                                    stderr=asyncio.subprocess.PIPE)
        try:
            out, err = await asyncio.wait_for(proc.communicate(), timeout)
        except asyncio.TimeoutError:
            proc.kill()
            raise InvalidMedia("media tool timed out")
        return proc.returncode, out or err

    async def _ffmpeg_out(self, tmp: str, raws: list[str]) -> str:
        if not shutil.which("ffmpeg"):
            raise Skip("ffmpeg not installed on this host; HLS archiving unavailable")
        out = os.path.join(tmp, "video.mp4")
        cmd = ["ffmpeg", "-nostdin", "-y", "-loglevel", "error"]
        for r in raws:  # local files only: remote protocols are never opened by ffmpeg
            cmd += ["-protocol_whitelist", "file", "-i", r]
        cmd += ["-c", "copy", "-movflags", "+faststart", out]
        code, msg = await self._run(cmd)
        if code != 0 or not os.path.exists(out):
            raise InvalidMedia("could not assemble stream")
        for r in raws:
            os.remove(r)
        return out

    async def _to_mp4(self, path: str) -> str:
        if path.lower().endswith((".mp4", ".m4v")) or not shutil.which("ffmpeg"):
            return path
        out = os.path.splitext(path)[0] + "_c.mp4"
        code, _ = await self._run(["ffmpeg", "-nostdin", "-y", "-loglevel", "error", "-protocol_whitelist", "file",
                                   "-i", path, "-c", "copy", "-movflags", "+faststart", out])
        if code == 0 and os.path.exists(out):
            os.remove(path)
            return out
        return path  # sent as a document instead

    async def _probe_media(self, path: str) -> dict:
        if shutil.which("ffprobe"):
            code, out = await self._run(["ffprobe", "-v", "error", "-protocol_whitelist", "file",
                                         "-print_format", "json", "-show_format", "-show_streams", path], 120)
            try:
                info = json.loads(out)
            except ValueError:
                raise InvalidMedia("unreadable media")
            vs = next((s for s in info.get("streams", []) if s.get("codec_type") == "video"), None)
            if code != 0 or not vs:
                raise InvalidMedia("no video stream")
            try:
                dur = int(float(info.get("format", {}).get("duration") or 0)) or None
            except ValueError:
                dur = None
            return {"duration": dur, "width": vs.get("width"), "height": vs.get("height")}
        with open(path, "rb") as f:
            head = f.read(16)
        if not (head[4:8] in (b"ftyp", b"moov", b"mdat", b"free", b"wide") or head[:4] == b"\x1aE\xdf\xa3"):
            raise InvalidMedia("unrecognised media header")
        return {}

    async def _save_link(self, src, reason: str) -> None:
        """Fallback for videos that cannot be uploaded (too big, DASH, encrypted, live, blocked...):
        the CDN link itself is saved in the channel, so no video is ever dropped."""
        sid = src["id"]
        try:
            msg = await self._send_link(src, reason)
        except ChannelError:
            await self.db.execute("UPDATE video_sources SET status='verified' WHERE id=$1", sid)
            if not self._warned_channel:
                self._warned_channel = True
                await self.notify("⚠️ Archive channel is not usable. Add the bot as an admin that can post, "
                                  "or set the channel again in ⚙️ Settings. Archiving will retry automatically.")
            await asyncio.sleep(60)
            return
        except (Transient, TelegramNetworkError) as e:
            await self._backoff(src, str(e) or type(e).__name__, "verified")
            return
        await self.db.execute("UPDATE video_sources SET status='archived', tg_message_id=$2, archived_at=now(), "
                              "last_error=$3 WHERE id=$1", sid, msg.message_id, ("link only: " + reason)[:200])

    async def _send_link(self, src, reason: str):
        chat_id = await self.channel_id()
        esc = html.escape
        text = (f"🔗 <b>CDN link</b> ({esc(src['video_type'].upper())}) - not uploaded: {esc(reason[:150])}\n\n"
                f"<code>{esc(src['video_url'])}</code>\n\n"
                f"🌐 {esc(src['cdn_domain'])}\n📄 {esc(src['page_url'][:600])}")
        for _ in range(4):
            try:
                msg = await self.bot.send_message(chat_id, text[:4000], disable_web_page_preview=True)
                await self._mirror(chat_id, msg.message_id)
                return msg
            except TelegramRetryAfter as e:
                await asyncio.sleep(e.retry_after + 1)
            except TelegramForbiddenError:
                raise ChannelError()
            except TelegramBadRequest as e:
                m = str(e).lower()
                if any(k in m for k in ("chat not found", "not enough rights", "chat_write_forbidden", "peer_id_invalid")):
                    raise ChannelError()
                raise Transient("Telegram rejected the link message")
        raise Transient("Telegram rate limit")

    async def _send(self, path: str, meta: dict, src):
        msg = await self._send_primary(path, meta, src)
        await self._mirror(await self.channel_id(), msg.message_id)
        return msg

    async def _send_primary(self, path: str, meta: dict, src):
        chat_id = await self.channel_id()
        # No CDN name / source URL in the channel post; only the Join button below.
        caption = (await get_caption(self.db) or "")[:1024] or None
        buttons = await get_buttons(self.db)
        markup = build_markup(buttons)
        if (os.path.getsize(path) > CLOUD_LIMIT_MB * 1024 * 1024 and not self.cfg.local_bot_api
                and self.uploader and self.uploader.ready):
            try:
                res = await self.uploader.send_video(chat_id, path, caption, meta)
            except Exception as e:
                name = type(e).__name__
                if name in ("ChatWriteForbiddenError", "ChatAdminRequiredError", "ChannelPrivateError", "ValueError"):
                    raise ChannelError()
                log.warning("Large upload failed: %s", name)
                raise Transient(f"large upload failed ({name})")
            if markup:  # Telethon path: attach the (coloured) buttons through the Bot API afterwards
                try:
                    await self.bot.edit_message_reply_markup(chat_id=chat_id, message_id=res.message_id,
                                                             reply_markup=markup)
                except Exception as e:
                    log.warning("Could not attach buttons to large upload: %s", type(e).__name__)
            return res
        for _ in range(4):
            try:
                return await self.bot.send_video(
                    chat_id, FSInputFile(path), caption=caption, reply_markup=markup, supports_streaming=True,
                    duration=meta.get("duration"), width=meta.get("width"), height=meta.get("height"))
            except TelegramRetryAfter as e:
                await asyncio.sleep(e.retry_after + 1)
            except TelegramForbiddenError:
                raise ChannelError()
            except TelegramBadRequest as e:
                m = str(e).lower()
                if any(k in m for k in ("chat not found", "not enough rights", "chat_write_forbidden", "peer_id_invalid")):
                    raise ChannelError()
                if "too big" in m or "too large" in m:
                    raise TooLarge("rejected by Telegram: file too large")
                try:
                    return await self.bot.send_document(chat_id, FSInputFile(path), caption=caption,
                                                        reply_markup=markup)
                except TelegramBadRequest:
                    raise InvalidMedia("Telegram rejected the file")
        raise Transient("Telegram rate limit")
