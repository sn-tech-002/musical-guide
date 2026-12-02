"""Admin-only Telegram UI (aiogram 3)."""
from __future__ import annotations

import asyncio
import html
import io
import json
import logging
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from urllib.parse import urlsplit

from aiogram import BaseMiddleware, Bot, F, Router
from aiogram.filters import Command, CommandObject, CommandStart, StateFilter
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.types import (BufferedInputFile, CallbackQuery, InlineKeyboardButton, InlineKeyboardMarkup,
                           KeyboardButton, Message, ReplyKeyboardMarkup)
from aiogram.utils.keyboard import InlineKeyboardBuilder

from .backup import ImportFormatError, apply_import, build_export, parse_import, read_json_bytes
from .config import add_secret
from .quicksave import MAX_LINKS, extract_urls
from .extractors import analyze
from .security import UnsafeURL, same_site, validate_url
from .postmeta import (CAPTION_KEY, DEFAULT_BUTTONS, MAX_BUTTONS, STYLE_ICON, STYLES, get_buttons, get_caption,
                       parse_button, save_buttons)

log = logging.getLogger(__name__)

B = dict(add="➕ Add Website", start="▶️ Start Scan", pause="⏸️ Pause Scan", resume="▶️ Resume Scan",
         rescan="🔄 Re-scan", status="📊 Scan Status", cdn="🎬 CDN Sources", db="🗄️ Database",
         export="📤 Export JSON", imp="📥 Import JSON", backup="💾 Backup", settings="⚙️ Settings",
         qs="📥 Quick Save", ids="🔢 ID Scan", dash="🏠 Dashboard")
MENU_TEXTS = set(B.values())
EMOJI = {"archived": "📤", "verified": "✅", "pending": "⏳", "verifying": "⏳", "processing": "⏳",
         "failed": "❌", "invalid": "❌", "expired": "⌛", "skipped": "⏭️"}


class S(StatesGroup):
    add_url = State()
    import_file = State()
    channel = State()
    channel_edit = State()
    channel_name = State()
    depth = State()
    conc = State()
    rule = State()
    add_example = State()
    id_scan = State()
    vcap = State()
    vbtn_add = State()
    vbtn_edit = State()


@dataclass
class Ctx:
    bot: Bot
    cfg: object
    db: object
    net: object
    crawler: object
    pipeline: object
    backups: object
    quick: object
    rules: object


class AdminGuard(BaseMiddleware):
    """Ignores everyone except the configured admin(s) and throttles bursts.

    Strangers are never served, but they are logged, and on /start or /id they are told their own
    Telegram ID, so a wrong ADMIN_ID is easy to spot and fix.
    """

    def __init__(self, admin_ids) -> None:
        self.admin_ids, self._last, self._told = admin_ids, {}, {}

    async def __call__(self, handler, event, data):
        user = data.get("event_from_user")
        if not user:
            return None
        if user.id not in self.admin_ids:
            now = time.monotonic()
            if now - self._told.get(user.id, 0) > 60:
                self._told[user.id] = now
                log.warning("Ignored message from non-admin user id=%s (ADMIN_ID is %s)", user.id,
                            ",".join(str(a) for a in sorted(self.admin_ids)))
                if isinstance(event, Message) and (event.text or "").split("@")[0].strip() in ("/start", "/id"):
                    try:
                        await event.answer(f"⛔ Not authorized.\nYour Telegram ID: <code>{user.id}</code>\n"
                                           "Set ADMIN_ID to this number and restart the bot.")
                    except Exception:
                        pass
            return None
        if isinstance(event, Message) and event.chat.type != "private":
            return None
        now = time.monotonic()
        if now - self._last.get(user.id, 0) < 0.3:
            if isinstance(event, CallbackQuery):
                await event.answer()
            return None
        self._last[user.id] = now
        return await handler(event, data)


def main_kb() -> ReplyKeyboardMarkup:
    return ReplyKeyboardMarkup(keyboard=[[KeyboardButton(text=B["dash"])]], resize_keyboard=True,
                               is_persistent=True, input_field_placeholder="Paste video links to Quick Save…")


def with_home(markup: InlineKeyboardMarkup) -> InlineKeyboardMarkup:
    """Adds a 🏠 Dashboard row to any inline panel."""
    rows = [list(r) for r in markup.inline_keyboard]
    rows.append([InlineKeyboardButton(text="🏠 Dashboard", callback_data="dash:home")])
    return InlineKeyboardMarkup(inline_keyboard=rows)


def box(s) -> str:
    rows = [("Websites:", s["websites"]), ("Pages scanned:", s["pages"]), ("CDN found:", s["sources"]),
            ("Processed:", s["processed"]), ("Archived:", s["archived"]), ("Failed:", s["failed"]),
            ("Pending:", s["pending"])]
    w = 24
    out = ["╭" + "─" * w + "╮", "│" + "VIDEO CDN COLLECTOR".center(w) + "│", "├" + "─" * w + "┤"]
    out += ["│ " + f"{k:<14}{v:>8,}" + " │" for k, v in rows]
    out.append("╰" + "─" * w + "╯")
    return "<pre>" + "\n".join(out) + "</pre>"


def mask(v) -> str:
    return "not set" if not v else "••••" + str(v)[-4:]


def short(url: str, n: int = 60) -> str:
    p = urlsplit(url)
    s = f"{p.hostname}{p.path}"
    return html.escape(s if len(s) <= n else s[: n - 1] + "…")


def build_router(ctx: Ctx) -> Router:
    r = Router()
    db = ctx.db

    async def pick(msg: Message, action: str, title: str):
        sites = await db.fetch("SELECT id, host FROM websites WHERE base_url NOT LIKE 'manual://%' ORDER BY id")
        if not sites:
            return await msg.answer("No websites yet. Use ➕ Add Website first.")
        if len(sites) == 1:
            return await msg.answer(await run_action(action, sites[0]["id"]))
        kb = InlineKeyboardBuilder()
        for s in sites:
            kb.button(text=s["host"][:40], callback_data=f"ws:{action}:{s['id']}")
        kb.adjust(1)
        await msg.answer(title, reply_markup=kb.as_markup())

    async def run_action(action: str, site_id: int) -> str:
        c = ctx.crawler
        if action == "scan":
            return await c.start(site_id, "full")
        if action == "rescan":
            return await c.start(site_id, "incremental")
        if action == "pause":
            return await c.pause(site_id)
        return await c.resume(site_id)

    # ---------- start / menu ----------
    async def dash_view():
        st = await db.stats()
        auto = await db.setting("auto_archive", "0") == "1"
        cid = await ctx.pipeline.channel_id()
        running = await db.fetchval("SELECT count(*) FROM scan_jobs WHERE status='running'")
        if cid is None:
            chan = "⚠️ <b>not set</b> — open 🔒 Archive Channels"
        else:
            c = await find_channel(cid)
            chan = f"<b>{html.escape((c or {}).get('title') or 'Channel')}</b> <code>{mask(cid)}</code>"
            n_extra = len(await ctx.pipeline.mirror_ids())
            if n_extra:
                chan += f" + <b>{n_extra}</b> extra"
        text = ("🛰 <b>VIDEO CDN COLLECTOR</b> · Control Center\n" + box(st) +
                f"\n{'🟢' if running else '⚪'} Scans running: <b>{running}</b>  ·  "
                f"{'🟢' if auto else '🔴'} Auto archive: <b>{'ON' if auto else 'OFF'}</b>\n"
                f"🔒 Archive channel: {chan}\n"
                f"🕒 <i>{datetime.now(timezone.utc):%H:%M:%S} UTC</i>")
        kb = InlineKeyboardBuilder()
        for label, key in (("➕ Add Website", "add"), ("📥 Quick Save", "qs"),
                           ("🔢 ID Scan", "ids"), ("🎬 CDN Sources", "cdn"),
                           ("▶️ Start Scan", "start"), ("⏸ Pause Scan", "pause"),
                           ("⏯ Resume Scan", "resume"), ("🔄 Re-scan", "rescan"),
                           ("📊 Scan Status", "status"), ("🗄 Database", "db"),
                           ("📤 Export JSON", "export"), ("📥 Import JSON", "imp"),
                           ("💾 Backup", "backup"), ("⚙️ Settings", "settings"),
                           ("🔒 Archive Channels", "channels"), ("🎞 Caption & Buttons", "caption"),
                           ("🎯 CDN Rules", "rules"),
                           (f"⚡ Auto Archive: {'ON' if auto else 'OFF'}", "auto")):
            kb.button(text=label, callback_data=f"dash:{key}")
        kb.button(text="📡 Multi-Channel Save", callback_data="dash:multi")
        kb.button(text="🔄 Refresh", callback_data="dash:refresh")
        kb.adjust(*([2] * 9), 1, 1)
        return text, kb.as_markup()

    @r.message(CommandStart())
    @r.message(Command("menu"))
    @r.message(F.text == B["dash"])
    async def start(m: Message, state: FSMContext):
        await state.clear()
        await m.answer("👋 Welcome back, admin. Tap <b>🏠 Dashboard</b> any time to return here.",
                       reply_markup=main_kb())
        t, kb = await dash_view()
        await m.answer(t, reply_markup=kb)

    @r.callback_query(F.data.startswith("dash:"))
    async def dash_cb(cb: CallbackQuery, state: FSMContext):
        key = cb.data.split(":", 1)[1]
        m = cb.message
        if key == "auto":
            cur = await db.setting("auto_archive", "0") == "1"
            if not cur and await ctx.pipeline.channel_id() is None:
                return await cb.answer("Add an archive channel first (🔒 Archive Channels).", show_alert=True)
            await db.set_setting("auto_archive", "0" if cur else "1")
            key = "refresh"
        await cb.answer("Updated" if key == "refresh" else None)
        if key in ("home", "refresh"):
            await state.clear()
            t, kb = await dash_view()
            return await show(cb, t, kb)
        await state.clear()
        if key == "settings":
            t, kb = await settings_panel()
            return await show(cb, t, kb)
        if key == "channels":
            t, kb = await ch_panel()
            return await show(cb, t, kb)
        if key == "multi":
            t, kb = await mc_panel()
            return await show(cb, t, kb)
        if key == "status":
            return await show(cb, await status_text(), status_kb())
        if key == "cdn":
            t, kb = await sources_page(0)
            return await show(cb, t, kb, disable_web_page_preview=True)
        if key == "db":
            t, kb = await db_panel()
            return await show(cb, t, kb)
        if key == "backup":
            t, kb = await backup_panel()
            return await show(cb, t, kb)
        if key == "caption":
            return await vp_show(m, edit=True)
        if key == "rules":
            t, kb = rules_panel()
            return await show(cb, t, kb, disable_web_page_preview=True)
        scans = {"start": ("scan", "Which website to scan?"), "rescan": ("rescan", "Which website to re-scan?"),
                 "pause": ("pause", "Pause which scan?"), "resume": ("resume", "Resume which scan?")}
        if key in scans:
            return await pick(m, *scans[key])
        handlers = {"add": add_site, "qs": qs_help, "ids": ids_help, "imp": imp, "export": export}
        if key in handlers:
            return await handlers[key](m, state)

    # ---------- add website ----------
    @r.message(F.text == B["add"])
    async def add_site(m: Message, state: FSMContext):
        await state.set_state(S.add_url)
        await m.answer("Send the main website URL, e.g. <code>https://example.com</code>\n\n"
                       "Tip: add an example video URL after it (same message, space-separated) so the bot learns the right CDN.\n\n"
                       "Only add sites you are allowed to crawl and archive from. robots.txt is respected; "
                       "logins, paywalls and DRM are never bypassed.")

    @r.message(S.add_url, F.text)
    async def add_site_url(m: Message, state: FSMContext):
        parts = m.text.strip().split()
        raw = parts[0]
        try:
            url = validate_url(raw if "://" in raw else "https://" + raw)
        except UnsafeURL as e:
            return await m.answer(f"❌ Invalid or blocked URL ({html.escape(str(e))}). Try again or press a menu button.")
        p = urlsplit(url)
        base = f"{p.scheme}://{p.netloc.lower()}"
        examples = [x for x in parts[1:] if x.lower().startswith(("http://", "https://"))]
        await state.update_data(base=base, examples=examples)
        kb = InlineKeyboardBuilder()
        kb.button(text="✅ I'm authorized — add", callback_data="addsite:ok")
        kb.button(text="✖ Cancel", callback_data="addsite:no")
        kb.adjust(1)
        ex = f"\nExample video URL(s): {len(examples)}" if examples else ""
        await m.answer(f"Add <code>{html.escape(base)}</code>?{ex}\nConfirm you have the right to crawl it.",
                       reply_markup=kb.as_markup())

    def site_key(base: str) -> str:
        h = (urlsplit(base).hostname or "").lower()
        return h[4:] if h.startswith("www.") else h

    async def learn_examples(base: str, examples: list[str]) -> tuple[list[dict], list[str]]:
        ok, bad = [], []
        for ex in examples:
            try:
                ok.append(await ctx.rules.add(ex, site_key(base)))
            except (UnsafeURL, ValueError):
                bad.append(ex)
        return ok, bad

    def rules_text(rules: list[dict], bad: list[str]) -> str:
        t = "".join(f"\n🎯 CDN learned: <code>{html.escape(x['host'])}</code> <code>{html.escape(x['path'])}</code>"
                    + ("\n🧩 ID pattern learned: if a page hides the video link, I rebuild it from the page's id."
                       if x.get("tpl") else "") for x in rules)
        return t + (f"\n⚠️ Ignored {len(bad)} invalid example(s)." if bad else "")

    @r.callback_query(F.data.startswith("addsite:"))
    async def add_site_confirm(cb: CallbackQuery, state: FSMContext):
        data = await state.get_data()
        base = data.get("base")
        examples = data.get("examples") or []
        await state.clear()
        if cb.data.endswith("no") or not base:
            return await cb.message.edit_text("Cancelled.")
        sid = await db.fetchval(
            "INSERT INTO websites(base_url,host) VALUES($1,$2) ON CONFLICT (base_url) DO UPDATE "
            "SET host=EXCLUDED.host RETURNING id", base, urlsplit(base).hostname)
        kb = InlineKeyboardBuilder()
        kb.button(text="▶️ Start scan now", callback_data=f"ws:scan:{sid}")
        if examples:
            ok, bad = await learn_examples(base, examples)
            await cb.message.edit_text(f"✅ Added <code>{html.escape(base)}</code>" + rules_text(ok, bad)
                                       + "\nOnly videos matching this CDN will be kept.", reply_markup=kb.as_markup())
        else:
            await state.set_state(S.add_example)
            await state.update_data(base=base, sid=sid)
            kb.button(text="⏭ Skip (auto-detect)", callback_data="adex:skip")
            kb.adjust(1)
            await cb.message.edit_text(
                f"✅ Added <code>{html.escape(base)}</code>\n\n🎯 Now send <b>one correct video URL</b> from this site "
                "(its CDN link), e.g. <code>https://cdn2.example.com/5000/5426/5426.mp4</code>\n"
                "The bot learns the CDN and keeps only matching videos. You can send several (one per CDN).",
                reply_markup=kb.as_markup())
        await cb.answer()

    @r.message(S.add_example, F.text)
    async def add_example(m: Message, state: FSMContext):
        data = await state.get_data()
        base, sid = data.get("base"), data.get("sid")
        toks = [x for x in m.text.split() if x.lower().startswith(("http://", "https://"))]
        if not toks or not base:
            return await m.answer("Send a full video URL (starting with https://), or press ⏭ Skip.")
        ok, bad = await learn_examples(base, toks)
        if not ok:
            return await m.answer("❌ Couldn't use that URL. Send a full video URL, or press ⏭ Skip.")
        await state.clear()
        kb = InlineKeyboardBuilder()
        kb.button(text="▶️ Start scan now", callback_data=f"ws:scan:{sid}")
        await m.answer("✅ Saved." + rules_text(ok, bad) + "\nOnly videos matching this CDN will be kept.",
                       reply_markup=kb.as_markup())

    @r.callback_query(F.data == "adex:skip")
    async def add_example_skip(cb: CallbackQuery, state: FSMContext):
        await state.clear()
        await cb.answer("Skipped")
        await cb.message.answer("OK, junk (ads/banners/previews) is filtered automatically. "
                                "You can add a CDN example any time with /cdnrule.")

    # ---------- scan control ----------
    for key, action, title in (("start", "scan", "Which website to scan?"), ("rescan", "rescan", "Which website to re-scan?"),
                               ("pause", "pause", "Pause which scan?"), ("resume", "resume", "Resume which scan?")):
        def make(action=action, title=title):
            async def h(m: Message, state: FSMContext):
                await state.clear()
                await pick(m, action, title)
            return h
        r.message(F.text == B[key])(make())

    @r.callback_query(F.data.startswith("ws:"))
    async def ws_cb(cb: CallbackQuery):
        _, action, sid = cb.data.split(":")
        text = await run_action(action, int(sid))
        await cb.message.answer(text)
        await cb.answer()

    # ---------- status ----------
    async def status_text() -> str:
        jobs = await db.fetch("""
            SELECT DISTINCT ON (w.id) w.host, j.status, j.mode, j.pages_scanned, j.sources_found, j.id,
                   (SELECT count(*) FROM crawl_queue q WHERE q.job_id=j.id AND q.state IN ('pending','processing')) AS q
            FROM websites w LEFT JOIN scan_jobs j ON j.website_id=w.id WHERE w.base_url NOT LIKE 'manual://%' ORDER BY w.id, j.id DESC""")
        lines = [box(await db.stats())]
        for j in jobs:
            if j["status"] is None:
                lines.append(f"🌐 <b>{html.escape(j['host'])}</b> — never scanned")
            else:
                lines.append(f"🌐 <b>{html.escape(j['host'])}</b> — {j['status']} ({j['mode']})\n"
                             f"   pages {j['pages_scanned']:,} · new sources {j['sources_found']:,} · queued {j['q']:,}")
        return "\n".join(lines)

    def status_kb():
        kb = InlineKeyboardBuilder()
        kb.button(text="🔄 Refresh", callback_data="stat:refresh")
        return with_home(kb.as_markup())

    @r.message(F.text == B["status"])
    async def status(m: Message, state: FSMContext):
        await state.clear()
        await m.answer(await status_text(), reply_markup=status_kb())

    @r.callback_query(F.data == "stat:refresh")
    async def status_refresh(cb: CallbackQuery):
        try:
            await cb.message.edit_text(await status_text(), reply_markup=status_kb())
        except Exception:
            pass
        await cb.answer("Updated")

    # ---------- CDN sources ----------
    async def sources_page(page: int):
        per = 8
        rows = await db.fetch("SELECT cdn_domain, video_type, format, status, video_url FROM video_sources "
                              "ORDER BY id DESC LIMIT $1 OFFSET $2", per, page * per)
        total = await db.fetchval("SELECT count(*) FROM video_sources")
        text = "🎬 <b>CDN Sources</b>\n"
        if page == 0:
            top = await db.fetch("SELECT cdn_domain, count(*) c FROM video_sources GROUP BY 1 ORDER BY c DESC LIMIT 6")
            text += "\n<b>Top CDN domains</b>\n" + ("\n".join(f"• {html.escape(t['cdn_domain'])} — {t['c']:,}" for t in top) or "—") + "\n"
        text += f"\n<b>Latest</b> (page {page + 1}/{max(1, -(-total // per))})\n"
        text += "\n".join(f"{EMOJI.get(x['status'], '•')} {x['video_type']}/{html.escape(x['format'] or '?')} · {short(x['video_url'])}"
                         for x in rows) or "No sources yet."
        kb = InlineKeyboardBuilder()
        if page > 0:
            kb.button(text="⬅️ Prev", callback_data=f"src:{page - 1}")
        if (page + 1) * per < total:
            kb.button(text="Next ➡️", callback_data=f"src:{page + 1}")
        return text, with_home(kb.as_markup())

    @r.message(F.text == B["cdn"])
    async def cdn(m: Message, state: FSMContext):
        await state.clear()
        t, kb = await sources_page(0)
        await m.answer(t, reply_markup=kb, disable_web_page_preview=True)

    @r.callback_query(F.data.startswith("src:"))
    async def cdn_page(cb: CallbackQuery):
        t, kb = await sources_page(int(cb.data.split(":")[1]))
        await cb.message.edit_text(t, reply_markup=kb, disable_web_page_preview=True)
        await cb.answer()

    # ---------- database ----------
    async def db_panel():
        rows = await db.fetch("SELECT status, count(*) c FROM video_sources GROUP BY 1 ORDER BY c DESC")
        text = box(await db.stats()) + "\n<b>By status</b>\n" + (
            "\n".join(f"{EMOJI.get(x['status'], '•')} {x['status']}: {x['c']:,}" for x in rows) or "—")
        kb = InlineKeyboardBuilder()
        kb.button(text="🔁 Retry failed / expired / invalid", callback_data="db:retry")
        return text, with_home(kb.as_markup())

    @r.message(F.text == B["db"])
    async def database(m: Message, state: FSMContext):
        await state.clear()
        t, kb = await db_panel()
        await m.answer(t, reply_markup=kb)

    @r.callback_query(F.data == "db:retry")
    async def db_retry(cb: CallbackQuery):
        n = await db.fetchval("WITH u AS (UPDATE video_sources SET status='pending', attempts=0, next_try=NULL "
                              "WHERE status IN ('failed','expired','invalid') "
                              "OR (status='skipped' AND COALESCE(last_error,'') NOT ILIKE 'filtered by CDN rule%') "
                              "RETURNING 1) SELECT count(*) FROM u")
        await cb.answer(f"{n} sources re-queued", show_alert=True)

    # ---------- export / import ----------
    @r.message(F.text == B["export"])
    async def export(m: Message, state: FSMContext):
        await state.clear()
        await m.answer("⏳ Building export…")
        raw = await build_export(db)
        name = f"cdn_collector_{datetime.now(timezone.utc):%Y%m%d_%H%M}.json"
        if len(raw) > 40 * 1024 * 1024:
            import gzip
            raw, name = await asyncio.to_thread(gzip.compress, raw), name + ".gz"
        await m.answer_document(BufferedInputFile(raw, filename=name),
                                caption="📤 Export (no tokens, DB URL or channel ID included).")

    @r.message(F.text == B["imp"])
    async def imp(m: Message, state: FSMContext):
        await state.set_state(S.import_file)
        await m.answer("Upload a <code>.json</code> or <code>.json.gz</code> file. The structure is detected automatically, "
                       "validated, de-duplicated and merged. Nothing is deleted, and invalid files change nothing.\n"
                       "(Bot API download limit is 20 MB — use .gz for big files.)")

    @r.message(S.import_file, F.document)
    async def imp_file(m: Message, state: FSMContext):
        doc = m.document
        if doc.file_size and doc.file_size > 20 * 1024 * 1024 and not ctx.cfg.local_bot_api:
            return await m.answer("❌ File is over the 20 MB download limit. Compress it (.gz) and retry.")
        await m.answer("⏳ Validating…")
        try:
            buf = io.BytesIO()
            await ctx.bot.download(doc, destination=buf)
            data = await asyncio.to_thread(read_json_bytes, buf.getvalue())
            parsed = await asyncio.to_thread(parse_import, data)
        except ImportFormatError as e:
            return await m.answer(f"❌ Import rejected, nothing changed:\n{html.escape(str(e))}")
        await state.clear()
        try:
            await ctx.backups.create("pre-import")  # safety net
            async with db.tx() as conn:
                res = await apply_import(conn, parsed)
        except Exception:
            log.exception("Import failed")
            return await m.answer("❌ Import failed and was rolled back. Existing data is untouched.")
        extra = "\n⚠️ " + html.escape("; ".join(parsed.samples)) if parsed.samples else ""
        await m.answer(f"✅ Import complete ({html.escape(parsed.fmt)})\n"
                       f"Imported: <b>{res['imported']:,}</b>\nUpdated: <b>{res['updated']:,}</b>\n"
                       f"Skipped (duplicates): <b>{res['skipped']:,}</b>\nErrors: <b>{res['errors']:,}</b>{extra}")

    # ---------- backups ----------
    async def backup_panel():
        rows = await db.fetch("SELECT id, kind, created_at, size_bytes FROM backups ORDER BY id DESC LIMIT 8")
        kb = InlineKeyboardBuilder()
        kb.button(text="➕ Create backup now", callback_data="bk:new")
        for x in rows:
            kb.button(text=f"♻️ #{x['id']} {x['kind']} {x['created_at']:%m-%d %H:%M}", callback_data=f"bk:ask:{x['id']}")
            kb.button(text="⬇️", callback_data=f"bk:get:{x['id']}")
        kb.adjust(1, *([2] * len(rows)))
        return f"💾 <b>Backups</b> ({len(rows)} shown). Daily automatic backups are kept in the database.", with_home(kb.as_markup())

    @r.message(F.text == B["backup"])
    async def backup(m: Message, state: FSMContext):
        await state.clear()
        t, kb = await backup_panel()
        await m.answer(t, reply_markup=kb)

    @r.callback_query(F.data.startswith("bk:"))
    async def backup_cb(cb: CallbackQuery):
        parts = cb.data.split(":")
        act = parts[1]
        if act == "new":
            bid, size = await ctx.backups.create("manual")
            await cb.answer(f"Backup #{bid} created ({size // 1024} KB)", show_alert=True)
            t, kb = await backup_panel()
            await cb.message.edit_text(t, reply_markup=kb)
        elif act == "get":
            f = await ctx.backups.file_for(int(parts[2]))
            await cb.answer()
            if f:
                await cb.message.answer_document(f)
        elif act == "ask":
            kb = InlineKeyboardBuilder()
            kb.button(text="✅ Restore", callback_data=f"bk:do:{parts[2]}")
            kb.button(text="✖ Cancel", callback_data="bk:cancel")
            await cb.message.answer(f"⚠️ Restore backup #{parts[2]}? Current data will be replaced "
                                    "(a safety backup is created first, scans are paused).", reply_markup=kb.as_markup())
            await cb.answer()
        elif act == "do":
            await cb.message.edit_text("⏳ Restoring…")
            try:
                res = await ctx.backups.restore(int(parts[2]), ctx.crawler)
                await cb.message.edit_text(f"✅ Restored backup #{parts[2]}: {res['imported']:,} sources, "
                                           f"{res['websites']} websites. Scans were reset; start them again.")
            except Exception as e:
                log.exception("Restore failed")
                await cb.message.edit_text("❌ Restore failed; existing data is untouched." +
                                           (f"\n{html.escape(str(e))}" if isinstance(e, ImportFormatError) else ""))
            await cb.answer()
        else:
            await cb.message.edit_text("Cancelled.")
            await cb.answer()

    # ---------- settings ----------
    async def settings_panel():
        auto = await db.setting("auto_archive", "0") == "1"
        ch = await ctx.pipeline.channel_id()
        abk = await db.setting("auto_backup", "1") == "1"
        dm = await db.setting("backup_to_admin", "1") == "1"
        depth = await db.setting("max_depth", str(ctx.cfg.default_max_depth))
        conc = await db.setting("concurrency", str(ctx.cfg.crawl_concurrency))
        kb = InlineKeyboardBuilder()
        kb.button(text=f"Auto Archive: {'ON ✅' if auto else 'OFF ⛔'}", callback_data="st:auto")
        kb.button(text=f"🔒 Archive channel: {mask(ch)}", callback_data="st:channel")
        kb.button(text=f"Daily backup: {'ON' if abk else 'OFF'}", callback_data="st:abk")
        kb.button(text=f"Send backup to me: {'ON' if dm else 'OFF'}", callback_data="st:dm")
        kb.button(text=f"Max crawl depth: {depth}", callback_data="st:depth")
        kb.button(text=f"Crawl concurrency: {conc}", callback_data="st:conc")
        kb.button(text=f"🎯 CDN rules ({len(ctx.rules.rules)})", callback_data="st:rules")
        kb.button(text="📡 Multi-Channel Save", callback_data="mc:menu")
        kb.button(text="🎞 Video caption & buttons", callback_data="vp:menu")
        kb.adjust(1)
        return "⚙️ <b>Settings</b>", with_home(kb.as_markup())

    @r.message(F.text == B["settings"])
    async def settings(m: Message, state: FSMContext):
        await state.clear()
        t, kb = await settings_panel()
        await m.answer(t, reply_markup=kb)

    async def refresh_settings(cb: CallbackQuery):
        t, kb = await settings_panel()
        try:
            await cb.message.edit_text(t, reply_markup=kb)
        except Exception:
            pass

    @r.callback_query(F.data.startswith("st:"))
    async def settings_cb(cb: CallbackQuery, state: FSMContext):
        act = cb.data.split(":")[1]
        if act == "auto":
            cur = await db.setting("auto_archive", "0") == "1"
            if not cur and await ctx.pipeline.channel_id() is None:
                return await cb.answer("Set the archive channel first.", show_alert=True)
            await db.set_setting("auto_archive", "0" if cur else "1")
        elif act in ("abk", "dm"):
            key = "auto_backup" if act == "abk" else "backup_to_admin"
            await db.set_setting(key, "0" if await db.setting(key, "1") == "1" else "1")
        elif act == "channel":
            await state.clear()
            t, kb = await ch_panel()
            await cb.message.answer(t, reply_markup=kb)
            return await cb.answer()
        elif act == "rules":
            t, kb = rules_panel()
            await cb.message.answer(t, reply_markup=kb, disable_web_page_preview=True)
            return await cb.answer()
        elif act == "depth":
            await state.set_state(S.depth)
            await cb.message.answer("Send the max crawl depth (0–10).")
            return await cb.answer()
        elif act == "conc":
            await state.set_state(S.conc)
            await cb.message.answer("Send crawl concurrency (1–10). Applies to the next scan start/resume.")
            return await cb.answer()
        await refresh_settings(cb)
        await cb.answer()

    # ---------- archive channels: add / verify / edit / delete / select ----------
    async def save_channels(lst: list) -> None:
        await db.set_setting("archive_channels", json.dumps(lst))

    async def load_channels() -> list:
        raw = await db.setting("archive_channels")
        try:
            lst = json.loads(raw) if raw else []
        except ValueError:
            lst = []
        lst = [c for c in lst if isinstance(c, dict) and str(c.get("id", "")).lstrip("-").isdigit()]
        if raw is None:  # first run: seed the list from ARCHIVE_CHANNEL_ID / the old single setting
            active = await ctx.pipeline.channel_id()
            if active is not None:
                lst.append({"id": active, "title": "Archive channel"})
                await save_channels(lst)
        for c in lst:
            add_secret(c["id"])
        return lst

    async def verify_channel(cid: int):
        """Returns (ok, title, reason). Needs: a channel, bot is admin, bot may post."""
        try:
            info = await ctx.bot.get_chat(cid)
        except Exception:
            return False, None, "the bot can't see this chat (wrong ID, or the bot was not added)"
        if info.type != "channel":
            return False, info.title, "this chat is not a channel"
        try:
            me = await ctx.bot.get_chat_member(cid, ctx.bot.id)
        except Exception:
            return False, info.title, "could not read the bot's role in the channel"
        if me.status == "creator":
            return True, info.title, "OK"
        if me.status != "administrator":
            return False, info.title, "the bot is not an admin of this channel"
        if getattr(me, "can_post_messages", True) is False:
            return False, info.title, "the bot is admin but has no 'Post messages' permission"
        return True, info.title, "OK"

    async def select_channel(cid) -> None:
        if cid is None:
            await db.set_setting("archive_channel_id", "")  # explicit 'none' (env value is ignored)
        else:
            add_secret(cid)
            await db.set_setting("archive_channel_id", str(cid))
            await ctx.pipeline.set_extra_ids([i for i in await ctx.pipeline.extra_ids() if i != cid])

    def parse_cid(m: Message):
        origin = getattr(m, "forward_origin", None)
        chat = getattr(origin, "chat", None) if origin else None
        raw = str(chat.id) if chat else (m.text or "").strip()
        return int(raw) if raw.lstrip("-").isdigit() else None

    async def find_channel(cid: int):
        return next((c for c in await load_channels() if int(c["id"]) == cid), None)

    async def ch_panel():
        lst = await load_channels()
        active = await ctx.pipeline.channel_id()
        extras = await ctx.pipeline.mirror_ids()
        kb = InlineKeyboardBuilder()
        for c in lst:
            icon = "✅" if int(c["id"]) == active else ("📤" if int(c["id"]) in extras else "⚪")
            title = (c.get("title") or "Channel")[:24]
            kb.button(text=f"{icon} {title} {mask(c['id'])}", callback_data=f"ch:o:{c['id']}")
        kb.button(text="➕ Add channel", callback_data="ch:add")
        kb.button(text="⬅️ Back to Settings", callback_data="ch:back")
        kb.adjust(1)
        text = ("🔒 <b>Archive channels</b>\n✅ = main channel · 📤 = extra channel (gets a copy of every video too). "
                "Tap a channel to select, verify, edit or delete it. You can save to up to 5 channels at once."
                + ("" if lst else "\n\nNo channel added yet — tap ➕ Add channel."))
        return text, with_home(kb.as_markup())

    async def ch_detail(cid: int):
        c = await find_channel(cid)
        if not c:
            return None
        active = await ctx.pipeline.channel_id()
        on = cid == active
        is_extra = cid in await ctx.pipeline.mirror_ids()
        kb = InlineKeyboardBuilder()
        if not on:
            kb.button(text="✅ Select as active", callback_data=f"ch:sel:{cid}")
            kb.button(text=f"📤 Also post here: {'ON ✅' if is_extra else 'OFF ⛔'}", callback_data=f"ch:ext:{cid}")
        kb.button(text="🔍 Verify", callback_data=f"ch:ver:{cid}")
        kb.button(text="✏️ Edit ID", callback_data=f"ch:edt:{cid}")
        kb.button(text="🏷 Rename", callback_data=f"ch:ren:{cid}")
        kb.button(text="🗑 Delete", callback_data=f"ch:del:{cid}")
        kb.button(text="⬅️ All channels", callback_data="ch:menu")
        kb.adjust(1)
        text = (f"🔒 <b>{html.escape(c.get('title') or 'Channel')}</b>\n"
                f"ID: <code>{mask(cid)}</code>\n"
                f"Status: {'✅ MAIN — videos are posted here' if on else ('📤 EXTRA — also gets a copy of every video' if is_extra else '⚪ not used')}")
        return text, kb.as_markup()

    async def show(cb: CallbackQuery, text: str, markup, **kw) -> None:
        try:
            await cb.message.edit_text(text, reply_markup=markup, **kw)
        except Exception as e:
            if "not modified" not in str(e).lower():
                await cb.message.answer(text, reply_markup=markup, **kw)

    @r.callback_query(F.data.startswith("ch:"))
    async def ch_cb(cb: CallbackQuery, state: FSMContext):
        parts = cb.data.split(":", 2)
        act = parts[1]
        cid = int(parts[2]) if len(parts) > 2 and parts[2].lstrip("-").isdigit() else None
        if act == "menu":
            await state.clear()
            t, kb = await ch_panel()
            await show(cb, t, kb)
            return await cb.answer()
        if act == "back":
            await state.clear()
            t, kb = await settings_panel()
            await show(cb, t, kb)
            return await cb.answer()
        if act == "add":
            await state.set_state(S.channel)
            await cb.message.answer("➕ Send the private channel's numeric ID (e.g. <code>-1001234567890</code>) "
                                    "or forward any message from it. The bot must be an admin that can post.")
            return await cb.answer()
        if cid is None or not await find_channel(cid):
            await cb.answer("That channel no longer exists.", show_alert=True)
            t, kb = await ch_panel()
            return await show(cb, t, kb)
        if act == "o":
            t, kb = await ch_detail(cid)
            await show(cb, t, kb)
            return await cb.answer()
        if act in ("ver", "sel"):
            ok, title, why = await verify_channel(cid)
            lst = await load_channels()
            for c in lst:
                if int(c["id"]) == cid and title:
                    c["title"] = title
            await save_channels(lst)
            if act == "sel" and ok:
                await select_channel(cid)
            t, kb = await ch_detail(cid)
            await show(cb, t, kb)
            if ok:
                return await cb.answer("✅ Verified. Selected as active." if act == "sel" else "✅ Verified: the bot can post here.",
                                       show_alert=True)
            return await cb.answer(f"❌ {why}", show_alert=True)
        if act == "ext":
            extras = await ctx.pipeline.extra_ids()
            if cid in extras:
                extras.remove(cid)
                note = "Extra posting turned OFF for this channel."
            else:
                if len(await ctx.pipeline.mirror_ids()) >= 4:
                    return await cb.answer("Max 5 channels at once (1 main + 4 extra). Turn one off first.", show_alert=True)
                ok, title, why = await verify_channel(cid)
                if not ok:
                    return await cb.answer(f"❌ {why}", show_alert=True)
                extras.append(cid)
                note = "✅ Verified. Every new video will also be posted here."
            await ctx.pipeline.set_extra_ids(extras)
            t, kb = await ch_detail(cid)
            await show(cb, t, kb)
            return await cb.answer(note, show_alert=True)
        if act == "edt":
            await state.set_state(S.channel_edit)
            await state.update_data(cid=cid)
            await cb.message.answer("✏️ Send the NEW numeric ID for this channel (or forward a message from it).")
            return await cb.answer()
        if act == "ren":
            await state.set_state(S.channel_name)
            await state.update_data(cid=cid)
            await cb.message.answer("🏷 Send a new name for this channel (only shown in this panel).")
            return await cb.answer()
        if act == "del":
            kb = InlineKeyboardBuilder()
            kb.button(text="🗑 Yes, delete", callback_data=f"ch:delok:{cid}")
            kb.button(text="Cancel", callback_data=f"ch:o:{cid}")
            kb.adjust(2)
            await show(cb, "Delete this channel from the bot? (The channel itself is not touched, "
                           "already archived videos stay where they are.)", kb.as_markup())
            return await cb.answer()
        if act == "delok":
            was_active = cid == await ctx.pipeline.channel_id()
            lst = [c for c in await load_channels() if int(c["id"]) != cid]
            await save_channels(lst)
            await ctx.pipeline.set_extra_ids([i for i in await ctx.pipeline.extra_ids() if i != cid])
            if was_active:
                await select_channel(int(lst[0]["id"]) if lst else None)
            t, kb = await ch_panel()
            await show(cb, ("🗑 Deleted.\n\n" + t) + ("" if not (was_active and not lst) else
                       "\n\n⚠️ No active channel now — archiving is paused until you add one."), kb)
            return await cb.answer()
        await cb.answer()

    async def mc_panel():
        lst = await load_channels()
        active = await ctx.pipeline.channel_id()
        extras = await ctx.pipeline.mirror_ids()
        kb = InlineKeyboardBuilder()
        for c in lst:
            cid = int(c["id"])
            icon = "✅ MAIN" if cid == active else ("📤 ON" if cid in extras else "⚪ OFF")
            kb.button(text=f"{icon} · {(c.get('title') or 'Channel')[:22]} {mask(cid)}", callback_data=f"mc:t:{cid}")
        if len(lst) > 1:
            kb.button(text="📤 All ON", callback_data="mc:all")
            kb.button(text="⚪ All OFF", callback_data="mc:none")
        kb.button(text="➕ Add channel", callback_data="ch:add")
        kb.button(text="🔒 Manage channels", callback_data="ch:menu")
        kb.adjust(*([1] * len(lst)), *([2] if len(lst) > 1 else []), 1, 1)
        text = (f"📡 <b>Multi-Channel Save</b>\nEvery new video goes to <b>{1 + len(extras) if active is not None else 0}</b> "
                f"channel(s) at once.\n✅ MAIN = uploaded first · 📤 ON = instant copy · ⚪ OFF = not used.\n"
                f"Tap a channel to switch it ON/OFF (max 5 total)."
                + ("" if lst else "\n\nNo channel yet — tap ➕ Add channel."))
        return text, with_home(kb.as_markup())

    @r.callback_query(F.data.startswith("mc:"))
    async def mc_cb(cb: CallbackQuery, state: FSMContext):
        parts = cb.data.split(":")
        act = parts[1]
        active = await ctx.pipeline.channel_id()
        extras = await ctx.pipeline.extra_ids()
        msg = None
        if act == "t" and len(parts) > 2 and parts[2].lstrip("-").isdigit():
            cid = int(parts[2])
            if cid == active:
                return await cb.answer("This is the MAIN channel. Change it in 🔒 Manage channels.", show_alert=True)
            if cid in extras:
                extras.remove(cid)
            else:
                if len([i for i in extras if i != active]) >= 4:
                    return await cb.answer("Max 5 channels at once. Turn one off first.", show_alert=True)
                ok, _t, why = await verify_channel(cid)
                if not ok:
                    return await cb.answer(f"❌ {why}", show_alert=True)
                extras.append(cid)
            await ctx.pipeline.set_extra_ids(extras)
        elif act == "all":
            added, bad = [], 0
            for c in await load_channels():
                cid = int(c["id"])
                if cid == active or cid in extras or len(extras) >= 4:
                    continue
                ok, _t, _w = await verify_channel(cid)
                if ok:
                    extras.append(cid)
                else:
                    bad += 1
            await ctx.pipeline.set_extra_ids(extras)
            msg = f"{bad} channel(s) skipped (bot not admin)." if bad else None
        elif act == "none":
            await ctx.pipeline.set_extra_ids([])
        t, kb = await mc_panel()
        await show(cb, t, kb)
        await cb.answer(msg)

    async def finish_ch(m: Message, state: FSMContext, note: str):
        await state.clear()
        try:
            await m.delete()  # keep the ID out of the chat history
        except Exception:
            pass
        t, kb = await ch_panel()
        await m.answer(note + "\n\n" + t, reply_markup=kb)

    @r.message(S.channel)
    async def set_channel(m: Message, state: FSMContext):
        cid = parse_cid(m)
        if cid is None:
            return await m.answer("❌ That is not a numeric channel ID. Try again (or tap another menu button to cancel).")
        if await find_channel(cid):
            return await m.answer("ℹ️ This channel is already in the list.")
        ok, title, why = await verify_channel(cid)
        if not ok:
            return await m.answer(f"❌ Can't use that channel: {html.escape(why)}.\nFix it and send the ID again.")
        lst = await load_channels()
        lst.append({"id": cid, "title": title or "Channel"})
        await save_channels(lst)
        add_secret(cid)
        became_active = await ctx.pipeline.channel_id() is None
        if became_active:
            await select_channel(cid)
        await finish_ch(m, state, "✅ Channel added & verified" + (" — it is now the active archive channel." if became_active else "."))

    @r.message(S.channel_edit)
    async def edit_channel(m: Message, state: FSMContext):
        old = (await state.get_data()).get("cid")
        new = parse_cid(m)
        if new is None:
            return await m.answer("❌ That is not a numeric channel ID. Try again.")
        if new != old and await find_channel(new):
            return await m.answer("ℹ️ Another entry already uses that ID.")
        ok, title, why = await verify_channel(new)
        if not ok:
            return await m.answer(f"❌ Can't use that channel: {html.escape(why)}.\nSend a different ID.")
        was_active = old == await ctx.pipeline.channel_id()
        extras = await ctx.pipeline.extra_ids()
        if old in extras:
            await ctx.pipeline.set_extra_ids([new if i == old else i for i in extras])
        lst = await load_channels()
        for c in lst:
            if int(c["id"]) == old:
                c["id"], c["title"] = new, title or c.get("title") or "Channel"
        await save_channels(lst)
        add_secret(new)
        if was_active:
            await select_channel(new)
        await finish_ch(m, state, "✅ Channel ID updated & verified.")

    @r.message(S.channel_name)
    async def rename_channel(m: Message, state: FSMContext):
        name = (m.text or "").strip()[:40]
        if not name:
            return await m.answer("❌ Send a text name.")
        cid = (await state.get_data()).get("cid")
        lst = await load_channels()
        for c in lst:
            if int(c["id"]) == cid:
                c["title"] = name
        await save_channels(lst)
        await finish_ch(m, state, "✅ Renamed.")

    async def numeric_setting(m: Message, state: FSMContext, key: str, lo: int, hi: int):
        if not (m.text or "").strip().isdigit() or not lo <= int(m.text.strip()) <= hi:
            return await m.answer(f"❌ Send a number between {lo} and {hi}.")
        await db.set_setting(key, m.text.strip())
        await state.clear()
        t, kb = await settings_panel()
        await m.answer("✅ Saved.\n" + t, reply_markup=kb)

    @r.message(S.depth)
    async def set_depth(m: Message, state: FSMContext):
        await numeric_setting(m, state, "max_depth", 0, 10)

    @r.message(S.conc)
    async def set_conc(m: Message, state: FSMContext):
        await numeric_setting(m, state, "concurrency", 1, 10)

    # ---------- video post: caption + buttons ----------
    async def vp_panel():
        cap = await get_caption(db)
        btns = await get_buttons(db)
        t = ("🎞 <b>Video caption &amp; buttons</b>\nApplied to every video saved to the archive channel from now on.\n\n"
             f"📝 <b>Caption:</b>\n{cap if cap else '<i>(none)</i>'}\n\n"
             f"🔘 <b>Buttons ({len(btns)}/{MAX_BUTTONS}):</b>")
        if not btns:
            t += " <i>(none)</i>"
        kb = InlineKeyboardBuilder()
        kb.button(text="✏️ Set / Edit caption", callback_data="vp:cap")
        if cap:
            kb.button(text="🗑 Remove caption", callback_data="vp:capdel")
        for i, b in enumerate(btns):
            kb.button(text=f"✏️ {STYLE_ICON.get(b.get('style'), '⚪')} {b['text'][:40]}", callback_data=f"vp:e:{i}")
        if len(btns) < MAX_BUTTONS:
            kb.button(text="➕ Add button", callback_data="vp:add")
        kb.button(text="♻️ Reset buttons to default", callback_data="vp:reset")
        kb.adjust(1)
        return t, with_home(kb.as_markup())

    def colour_kb(prefix: str):
        kb = InlineKeyboardBuilder()
        for key, label in STYLES.items():
            kb.button(text=label, callback_data=f"{prefix}:{key}")
        kb.button(text="⚪ Default (grey)", callback_data=f"{prefix}:none")
        kb.adjust(2)
        return kb.as_markup()

    async def vp_show(target, edit: bool = False):
        t, kb = await vp_panel()
        if edit:
            try:
                return await target.edit_text(t, reply_markup=kb, disable_web_page_preview=True)
            except Exception:
                pass
        await target.answer(t, reply_markup=kb, disable_web_page_preview=True)

    @r.callback_query(F.data.startswith("vp:"))
    async def vp_cb(cb: CallbackQuery, state: FSMContext):
        parts = cb.data.split(":")
        act = parts[1]
        btns = await get_buttons(db)
        if act == "menu":
            await state.clear()
            await vp_show(cb.message)
        elif act == "cap":
            await state.set_state(S.vcap)
            await cb.message.answer("Send the new caption for all videos (max 1024 characters, HTML like "
                                    "<code>&lt;b&gt;bold&lt;/b&gt;</code> works). Send /cancel to abort.")
        elif act == "capdel":
            await db.set_setting(CAPTION_KEY, "")
            await vp_show(cb.message, edit=True)
        elif act == "add":
            await state.set_state(S.vbtn_add)
            await cb.message.answer("Send the new button as:\n<code>Button text | https://link</code>\n"
                                    "or <code>Join Now | @YourChannel</code>\n/cancel to abort.")
        elif act == "e" and len(parts) > 2 and parts[2].isdigit() and int(parts[2]) < len(btns):
            i = int(parts[2])
            b = btns[i]
            kb = InlineKeyboardBuilder()
            kb.button(text="✏️ Edit text / link", callback_data=f"vp:et:{i}")
            kb.button(text="🎨 Change colour", callback_data=f"vp:ec:{i}")
            kb.button(text="🗑 Delete", callback_data=f"vp:d:{i}")
            kb.button(text="⬅️ Back", callback_data="vp:menu")
            kb.adjust(1)
            await cb.message.answer(f"🔘 <b>{html.escape(b['text'])}</b>\n{html.escape(b['url'])}",
                                    reply_markup=kb.as_markup(), disable_web_page_preview=True)
        elif act == "et" and len(parts) > 2 and parts[2].isdigit() and int(parts[2]) < len(btns):
            await state.set_state(S.vbtn_edit)
            await state.update_data(idx=int(parts[2]))
            await cb.message.answer("Send the updated button as:\n<code>Button text | https://link</code>\n"
                                    "/cancel to abort.")
        elif act == "ec" and len(parts) > 2 and parts[2].isdigit() and int(parts[2]) < len(btns):
            await cb.message.answer("🎨 Pick a colour for this button:",
                                    reply_markup=colour_kb(f"vp:sc:{parts[2]}"))
        elif act == "sc" and len(parts) > 3 and parts[2].isdigit() and int(parts[2]) < len(btns):
            if parts[3] in STYLES:
                btns[int(parts[2])]["style"] = parts[3]
            else:
                btns[int(parts[2])].pop("style", None)
            await save_buttons(db, btns)
            await vp_show(cb.message)
        elif act == "nc" and len(parts) > 2:
            pend = (await state.get_data()).get("pending")
            if not pend or len(btns) >= MAX_BUTTONS:
                await state.clear()
                return await cb.answer("Expired, add the button again.", show_alert=True)
            if parts[2] in STYLES:
                pend["style"] = parts[2]
            btns.append(pend)
            await save_buttons(db, btns)
            await state.clear()
            await vp_show(cb.message)
        elif act == "d" and len(parts) > 2 and parts[2].isdigit() and int(parts[2]) < len(btns):
            btns.pop(int(parts[2]))
            await save_buttons(db, btns)
            await vp_show(cb.message)
        elif act == "reset":
            await save_buttons(db, list(DEFAULT_BUTTONS))
            await vp_show(cb.message)
        await cb.answer()

    @r.message(StateFilter(S.vcap, S.vbtn_add, S.vbtn_edit), Command("cancel"))
    async def vp_cancel(m: Message, state: FSMContext):
        await state.clear()
        await m.answer("Cancelled.")
        await vp_show(m)

    @r.message(S.vcap)
    async def vp_set_caption(m: Message, state: FSMContext):
        text = (m.html_text or m.text or "").strip()
        if not text or len(text) > 1024:
            return await m.answer("❌ Send text up to 1024 characters.")
        await db.set_setting(CAPTION_KEY, text)
        await state.clear()
        await m.answer("✅ Caption saved.")
        await vp_show(m)

    @r.message(S.vbtn_add)
    async def vp_add_button(m: Message, state: FSMContext):
        b = parse_button(m.text or "")
        if not b:
            return await m.answer("❌ Wrong format. Use: <code>Button text | https://link</code>")
        btns = await get_buttons(db)
        if len(btns) >= MAX_BUTTONS:
            return await m.answer(f"❌ Max {MAX_BUTTONS} buttons.")
        await state.clear()
        await state.update_data(pending=b)
        await m.answer("🎨 Pick a colour for the new button:", reply_markup=colour_kb("vp:nc"))

    @r.message(S.vbtn_edit)
    async def vp_edit_button(m: Message, state: FSMContext):
        b = parse_button(m.text or "")
        if not b:
            return await m.answer("❌ Wrong format. Use: <code>Button text | https://link</code>")
        idx = (await state.get_data()).get("idx", -1)
        btns = await get_buttons(db)
        if not 0 <= idx < len(btns):
            await state.clear()
            return await m.answer("❌ That button no longer exists.")
        if btns[idx].get("style"):
            b["style"] = btns[idx]["style"]
        btns[idx] = b
        await save_buttons(db, btns)
        await state.clear()
        await m.answer("✅ Button updated.")
        await vp_show(m)

    # ---------- CDN rules: "this is what a correct video URL looks like" ----------
    def rules_panel():
        kb = InlineKeyboardBuilder()
        lines = ["🎯 <b>CDN rules</b>\nFor a site with a rule, only video URLs that match it are kept."]
        for i, x in enumerate(ctx.rules.rules):
            lines.append(f"{i + 1}. <b>{html.escape(x['site'])}</b> → <code>{html.escape(x['host'])}</code> "
                         f"<code>{html.escape(x['path'])}</code>")
            kb.button(text=f"🗑 Delete #{i + 1}", callback_data=f"cr:del:{i}")
        if not ctx.rules.rules:
            lines.append("\nNo rules yet. Without a rule, only obvious junk (ads, banners, previews, thumbnails) is dropped.")
        lines.append("\nAdd one by sending a single <b>correct</b> video URL as an example, e.g.\n"
                     "<code>/cdnrule https://cdn2.example.com/5000/5426/5426.mp4</code>\n"
                     "Check a page with <code>/cdntest https://example.com/some-page</code>")
        kb.button(text="➕ Add rule", callback_data="cr:add")
        kb.adjust(1)
        return "\n".join(lines), with_home(kb.as_markup())

    async def add_rule(m: Message, raw: str, state: FSMContext | None = None):
        parts = raw.split()
        if not parts:
            return await m.answer("Send an example video URL.")
        try:
            rule = await ctx.rules.add(parts[0], parts[1] if len(parts) > 1 else None)
        except (UnsafeURL, ValueError) as e:
            return await m.answer(f"❌ Can't use that URL ({html.escape(str(e))}). Send a full video URL.")
        if state:
            await state.clear()
        n = await ctx.rules.clean(rule["site"], dry=True)
        kb = InlineKeyboardBuilder()
        if n:
            kb.button(text=f"🧹 Skip {n} non-matching saved sources", callback_data=f"cr:clean:{rule['site']}"[:64])
        await m.answer(f"✅ Rule saved\nSite: <b>{html.escape(rule['site'])}</b>\nCDN host: "
                       f"<code>{html.escape(rule['host'])}</code>\nPath shape: <code>{html.escape(rule['path'])}</code>\n\n"
                       "New scans of this site keep only matching videos."
                       + (f"\n{n} already-found, not-yet-archived sources don't match." if n else ""),
                       reply_markup=kb.as_markup() if n else None)

    @r.message(Command("cdnrule"))
    async def cdnrule_cmd(m: Message, command: CommandObject, state: FSMContext):
        if command.args:
            return await add_rule(m, command.args.strip())
        await state.set_state(S.rule)
        await m.answer("Send one <b>correct</b> video URL as an example, e.g. "
                       "<code>https://cdn2.example.com/5000/5426/5426.mp4</code>")

    @r.message(Command("cdnrules"))
    async def cdnrules_cmd(m: Message):
        t, kb = rules_panel()
        await m.answer(t, reply_markup=kb, disable_web_page_preview=True)

    @r.message(S.rule, F.text)
    async def rule_text(m: Message, state: FSMContext):
        await add_rule(m, m.text.strip(), state)

    @r.callback_query(F.data.startswith("cr:"))
    async def rules_cb(cb: CallbackQuery, state: FSMContext):
        _, act, *rest = cb.data.split(":", 2)
        if act == "add":
            await state.set_state(S.rule)
            await cb.message.answer("Send one <b>correct</b> video URL as an example.")
        elif act == "del" and rest:
            ok = await ctx.rules.remove(int(rest[0]))
            t, kb = rules_panel()
            try:
                await cb.message.edit_text(t, reply_markup=kb, disable_web_page_preview=True)
            except Exception:
                pass
            return await cb.answer("Deleted" if ok else "Not found")
        elif act == "clean" and rest:
            n = await ctx.rules.clean(rest[0])
            await cb.message.answer(f"🧹 {n} non-matching sources marked as skipped (nothing was deleted).")
        await cb.answer()

    @r.message(Command("cdntest"))
    async def cdntest(m: Message, command: CommandObject):
        raw = (command.args or "").strip().split()
        if not raw:
            return await m.answer("Usage: <code>/cdntest https://example.com/page</code>")
        try:
            url = validate_url(raw[0])
            res = await ctx.net.get(url, max_bytes=ctx.cfg.max_html_kb * 1024)
        except Exception as e:
            return await m.answer(f"❌ Could not open the page ({html.escape(type(e).__name__)}).")
        an = await asyncio.to_thread(analyze, res.url, res.text(), res.content_type)
        out = ctx.rules.verdicts(res.url, list(an.found))
        if not any(ok for _, ok in out):
            built = await ctx.rules.discover(ctx.net, res.url, res.text())
            out = [(f, True) for f in built] + out
        if not out:
            return await m.answer("No video URLs found on that page, and no CDN rule could rebuild one. "
                                  "Send a page link plus its real video URL and I'll adjust.")
        lines = [f"{'✅' if ok else '⛔'} <code>{html.escape(f.url[:110])}</code> ({f.via})" for f, ok in out[:15]]
        rs = ctx.rules.rules_for(res.url)
        await m.answer(f"Found {len(out)} candidate(s); rules for this site: {len(rs)}\n✅ kept · ⛔ dropped\n\n"
                       + "\n".join(lines), disable_web_page_preview=True)


    # ---------- quick save: paste many links, every video goes to the channel ----------
    @r.message(Command("id"))
    async def my_id(m: Message):
        await m.answer(f"Your Telegram ID: <code>{m.from_user.id}</code>")

    @r.message(F.text == B["qs"])
    async def qs_help(m: Message, state: FSMContext):
        await state.clear()
        await m.answer("📥 <b>Quick Save</b>\nJust paste your links (as many as you like, one per line or in one message) "
                       "or upload a <code>.txt</code> file of links. Direct video files, .m3u8 streams and public pages "
                       "with an embedded video are all supported. Every video found is saved to the archive channel, "
                       "even when Auto Archive is OFF.\n\n"
                       f"Limit: {MAX_LINKS} links per message. Files over {ctx.pipeline.limit_mb()} MB, encrypted/DRM "
                       "streams and pages blocked by robots.txt are skipped and reported.")

    async def quick_save(m: Message, urls: list[str]) -> None:
        urls = urls[:MAX_LINKS]
        if await ctx.pipeline.channel_id() is None:
            return await m.answer("⚠️ Set the archive channel first: ⚙️ Settings → Archive channel. Then send the links again.")
        batch = int(time.time() * 1000)
        status = await m.answer(f"🔎 Checking {len(urls)} link(s)…")
        res = await ctx.quick.submit(urls, batch)
        found = res["new"] + res["requeued"] + res["dup"]
        lines = [f"🔎 Links: {res['links']} · videos found: <b>{found}</b>"]
        if res["new"] or res["requeued"]:
            lines.append(f"📥 Queued for the channel: <b>{res['new'] + res['requeued']}</b>")
        if res["dup"]:
            lines.append(f"♻️ Already saved before: {res['dup']}")
        if res["none"]:
            lines.append(f"🚫 No video found: {len(res['none'])}")
        if res["bad"]:
            lines.append(f"❌ Could not open: {len(res['bad'])}")
        extra = [f"• {short(u, 45)} — {html.escape(str(why))[:40]}" for u, why in res["bad"][:5]]
        extra += [f"• {short(u, 45)} — no video" for u in res["none"][:5]]
        await status.edit_text("\n".join(lines) + ("\n\n" + "\n".join(extra[:8]) if extra else ""),
                               disable_web_page_preview=True)
        if res["new"] + res["requeued"]:
            prog = await m.answer("📥 <b>Quick Save</b>\nStarting…")
            ctx.quick.track(prog, batch)

    # ---------- ID scan: every CDN has its own template + its own position, 50 IDs per step ----------
    async def load_profiles() -> dict:
        raw = await ctx.db.setting("id_profiles")
        try:
            return json.loads(raw) if raw else {}
        except ValueError:
            return {}

    async def save_profiles(p: dict) -> None:
        await ctx.db.set_setting("id_profiles", json.dumps(p))

    async def profiles_kb(p: dict):
        kb = InlineKeyboardBuilder()
        for pid, v in p.items():
            kb.button(text=f"▶️ {v['name'][:28]} (next {v['next']})", callback_data=f"ids:run:{pid}")
            kb.button(text="🗑", callback_data=f"ids:del:{pid}")
        if len(p) > 1:
            kb.button(text="⏩ All CDNs: next 50 each", callback_data="ids:all")
        kb.button(text="➕ New CDN", callback_data="ids:new")
        kb.adjust(*([2] * len(p) + [1] * (2 if len(p) > 1 else 1)))
        return kb.as_markup()

    async def run_id_batch(target: Message, pid: str) -> None:
        p = await load_profiles()
        prof = p.get(pid)
        if not prof:
            return await target.answer("That CDN profile no longer exists.")
        if await ctx.pipeline.channel_id() is None:
            return await target.answer("⚠️ Set the archive channel first: ⚙️ Settings → Archive channel.")
        start = int(prof["next"])
        status = await target.answer(f"🔢 <b>{html.escape(prof['name'])}</b>: checking IDs {start} – {start + 49}…")
        hits, nxt = await ctx.quick.id_batch(prof["tpl"], start, 50)
        p = await load_profiles()
        if pid in p:
            p[pid]["next"] = nxt
            await save_profiles(p)
        found = 0
        if hits:
            batch = int(time.time() * 1000)
            res = await ctx.quick.submit(hits, batch)
            found = res["new"] + res["requeued"]
            if found:
                ctx.quick.track(await target.answer(f"📥 <b>{html.escape(prof['name'])}</b>\nStarting…"), batch)
        kb = InlineKeyboardBuilder()
        kb.button(text=f"▶️ Next 50 ({nxt} – {nxt + 49})", callback_data=f"ids:run:{pid}")
        kb.button(text="📋 All CDNs", callback_data="ids:menu")
        kb.adjust(1)
        await status.edit_text(f"🔢 <b>{html.escape(prof['name'])}</b> · IDs {start} – {nxt - 1}\n"
                               f"🎬 Videos found: <b>{len(hits)}</b> · queued for the channel: <b>{found}</b>\n"
                               f"🚫 No file: {50 - len(hits)}", reply_markup=kb.as_markup())

    async def show_profiles(target: Message) -> None:
        p = await load_profiles()
        await target.answer("🔢 <b>ID Scan</b>\nEach CDN has its own URL pattern and its own position. "
                            "Pick one to check its next 50 IDs, or add a new CDN."
                            + ("" if p else "\n\nNo CDN saved yet."), reply_markup=await profiles_kb(p))

    @r.message(F.text == B["ids"])
    async def ids_help(m: Message, state: FSMContext):
        await state.clear()
        await show_profiles(m)

    @r.callback_query(F.data == "ids:menu")
    async def ids_menu(cb: CallbackQuery):
        await cb.answer()
        await show_profiles(cb.message)

    @r.callback_query(F.data == "ids:new")
    async def ids_new(cb: CallbackQuery, state: FSMContext):
        await state.set_state(S.id_scan)
        await cb.answer()
        await cb.message.answer("Send this CDN's URL with <code>{i}</code> where the number changes, the first ID, "
                                "and (optional) a name:\n<code>https://cdn.example.com/5000/{i}/{i}.mp4 5530 Server-A</code>\n"
                                "Every CDN can have a completely different pattern. Only use CDNs you own or have "
                                "permission for.")

    @r.message(StateFilter(S.id_scan), F.text)
    async def ids_start(m: Message, state: FSMContext):
        parts = (m.text or "").replace("$i", "{i}").split()
        if not parts or "{i}" not in parts[0] or not parts[0].startswith(("http://", "https://")):
            return await m.answer("Send a URL containing <code>{i}</code> (or <code>$i</code>), e.g. "
                                  "<code>https://cdn.example.com/5000/{i}/{i}.mp4 5530 Server-A</code>")
        try:
            validate_url(parts[0].replace("{i}", "1"))
        except UnsafeURL:
            return await m.answer("❌ That URL is not allowed.")
        start = int(parts[1]) if len(parts) > 1 and parts[1].isdigit() else 1
        name = " ".join(parts[2:])[:30] or (urlsplit(parts[0]).hostname or "cdn")
        p = await load_profiles()
        pid = str(max([int(k) for k in p] + [0]) + 1)
        p[pid] = {"name": name, "tpl": parts[0], "next": start}
        await save_profiles(p)
        await state.clear()
        await run_id_batch(m, pid)

    @r.callback_query(F.data.startswith("ids:run:"))
    async def ids_run(cb: CallbackQuery):
        await cb.message.edit_reply_markup(reply_markup=None)
        await cb.answer()
        await run_id_batch(cb.message, cb.data.split(":")[2])

    @r.callback_query(F.data == "ids:all")
    async def ids_all(cb: CallbackQuery):
        await cb.answer("Running all CDNs…")
        for pid in list(await load_profiles()):
            await run_id_batch(cb.message, pid)

    @r.callback_query(F.data.startswith("ids:del:"))
    async def ids_del(cb: CallbackQuery):
        p = await load_profiles()
        p.pop(cb.data.split(":")[2], None)
        await save_profiles(p)
        await cb.answer("Deleted")
        await cb.message.edit_reply_markup(reply_markup=await profiles_kb(p))

    @r.message(StateFilter(None), F.document)
    async def qs_file(m: Message):
        doc = m.document
        if not (doc.file_name or "").lower().endswith((".txt", ".csv", ".list")) or (doc.file_size or 0) > 2_000_000:
            return await m.answer("Send links as text, or a small <code>.txt</code> file with one link per line.")
        buf = io.BytesIO()
        await ctx.bot.download(doc, destination=buf)
        urls = extract_urls(buf.getvalue().decode("utf-8", errors="replace"))
        if not urls:
            return await m.answer("No links found in that file.")
        await quick_save(m, urls)

    @r.message(StateFilter(None), F.text | F.caption)
    async def qs_links(m: Message):
        text = m.text or m.caption or ""
        ents = (m.entities or []) + (m.caption_entities or [])
        urls = extract_urls(text) + [e.url for e in ents if e.type == "text_link" and e.url]
        urls = list(dict.fromkeys(urls))
        if not urls:
            return await m.answer("Paste one or more links and I'll save every video to the channel. "
                                  "Use the menu below for everything else.")
        await quick_save(m, urls)

    return r
