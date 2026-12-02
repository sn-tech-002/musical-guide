"""Caption + buttons that go under every archived video (editable from the admin panel)."""
from __future__ import annotations

import json
import os
import re

MAX_BUTTONS = 8
STYLES = {"primary": "🔵 Blue", "success": "🟢 Green", "danger": "🔴 Red"}
STYLE_ICON = {"primary": "🔵", "success": "🟢", "danger": "🔴"}
CAPTION_KEY = "video_caption"
BUTTONS_KEY = "video_buttons"

DEFAULT_BUTTONS = [{
    "text": os.environ.get("JOIN_BUTTON_TEXT", "Join Official Channel"),
    "url": os.environ.get("JOIN_BUTTON_URL", "https://t.me/TheRoyalZone"),
}]


def norm_url(raw: str) -> str | None:
    raw = (raw or "").strip()
    if re.fullmatch(r"@[A-Za-z0-9_]{4,32}", raw):
        return "https://t.me/" + raw[1:]
    if re.fullmatch(r"(?:t\.me|telegram\.me)/\S+", raw):
        raw = "https://" + raw
    if re.fullmatch(r"https?://\S+", raw) and len(raw) <= 500:
        return raw
    return None


def parse_button(text: str) -> dict | None:
    """'Button text | https://link' (or | @channel) -> {'text','url'}."""
    if "|" not in (text or ""):
        return None
    label, _, url = text.rpartition("|")
    label, url = label.strip(), norm_url(url)
    if not label or len(label) > 60 or not url:
        return None
    return {"text": label, "url": url}


async def get_caption(db) -> str | None:
    v = await db.setting(CAPTION_KEY)
    return v if v else None


async def get_buttons(db) -> list[dict]:
    raw = await db.setting(BUTTONS_KEY)
    if raw is None:
        return list(DEFAULT_BUTTONS)
    try:
        data = json.loads(raw)
        return [b for b in data if isinstance(b, dict) and b.get("text") and b.get("url")][:MAX_BUTTONS]
    except Exception:
        return list(DEFAULT_BUTTONS)


async def save_buttons(db, buttons: list[dict]) -> None:
    await db.set_setting(BUTTONS_KEY, json.dumps(buttons[:MAX_BUTTONS], ensure_ascii=False))


def build_markup(buttons: list[dict]):
    """Inline keyboard, one button per row. Colour uses Telegram's button `style` field."""
    from aiogram.types import InlineKeyboardButton, InlineKeyboardMarkup
    rows = []
    for b in buttons:
        kw = {"style": b["style"]} if b.get("style") in STYLES else {}
        rows.append([InlineKeyboardButton(text=b["text"], url=b["url"], **kw)])
    return InlineKeyboardMarkup(inline_keyboard=rows) if rows else None
