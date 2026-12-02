"""Uploads above the 50 MB cloud Bot API limit, using the bot's own MTProto connection (Telethon).

Needs API_ID and API_HASH (https://my.telegram.org -> API development tools). The same BOT_TOKEN logs in,
no user account is involved. Bots can upload up to 2000 MB this way. If the credentials are missing or the login
fails the bot keeps working normally, files over 49 MB are just skipped with a clear reason.
"""
from __future__ import annotations

import asyncio
import logging
from types import SimpleNamespace

log = logging.getLogger(__name__)
CLOUD_LIMIT_MB = 49


class BigUploader:
    def __init__(self, cfg) -> None:
        self.cfg = cfg
        self.client = None
        self._peer = {}

    @property
    def ready(self) -> bool:
        return self.client is not None

    async def start(self) -> None:
        if not (self.cfg.api_id and self.cfg.api_hash):
            return
        try:
            from telethon import TelegramClient
            from telethon.sessions import StringSession
            client = TelegramClient(StringSession(), self.cfg.api_id, self.cfg.api_hash)
            await client.start(bot_token=self.cfg.bot_token)
            self.client = client
            log.info("Large-file upload enabled (up to %s MB per file)", self.cfg.max_file_mb)
        except Exception as e:
            log.warning("Large-file upload disabled: %s", type(e).__name__)
            self.client = None

    async def stop(self) -> None:
        if self.client:
            try:
                await self.client.disconnect()
            except Exception:
                pass

    async def send_video(self, channel_id: int, path: str, caption, meta: dict, buttons=None):
        from telethon import Button, errors, types
        c = self.client
        if channel_id not in self._peer:
            self._peer[channel_id] = await c.get_input_entity(channel_id)
        attrs = [types.DocumentAttributeVideo(duration=meta.get("duration") or 0, w=meta.get("width") or 0,
                                              h=meta.get("height") or 0, supports_streaming=True)]
        for _ in range(3):
            try:
                msg = await asyncio.wait_for(
                    c.send_file(self._peer[channel_id], path, caption=caption or "", attributes=attrs,
                                buttons=[[Button.url(b["text"], b["url"])] for b in buttons] if buttons else None,
                                parse_mode="html",
                                supports_streaming=True, mime_type="video/mp4" if path.endswith(".mp4") else None),
                    7200)
                return SimpleNamespace(message_id=msg.id)
            except errors.FloodWaitError as e:
                await asyncio.sleep(min(e.seconds, 600) + 1)
        raise RuntimeError("flood wait")
