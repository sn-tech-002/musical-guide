"""Entry point. Safe to restart/redeploy at any time: state lives in PostgreSQL."""
import asyncio
import json
import logging

from aiogram import Bot, Dispatcher
from aiogram.client.default import DefaultBotProperties
from aiogram.client.session.aiohttp import AiohttpSession
from aiogram.client.telegram import TelegramAPIServer
from aiogram.enums import ParseMode
from aiogram.fsm.storage.memory import MemoryStorage

from app.backup import BackupService
from app.bigupload import BigUploader
from app.bot import AdminGuard, Ctx, build_router
from app.config import add_secret, load_config, setup_logging
from app.crawler import Crawler
from app.db import Database
from app.net import Net
from app.pipeline import Pipeline
from app.quicksave import QuickSave
from app.rules import CdnRules

log = logging.getLogger("main")


async def main() -> None:
    setup_logging()
    cfg = load_config()
    db = await Database.connect(cfg.database_url)
    await db.migrate()
    await db.recover()
    if await db.setting("requeue_skipped_v1") != "1":  # one-time: old 'skipped' videos now get saved as links
        await db.execute("UPDATE video_sources SET status='pending', attempts=0, next_try=NULL "
                         "WHERE status IN ('skipped','expired') "
                         "AND COALESCE(last_error,'') NOT ILIKE 'filtered by CDN rule%'")
        await db.set_setting("requeue_skipped_v1", "1")
    saved = await db.setting("archive_channel_id")
    if saved:
        add_secret(saved)
    try:
        for c in json.loads(await db.setting("archive_channels") or "[]"):
            add_secret(c.get("id"))
    except (ValueError, AttributeError):
        pass

    session = AiohttpSession(api=TelegramAPIServer.from_base(cfg.local_bot_api, is_local=True)) \
        if cfg.local_bot_api else None
    bot = Bot(cfg.bot_token, session=session, default=DefaultBotProperties(parse_mode=ParseMode.HTML))

    async def notify(text: str) -> None:
        for admin in cfg.admin_ids:
            try:
                await bot.send_message(admin, text)
            except Exception:
                log.warning("Could not notify admin")

    net = Net(cfg)
    await net.start()
    rules = CdnRules(db)
    await rules.load()
    crawler = Crawler(db, net, cfg, notify)
    crawler.rules = rules
    pipeline = Pipeline(db, net, bot, cfg, notify)
    pipeline.uploader = BigUploader(cfg)
    await pipeline.uploader.start()
    backups = BackupService(db, bot, cfg)
    quick = QuickSave(db, net, cfg, rules)

    dp = Dispatcher(storage=MemoryStorage())
    guard = AdminGuard(cfg.admin_ids)
    dp.message.outer_middleware(guard)
    dp.callback_query.outer_middleware(guard)
    dp.include_router(build_router(Ctx(bot, cfg, db, net, crawler, pipeline, backups, quick, rules)))

    pipeline.start()
    await backups.start()
    await crawler.resume_interrupted()
    log.info("Bot started")
    try:
        await bot.delete_webhook(drop_pending_updates=False)
        await dp.start_polling(bot, allowed_updates=["message", "callback_query"])
    finally:
        await crawler.shutdown()
        await pipeline.stop()
        await pipeline.uploader.stop()
        await backups.stop()
        await net.close()
        await bot.session.close()
        await db.close()


if __name__ == "__main__":
    asyncio.run(main())
