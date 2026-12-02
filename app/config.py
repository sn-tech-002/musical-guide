"""Environment configuration and log redaction (secrets never reach the logs)."""
from __future__ import annotations

import logging
import os
import re
from dataclasses import dataclass
from urllib.parse import urlsplit

_secrets: set[str] = set()


def load_dotenv_file() -> None:
    """Load a .env file into os.environ (hosts like Botkeep write config to .env only).

    Real environment variables always win. Looks in the working directory, the
    project root and its parent, and /app. No third-party dependency needed.
    """
    here = os.path.dirname(os.path.abspath(__file__))
    root = os.path.dirname(here)
    candidates = [
        os.path.join(os.getcwd(), ".env"),
        os.path.join(root, ".env"),
        os.path.join(os.path.dirname(root), ".env"),
        "/app/.env",
    ]
    seen = set()
    for path in candidates:
        path = os.path.abspath(path)
        if path in seen or not os.path.isfile(path):
            continue
        seen.add(path)
        try:
            with open(path, encoding="utf-8-sig") as fh:
                for raw in fh:
                    line = raw.strip()
                    if not line or line.startswith("#") or "=" not in line:
                        continue
                    if line.startswith("export "):
                        line = line[7:].lstrip()
                    key, _, val = line.partition("=")
                    key, val = key.strip(), val.strip()
                    if not key:
                        continue
                    if len(val) >= 2 and val[0] == val[-1] and val[0] in "\"'":
                        val = val[1:-1]
                    else:
                        m = re.search(r"\s+#", val)  # inline comment
                        if m:
                            val = val[: m.start()].rstrip()
                    if os.environ.get(key, "") == "":
                        os.environ[key] = val
        except OSError:
            continue


def add_secret(value) -> None:
    if value is not None and len(str(value)) >= 4:
        _secrets.add(str(value))


_PATTERNS = [
    (re.compile(r"(postgres(?:ql)?://)[^@\s/]+@"), r"\1***@"),
    (re.compile(r"\b\d{6,}:[A-Za-z0-9_-]{30,}\b"), "***"),
    (re.compile(r"-100\d{8,}"), "-100***"),
]


def redact(text: str) -> str:
    for s in _secrets:
        text = text.replace(s, "***")
    for pat, rep in _PATTERNS:
        text = pat.sub(rep, text)
    return text


class RedactingFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        return redact(super().format(record))


def setup_logging() -> None:
    load_dotenv_file()
    handler = logging.StreamHandler()
    handler.setFormatter(RedactingFormatter("%(asctime)s %(levelname)s %(name)s: %(message)s"))
    root = logging.getLogger()
    root.handlers = [handler]
    root.setLevel(os.getenv("LOG_LEVEL", "INFO").upper())


def _num(name: str, default, cast=int, lo=None, hi=None):
    try:
        v = cast(os.getenv(name, default))
    except (TypeError, ValueError):
        v = cast(default)
    if lo is not None:
        v = max(lo, v)
    if hi is not None:
        v = min(hi, v)
    return v


@dataclass(frozen=True)
class Config:
    bot_token: str
    database_url: str
    admin_ids: frozenset
    archive_channel_id: int | None
    local_bot_api: str | None
    api_id: int | None
    api_hash: str | None
    user_agent: str
    request_timeout: int
    crawl_concurrency: int
    crawl_delay: float
    default_max_depth: int
    max_pages_per_site: int
    max_retries: int
    max_html_kb: int
    max_file_mb: int
    archive_concurrency: int
    backup_keep: int
    tmp_dir: str

    @property
    def max_file_bytes(self) -> int:
        return self.max_file_mb * 1024 * 1024


def load_config() -> Config:
    load_dotenv_file()
    token = os.getenv("BOT_TOKEN", "").strip()
    dsn = os.getenv("DATABASE_URL", "").strip()
    admins = frozenset(
        int(x) for x in re.split(r"[,\s]+", os.getenv("ADMIN_ID", "")) if x.lstrip("-").isdigit()
    )
    if not token or not dsn or not admins:
        missing = [n for n, ok in (("BOT_TOKEN", token), ("DATABASE_URL", dsn), ("ADMIN_ID", admins)) if not ok]
        raise SystemExit(
            "BOT_TOKEN, DATABASE_URL and ADMIN_ID environment variables are required. "
            f"Missing/invalid: {', '.join(missing)}. (ADMIN_ID must be numeric; separate several with commas.)"
        )
    ch = os.getenv("ARCHIVE_CHANNEL_ID", "").strip()
    channel = int(ch) if ch.lstrip("-").isdigit() else None
    for s in (token, dsn, ch, urlsplit(dsn).password):
        add_secret(s)
    return Config(
        bot_token=token,
        database_url=dsn,
        admin_ids=admins,
        archive_channel_id=channel,
        local_bot_api=os.getenv("LOCAL_BOT_API_URL", "").strip() or None,
        api_id=int(os.getenv("API_ID", "").strip()) if os.getenv("API_ID", "").strip().isdigit() else None,
        api_hash=os.getenv("API_HASH", "").strip() or None,
        user_agent=os.getenv("USER_AGENT", "VideoCDNCollector/1.0 (+admin-operated crawler)"),
        request_timeout=_num("REQUEST_TIMEOUT", 20, lo=5, hi=120),
        crawl_concurrency=_num("CRAWL_CONCURRENCY", 5, lo=1, hi=20),
        crawl_delay=_num("CRAWL_DELAY", 0.5, float, lo=0.0, hi=30.0),
        default_max_depth=_num("DEFAULT_MAX_DEPTH", 3, lo=0, hi=10),
        max_pages_per_site=_num("MAX_PAGES_PER_SITE", 5000, lo=10),
        max_retries=_num("MAX_RETRIES", 3, lo=1, hi=10),
        max_html_kb=_num("MAX_HTML_KB", 2048, lo=64),
        max_file_mb=_num("MAX_FILE_MB", 2000, lo=1, hi=2000),
        archive_concurrency=_num("ARCHIVE_CONCURRENCY", 2, lo=1, hi=6),
        backup_keep=_num("BACKUP_KEEP", 14, lo=1),
        tmp_dir=os.getenv("TMP_DIR", "/tmp/cdn_collector"),
    )
