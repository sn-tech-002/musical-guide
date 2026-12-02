"""HTTP layer: SSRF-safe resolver, manual redirect validation, per-host politeness, robots.txt."""
from __future__ import annotations

import asyncio
import logging
import socket
import time
from collections import defaultdict
from dataclasses import dataclass
from urllib.parse import urljoin, urlsplit
from urllib.robotparser import RobotFileParser

import aiohttp
from aiohttp.abc import AbstractResolver
from aiohttp.resolver import ThreadedResolver

from .config import Config
from .security import UnsafeURL, is_public_ip, validate_url

log = logging.getLogger(__name__)
UA_TOKEN = "VideoCDNCollector"


class FetchError(Exception):
    pass


class Transient(Exception):
    """Retryable failure."""


class SafeResolver(AbstractResolver):
    """Rejects any hostname that resolves to a non-public address (also stops DNS rebinding,
    because the check happens on the exact addresses the socket will use)."""

    def __init__(self) -> None:
        self._inner = ThreadedResolver()

    async def resolve(self, host, port=0, family=socket.AF_INET):
        infos = await self._inner.resolve(host, port, family)
        ok = [i for i in infos if is_public_ip(i["host"])]
        if not ok:
            raise OSError("blocked non-public address")
        return ok

    async def close(self) -> None:
        await self._inner.close()


class HostLimiter:
    def __init__(self, default_delay: float) -> None:
        self.default = default_delay
        self._next: dict[str, float] = {}
        self._locks: dict[str, asyncio.Lock] = defaultdict(asyncio.Lock)
        self.host_delay: dict[str, float] = {}

    async def wait(self, host: str, delay: float | None) -> None:
        d = self.default if delay is None else delay
        d = max(d, self.host_delay.get(host, 0.0)) if delay is None else d
        if d <= 0:
            return
        async with self._locks[host]:
            now = time.monotonic()
            t = self._next.get(host, 0.0)
            if t > now:
                await asyncio.sleep(t - now)
            self._next[host] = time.monotonic() + d


@dataclass
class Fetched:
    url: str
    status: int
    headers: dict
    body: bytes
    chain: list

    @property
    def content_type(self) -> str:
        return self.headers.get("content-type", "").split(";")[0].strip().lower()

    def text(self) -> str:
        charset = "utf-8"
        ct = self.headers.get("content-type", "")
        if "charset=" in ct.lower():
            charset = ct.lower().split("charset=")[1].split(";")[0].strip(" \"'") or "utf-8"
        try:
            return self.body.decode(charset, errors="replace")
        except LookupError:
            return self.body.decode("utf-8", errors="replace")


def is_texty(ct: str) -> bool:
    return (
        not ct or ct.startswith("text/") or "json" in ct or "javascript" in ct or "xml" in ct
        or "ecmascript" in ct
    )


class Net:
    def __init__(self, cfg: Config) -> None:
        self.cfg = cfg
        self.limiter = HostLimiter(cfg.crawl_delay)
        self.session: aiohttp.ClientSession | None = None
        self.robots = Robots(self)

    async def start(self) -> None:
        connector = aiohttp.TCPConnector(
            resolver=SafeResolver(), use_dns_cache=False, limit=100, limit_per_host=8
        )
        self.session = aiohttp.ClientSession(
            connector=connector,
            timeout=aiohttp.ClientTimeout(total=None, connect=10, sock_connect=10,
                                          sock_read=self.cfg.request_timeout),
            headers={"User-Agent": self.cfg.user_agent, "Accept-Language": "en;q=0.9"},
            trust_env=False,  # never route through env proxies (would bypass the resolver)
        )

    async def close(self) -> None:
        if self.session:
            await self.session.close()

    async def open_stream(self, url: str, *, method: str = "GET", headers: dict | None = None,
                          delay: float | None = None, max_redirects: int = 5):
        """Open a response, validating every redirect hop. Caller must close the response."""
        chain: list[str] = []
        for _ in range(max_redirects + 1):
            url = validate_url(url)
            await self.limiter.wait(urlsplit(url).hostname or "", delay)
            resp = await self.session.request(method, url, headers=headers, allow_redirects=False)
            chain.append(url)
            loc = resp.headers.get("Location")
            if resp.status in (301, 302, 303, 307, 308) and loc:
                resp.release()
                url = urljoin(url, loc)
                continue
            return resp, chain
        raise FetchError("too many redirects")

    async def get(self, url: str, *, method: str = "GET", max_bytes: int = 2_000_000,
                  headers: dict | None = None, delay: float | None = None,
                  binary: bool = False) -> Fetched:
        """Fetch up to max_bytes. Non-text bodies are not read unless binary=True."""
        async def _do() -> Fetched:
            resp, chain = await self.open_stream(url, method=method, headers=headers, delay=delay)
            async with resp:
                hdrs = {k.lower(): v for k, v in resp.headers.items()}
                ct = hdrs.get("content-type", "").split(";")[0].strip().lower()
                body = b""
                if method != "HEAD" and (binary or is_texty(ct)):
                    buf = bytearray()
                    async for chunk in resp.content.iter_chunked(65536):
                        buf += chunk
                        if len(buf) >= max_bytes:
                            break
                    body = bytes(buf[:max_bytes])
                return Fetched(chain[-1], resp.status, hdrs, body, chain)

        return await asyncio.wait_for(_do(), self.cfg.request_timeout * 2)


class Robots:
    """robots.txt cache. 4xx -> allow all, 5xx -> disallow for this hour, unreachable -> allow."""

    def __init__(self, net: Net) -> None:
        self.net = net
        self._cache: dict[tuple, tuple] = {}

    async def _entry(self, url: str):
        p = urlsplit(url)
        key = (p.scheme, p.netloc.lower())
        hit = self._cache.get(key)
        if hit and hit[0] > time.monotonic():
            return hit[1]
        rp, mode = None, "allow"
        try:
            r = await self.net.get(f"{p.scheme}://{p.netloc}/robots.txt", max_bytes=500_000)
            if r.status == 200:
                rp = RobotFileParser()
                rp.parse(r.text().splitlines())
            elif r.status >= 500:
                mode = "deny"
        except (UnsafeURL, FetchError, aiohttp.ClientError, asyncio.TimeoutError, OSError):
            pass
        entry = (rp, mode)
        self._cache[key] = (time.monotonic() + 3600, entry)
        if rp is not None:
            try:
                delay = rp.crawl_delay(UA_TOKEN)
                if delay:
                    self.net.limiter.host_delay[(p.hostname or "").lower()] = min(float(delay), 10.0)
            except Exception:
                pass
        return entry

    async def allowed(self, url: str) -> bool:
        rp, mode = await self._entry(url)
        if mode == "deny":
            return False
        return True if rp is None else rp.can_fetch(UA_TOKEN, url)

    async def sitemaps(self, url: str) -> list[str]:
        rp, _ = await self._entry(url)
        try:
            return list(rp.site_maps() or []) if rp else []
        except Exception:
            return []
