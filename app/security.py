"""Pure URL helpers: SSRF validation, normalisation, dedupe keys."""
from __future__ import annotations

import ipaddress
import re
from urllib.parse import parse_qsl, urlencode, urljoin, urlsplit, urlunsplit


class UnsafeURL(ValueError):
    pass


_BLOCKED_HOSTS = {"localhost", "metadata.google.internal", "metadata"}
_BLOCKED_SUFFIXES = (".localhost", ".local", ".internal", ".lan", ".home.arpa", ".intranet")
_NUMERIC_HOST = re.compile(r"(0x[0-9a-f]+|\d+)(\.(0x[0-9a-f]+|\d+))*$", re.I)
_TRACKING = re.compile(r"^(utm_[a-z_]+|fbclid|gclid|yclid|msclkid|mc_cid|mc_eid|_ga)$", re.I)
_VOLATILE = {
    "token", "expires", "expire", "exp", "e", "st", "sig", "signature", "hdnts", "hdnea",
    "policy", "key-pair-id", "md5", "validfrom", "validto", "verify", "auth", "sign",
}
SKIP_EXT = {
    "jpg", "jpeg", "png", "gif", "webp", "svg", "ico", "bmp", "avif", "css", "js", "map",
    "woff", "woff2", "ttf", "otf", "eot", "pdf", "zip", "rar", "7z", "gz", "tar", "exe",
    "apk", "dmg", "iso", "mp3", "wav", "ogg", "flac", "aac", "doc", "docx", "xls", "xlsx",
    "ppt", "pptx", "torrent", "mp4", "m3u8", "mpd", "webm", "mov", "mkv", "m4v", "ts", "m4s",
}


def is_public_ip(ip: str) -> bool:
    try:
        addr = ipaddress.ip_address(ip.split("%")[0])
    except ValueError:
        return False
    mapped = getattr(addr, "ipv4_mapped", None)
    if mapped is not None:
        addr = mapped
    return addr.is_global and not addr.is_multicast


def validate_url(url: str) -> str:
    """Raise UnsafeURL unless `url` is a well-formed public http(s) URL. Returns it unchanged
    (minus fragment) so signed URLs are never altered. DNS-level checks happen at connect time."""
    if not isinstance(url, str):
        raise UnsafeURL("not a string")
    url = url.strip()
    if not url or len(url) > 2048:
        raise UnsafeURL("empty or too long")
    try:
        p = urlsplit(url)
        _ = p.port
    except ValueError:
        raise UnsafeURL("malformed URL")
    if p.scheme.lower() not in ("http", "https"):
        raise UnsafeURL("scheme not allowed")
    host = (p.hostname or "").lower().rstrip(".")
    if not host:
        raise UnsafeURL("no host")
    if p.username or p.password:
        raise UnsafeURL("credentials in URL")
    if host in _BLOCKED_HOSTS or host.endswith(_BLOCKED_SUFFIXES):
        raise UnsafeURL("blocked host")
    try:
        ipaddress.ip_address(host)
        literal = True
    except ValueError:
        literal = False
    if literal:
        if not is_public_ip(host):
            raise UnsafeURL("non-public IP")
    elif _NUMERIC_HOST.match(host):
        raise UnsafeURL("numeric host")
    elif "." not in host:
        raise UnsafeURL("single-label host")
    return url.split("#", 1)[0]


def normalize_url(url: str, base: str | None = None) -> str:
    """Canonical form used for crawl de-duplication (NOT for fetching media)."""
    if base:
        url = urljoin(base, url)
    p = urlsplit(url.strip())
    scheme = p.scheme.lower()
    host = (p.hostname or "").lower().rstrip(".")
    try:
        host = host.encode("idna").decode()
    except UnicodeError:
        pass
    if ":" in host:
        host = f"[{host}]"
    port = p.port
    if port and not ((scheme == "http" and port == 80) or (scheme == "https" and port == 443)):
        host = f"{host}:{port}"
    query = sorted(
        (k, v) for k, v in parse_qsl(p.query, keep_blank_values=True) if not _TRACKING.match(k)
    )
    return urlunsplit((scheme, host, p.path or "/", urlencode(query), ""))


def source_key(url: str) -> str:
    """Identity of a video source that ignores signing/expiry parameters."""
    p = urlsplit(url)
    host = (p.hostname or "").lower()
    q = sorted(
        (k.lower(), v)
        for k, v in parse_qsl(p.query, keep_blank_values=True)
        if k.lower() not in _VOLATILE and not k.lower().startswith(("x-amz-", "x-goog-"))
    )
    return f"{host}{p.path}?{urlencode(q)}" if q else f"{host}{p.path}"


def host_of(url: str) -> str:
    return (urlsplit(url).hostname or "").lower()


def _strip_www(h: str) -> str:
    return h[4:] if h.startswith("www.") else h


def same_site(url: str, base_host: str) -> bool:
    h, b = _strip_www(host_of(url)), _strip_www(base_host.lower())
    return bool(h) and (h == b or h.endswith("." + b))


def has_skip_ext(url: str) -> bool:
    m = re.search(r"\.([a-z0-9]{2,5})$", urlsplit(url).path.lower())
    return bool(m and m.group(1) in SKIP_EXT)
