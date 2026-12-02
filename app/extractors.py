"""Multi-layer public video/CDN source extraction. Add new layers with @extractor."""
from __future__ import annotations

import base64
import json
import re
from dataclasses import dataclass, field
from typing import Callable
from urllib.parse import urljoin, urlsplit

from bs4 import BeautifulSoup

from .security import UnsafeURL, has_skip_ext, normalize_url, validate_url

VIDEO_EXT = {"mp4": "direct", "webm": "direct", "mov": "direct", "m4v": "direct",
             "mkv": "direct", "m3u8": "hls", "mpd": "dash"}
_EXT = "|".join(VIDEO_EXT)
_TAIL = r"(?![A-Za-z0-9]|\.[A-Za-z0-9])"
ABS_RE = re.compile(rf"(?:https?:)?//[^\s\"'<>\\)\]}}]+?\.(?:{_EXT}){_TAIL}(?:\?[^\s\"'<>\\)\]}}]*)?", re.I)
REL_RE = re.compile(rf"[\"'`]((?:\.{{0,2}}/)?[^\"'`\s<>\\]+?\.(?:{_EXT}){_TAIL}(?:\?[^\"'`\s<>\\]*)?)[\"'`]", re.I)
B64_RE = re.compile(r"atob\(\s*[\"']([A-Za-z0-9+/=]{16,})[\"']\s*\)")
CDN_HINTS = ("cloudfront.net", "akamaized.net", "akamaihd.net", "fastly.net", "b-cdn.net",
             "bunnycdn", "cdn77", "vimeocdn.com", "jwpcdn.com", "stream.mux.com", "edgecastcdn",
             "azureedge.net", "cloudflarestream.com", "llnwd.net", "stackpathcdn")
CDN_RE = re.compile(
    r"https?://[a-z0-9.-]*(?:%s)/[^\s\"'<>\\]*(?:/hls/|/dash/|/manifest|/playlist|/master|/videos?/)"
    r"[^\s\"'<>\\]*" % "|".join(re.escape(h) for h in CDN_HINTS), re.I)
PROBE_RE = re.compile(r"/(?:download|dl|get_?file|get_?video|stream|play|source)(?:/|\?|$|\.)", re.I)
API_RE = re.compile(r"[\"'](/[^\"'\s<>]{2,200}?(?:/api/|\.json)[^\"'\s<>]*)[\"']")
OG_KEYS = {"og:video", "og:video:url", "og:video:secure_url", "twitter:player:stream"}
ATTRS = {"href", "src", "data", "content", "data-src", "data-video", "data-file", "data-url",
         "data-hls", "data-mp4", "data-stream", "data-source"}
SKIP_SCRIPTS = re.compile(r"jquery|bootstrap|gtag|analytics|polyfill|swiper|slick|fontawesome|recaptcha", re.I)


@dataclass(frozen=True)
class Found:
    url: str
    vtype: str
    fmt: str
    via: str


@dataclass
class Analysis:
    found: list = field(default_factory=list)
    links: set = field(default_factory=set)
    scripts: list = field(default_factory=list)
    probes: list = field(default_factory=list)
    frames: list = field(default_factory=list)


def classify(url: str, ctype: str = ""):
    m = re.search(r"\.([a-z0-9]{2,5})$", urlsplit(url).path.lower())
    if m and m.group(1) in VIDEO_EXT:
        return VIDEO_EXT[m.group(1)], m.group(1)
    ctype = (ctype or "").lower()
    if "mpegurl" in ctype:
        return "hls", "m3u8"
    if "dash+xml" in ctype:
        return "dash", "mpd"
    if ctype.startswith("video/"):
        return "direct", ctype.split("/", 1)[1].split(";")[0]
    return None


def clean(text: str) -> str:
    return (text.replace("\\/", "/").replace("\\u002F", "/").replace("\\u002f", "/")
            .replace("\\u0026", "&").replace("\\x2F", "/").replace("&amp;", "&"))


class Ctx:
    def __init__(self, page_url: str, text: str, ctype: str) -> None:
        self.page_url, self.ctype = page_url, ctype
        self.text = clean(text)
        self.raw = text
        head = text.lstrip()[:300].lower()
        self.is_html = "html" in ctype or head.startswith(("<!doctype", "<html", "<head", "<body"))
        self.soup = None
        if self.is_html:
            try:
                self.soup = BeautifulSoup(text, "lxml")
            except Exception:
                self.soup = BeautifulSoup(text, "html.parser")
        self.found: dict[str, Found] = {}

    def emit(self, raw, via: str, force: str | None = None) -> None:
        if not raw or not isinstance(raw, str):
            return
        raw = clean(raw.strip())
        cands = {m.group(0) for m in ABS_RE.finditer(raw)}
        if len(raw) <= 2048 and not re.search(r"\s", raw):
            cands.add(raw)
        for cand in cands:
            if cand.startswith(("data:", "blob:", "javascript:", "mailto:", "#")):
                continue
            try:
                url = validate_url(urljoin(self.page_url, cand))
            except (UnsafeURL, ValueError):
                continue
            c = classify(url)
            if c:
                self.found.setdefault(url, Found(url, c[0], c[1], via))
            elif force and cand == raw:
                self.found.setdefault(url, Found(url, "direct", force, via))


Extractor = Callable[[Ctx], None]
EXTRACTORS: list[tuple[str, Extractor]] = []


def extractor(name: str):
    def deco(fn: Extractor) -> Extractor:
        EXTRACTORS.append((name, fn))
        return fn
    return deco


def _type_hint(t) -> str | None:
    t = (t or "").lower()
    if "mpegurl" in t:
        return "m3u8"
    if "dash" in t:
        return "mpd"
    return t.split("/", 1)[1] if t.startswith("video/") else "unknown"


@extractor("html")
def _html_layer(ctx: Ctx) -> None:
    if ctx.soup is None:
        return
    for tag in ctx.soup.find_all(["video", "source"]):
        for attr in ("src", "data-src"):
            if tag.get(attr):
                ctx.emit(tag.get(attr), "html-tag", force=_type_hint(tag.get("type")))
    for tag in ctx.soup.find_all("meta"):
        key = (tag.get("property") or tag.get("name") or "").lower()
        if key in OG_KEYS:
            ctx.emit(tag.get("content"), "meta")
    for tag in ctx.soup.find_all(True):
        for attr, val in tag.attrs.items():
            if isinstance(val, str) and (attr in ATTRS or attr.startswith("data-")) and len(val) < 2048:
                ctx.emit(val, "html-attr")


def _walk(obj, ctx: Ctx, depth: int = 0) -> None:
    if depth > 12:
        return
    if isinstance(obj, dict):
        for v in obj.values():
            _walk(v, ctx, depth + 1)
    elif isinstance(obj, list):
        for v in obj[:5000]:
            _walk(v, ctx, depth + 1)
    elif isinstance(obj, str):
        ctx.emit(obj, "json")


@extractor("json")
def _json_layer(ctx: Ctx) -> None:
    body = ctx.raw.lstrip()
    if "json" in ctx.ctype or (not ctx.is_html and body[:1] in "{["):
        try:
            _walk(json.loads(ctx.raw), ctx)
        except ValueError:
            pass
    if ctx.soup is not None:
        for s in ctx.soup.find_all("script"):
            kind = (s.get("type") or "").lower()
            if "json" in kind or s.get("id") in ("__NEXT_DATA__", "__NUXT_DATA__"):
                try:
                    _walk(json.loads(s.string or ""), ctx)
                except ValueError:
                    pass


@extractor("regex")
def _regex_layer(ctx: Ctx) -> None:
    for m in ABS_RE.finditer(ctx.text):
        ctx.emit(m.group(0), "regex")


@extractor("js-quoted")
def _js_layer(ctx: Ctx) -> None:
    for m in REL_RE.finditer(ctx.text):
        ctx.emit(m.group(1), "js")


@extractor("js-base64")
def _b64_layer(ctx: Ctx) -> None:
    for m in B64_RE.finditer(ctx.text):
        try:
            dec = base64.b64decode(m.group(1) + "=" * (-len(m.group(1)) % 4)).decode("utf-8", "ignore")
        except Exception:
            continue
        ctx.emit(dec, "js-base64")


@extractor("cdn-hint")
def _cdn_layer(ctx: Ctx) -> None:
    for m in CDN_RE.finditer(ctx.text):
        url = m.group(0)
        if has_skip_ext(url):
            continue
        try:
            url = validate_url(url)
        except UnsafeURL:
            continue
        ctx.found.setdefault(url, Found(url, "cdn", "unknown", "cdn-hint"))


def _links(ctx: Ctx, an: Analysis) -> None:
    def add(raw):
        if not raw or raw.startswith(("javascript:", "mailto:", "tel:", "data:", "#")):
            return None
        try:
            u = normalize_url(raw, base=ctx.page_url)
            validate_url(u)
        except (UnsafeURL, ValueError):
            return None
        return u

    if ctx.soup is not None:
        for tag in ctx.soup.find_all(["a", "iframe", "frame"]):
            u = add(tag.get("href") or tag.get("src"))
            if not u:
                continue
            if tag.name in ("iframe", "frame") and not classify(u) and not has_skip_ext(u):
                an.frames.append(u)
            if classify(u):
                continue
            if PROBE_RE.search(urlsplit(u).path):
                an.probes.append(u)
            if not has_skip_ext(u):
                an.links.add(u)
        for tag in ctx.soup.find_all("link", rel=True):
            if "next" in [r.lower() for r in tag.get("rel")]:
                u = add(tag.get("href"))
                if u:
                    an.links.add(u)
        for tag in ctx.soup.find_all("script", src=True):
            u = add(tag["src"])
            if u and urlsplit(u).path.lower().endswith(".js") and not SKIP_SCRIPTS.search(u):
                an.scripts.append(u)
    for m in list(API_RE.finditer(ctx.text))[:10]:
        u = add(m.group(1))
        if u:
            an.links.add(u)


def analyze(page_url: str, text: str, content_type: str = "") -> Analysis:
    ctx = Ctx(page_url, text[:3_000_000], content_type)
    for _name, fn in EXTRACTORS:
        try:
            fn(ctx)
        except Exception:  # one broken layer must never kill the others
            continue
    an = Analysis(found=list(ctx.found.values()))
    if ctx.is_html or "json" in content_type:
        _links(ctx, an)
    an.scripts = an.scripts[:5]
    an.probes = list(dict.fromkeys(an.probes))[:10]
    an.frames = list(dict.fromkeys(an.frames))[:5]
    return an
