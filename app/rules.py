"""CDN rules: teach the bot which video URLs are the real ones for a site.

An admin gives ONE example of a correct video URL (e.g. https://cdn2.example.com/5000/5426/5426.mp4).
From it we learn the CDN host and the path shape (digits -> \\d+), and from then on pages of that site
only yield sources that match. Without a rule, obvious junk (ads, banners, previews, thumbnails) is dropped
whenever better candidates exist on the same page.
"""
from __future__ import annotations

import json
import logging
import os
import re
from urllib.parse import urlsplit

import asyncio

import aiohttp

from .extractors import Found
from .net import FetchError
from .security import UnsafeURL, host_of, same_site, validate_url

log = logging.getLogger(__name__)
KEY = "cdn_rules"
NOISE = re.compile(r"(?:^|[/_.\-])(?:ads?|advert\w*|banner|promo|popunder|tracker|pixel|sprite|thumbs?|"
                   r"preview|teaser|trailer)(?:[/_.\-]|$)", re.I)


def _seg(seg: str) -> str:
    if seg.isdigit():
        return r"\d+"
    if seg.isalpha():
        return re.escape(seg)
    return r"[^/]+"


def path_shape(path: str) -> str:
    """'/5000/5426/5426.mp4' -> r'/\\d+/\\d+/\\d+\\.mp4' (extension kept literally)."""
    parts = [p for p in path.split("/") if p]
    if not parts:
        raise ValueError("example URL has no file path")
    name, ext = os.path.splitext(parts[-1])
    last = (r"\d+" if name.isdigit() else r"[^/]+") + (re.escape(ext) if ext else "")
    return "/" + "/".join([_seg(p) for p in parts[:-1]] + [last])


_FLOORS = (10, 100, 1000, 10000, 100000, 1000000)
MEDIA_CT = ("video/", "application/octet-stream", "binary/octet-stream", "application/mp4")


def infer_template(path: str) -> dict | None:
    """Learn how the URL is BUILT from an id, e.g. /5000/5426/5426.mp4 -> /5000/{id}/{id}.mp4.

    Many sites never print the video URL in the page: the player builds it from the story/video id.
    A numeric folder that is not the id could be a constant (5000) or derived from the id (id rounded to
    1000). The constant is tried first; the derived form is kept as a fallback variant ("alt").
    """
    parts = [p for p in path.split("/") if p]
    if not parts:
        return None
    name, ext = os.path.splitext(parts[-1])
    if not name.isdigit() or str(int(name)) != name:
        return None
    vid, segs, alt, ambiguous = int(name), [], [], False
    for seg in parts[:-1]:
        if seg.isdigit() and str(int(seg)) == seg:
            n = int(seg)
            if n == vid:
                segs.append(["id"])
                alt.append(["id"])
                continue
            segs.append(["lit", seg])
            k = next((k for k in _FLOORS if n == vid // k * k), None)
            if k:
                alt.append(["floor", k])
                ambiguous = True
                continue
            k = next((k for k in _FLOORS if n == vid // k), None)
            if k:
                alt.append(["div", k])
                ambiguous = True
                continue
            alt.append(["lit", seg])
        elif seg.isdigit():
            return None
        else:
            segs.append(["lit", seg])
            alt.append(["lit", seg])
    tpl = {"segs": segs, "ext": ext, "idlen": len(name)}
    if ambiguous:
        tpl["alt"] = {"segs": alt, "ext": ext, "idlen": len(name)}
    return tpl


def build_path(tpl: dict, vid: int) -> str:
    out = []
    for kind, *arg in tpl["segs"]:
        out.append(str(vid) if kind == "id" else str(vid // arg[0] * arg[0]) if kind == "floor"
                   else str(vid // arg[0]) if kind == "div" else arg[0])
    return "/" + "/".join(out + [f"{vid}{tpl['ext']}"])


_ID_PATTERNS = (
    re.compile(r"""data-(?:video-|story-|post-|content-)?id=["'](\d{2,9})["']""", re.I),
    re.compile(r"""["'](?:video_?id|story_?id|post_?id|content_?id|id)["']\s*[:=]\s*["']?(\d{2,9})""", re.I),
    re.compile(r"""[?&](?:id|v|video|story|p)=(\d{2,9})\b""", re.I),
)
# ids that appear in listing/tag pages: /5475/5475.jpg, data-video-id="5475", video_5475, /contents/x/5475/
_BULK_PATTERNS = (
    re.compile(r"/(\d{3,9})/\1[./\-_]"),
    re.compile(r"""data-(?:video-|story-|post-|content-)?id=["'](\d{3,9})["']""", re.I),
    re.compile(r"(?<![A-Za-z0-9])video_(\d{3,9})(?!\d)", re.I),
    re.compile(r"""/contents/[^"'\s<>]*/(\d{3,9})/"""),
)


def _in_range(i: int, idlen: int) -> bool:
    return max(2, idlen - 1) <= len(str(i)) <= idlen + 2


def candidate_ids(page_url: str, text: str = "", idlen: int = 4) -> list[int]:
    """A few ids that belong to THIS page (single video page)."""
    p = urlsplit(page_url)
    ids = [int(x) for x in reversed(re.findall(r"(?<!\d)\d{2,9}(?!\d)", p.path + " " + p.query))]
    for pat in _ID_PATTERNS:
        ids += [int(x) for x in pat.findall(text[:400_000])[:3]]
    return [i for i in dict.fromkeys(ids) if _in_range(i, idlen)][:5]


def bulk_ids(text: str, idlen: int = 4, prefix: str | None = None, cap: int = 120,
             exclude: frozenset = frozenset()) -> list[int]:
    """Many ids from a listing/tag page."""
    pats = list(_BULK_PATTERNS)
    if prefix:
        pats.append(re.compile(re.escape(prefix) + r"(\d{3,9})(?!\d)"))
    found: list[int] = []
    for pat in pats:
        found += [int(x) for x in pat.findall(text[:2_000_000])]
    return [i for i in dict.fromkeys(found) if _in_range(i, idlen) and i not in exclude][:cap]


def default_site(host: str) -> str:
    labels = host.split(".")
    return ".".join(labels[-2:]) if len(labels) > 2 else host


class CdnRules:
    def __init__(self, db) -> None:
        self.db = db
        self.rules: list[dict] = []
        self._resolved: dict = {}  # (site, host, path) -> (host, variant index, verified id)

    async def load(self) -> None:
        try:
            data = json.loads(await self.db.setting(KEY, "[]") or "[]")
            self.rules = [r for r in data if isinstance(r, dict) and {"site", "host", "path"} <= r.keys()]
            for r in self.rules:  # re-learn the id pattern with the current logic (older saves guessed differently)
                tpl = infer_template(urlsplit(r.get("example", "")).path) if r.get("example") else None
                if tpl:
                    r["tpl"] = tpl
                else:
                    r.pop("tpl", None)
            self._resolved.clear()
        except ValueError:
            self.rules = []

    async def _save(self) -> None:
        await self.db.set_setting(KEY, json.dumps(self.rules))

    async def add(self, example: str, site: str | None = None) -> dict:
        url = validate_url(example if "://" in example else "https://" + example)
        p = urlsplit(url)
        rule = {"site": (site or default_site(host_of(url))).lower().lstrip(".").removeprefix("www."),
                "host": host_of(url), "path": path_shape(p.path), "example": url.split("?", 1)[0],
                "scheme": p.scheme}
        tpl = infer_template(p.path)
        if tpl:
            rule["tpl"] = tpl
        self.rules = [r for r in self.rules if not (r["site"] == rule["site"] and r["host"] == rule["host"]
                                                    and r["path"] == rule["path"])]
        self.rules.append(rule)
        self._resolved.clear()
        await self._save()
        return rule

    async def remove(self, idx: int) -> bool:
        if 0 <= idx < len(self.rules):
            del self.rules[idx]
            self._resolved.clear()
            await self._save()
            return True
        return False

    @staticmethod
    def match(rule: dict, url: str) -> bool:
        return host_of(url) == rule["host"] and re.fullmatch(rule["path"], urlsplit(url).path, re.I) is not None

    def rules_for(self, page_url: str) -> list[dict]:
        return [r for r in self.rules if same_site(page_url, r["site"])]

    def apply(self, page_url: str, found: list) -> list:
        rs = self.rules_for(page_url)
        if rs:
            return [f for f in found if any(self.match(r, f.url) for r in rs)]
        good = [f for f in found if not NOISE.search(urlsplit(f.url).path)]
        return good or found

    async def _probe(self, net, url: str) -> bool:
        """Is there really a video at this URL? Headers only (HEAD, else a 1-byte range)."""
        try:
            r = await net.get(url, method="HEAD", delay=0.2)
            if r.status >= 400 or r.status == 0:
                r = await net.get(url, headers={"Range": "bytes=0-0"}, max_bytes=1024, delay=0.2, binary=True)
            return r.status in (200, 206) and r.content_type.startswith(MEDIA_CT)
        except (UnsafeURL, FetchError, aiohttp.ClientError, asyncio.TimeoutError, OSError):
            return False

    async def discover(self, net, page_url: str, text: str = "") -> list:
        """The page does not print the CDN link: rebuild it from ids with the learned template.

        * single video page (few ids): the link is checked with a headers-only request before it is returned;
        * listing/tag page (3+ ids): one sample is checked to find the right host/variant, then a source is
          created for every id (the normal verify step checks each one later).
        """
        for rule in self.rules_for(page_url):
            tpl = rule.get("tpl")
            if not tpl:
                continue
            idlen = tpl.get("idlen", 4)
            variants = [tpl] + ([tpl["alt"]] if tpl.get("alt") else [])
            lits = []
            for kind, *arg in tpl["segs"]:
                if kind != "lit":
                    break
                lits.append(arg[0])
            prefix = "/" + "/".join(lits) + "/" if lits else None
            many = bulk_ids(text, idlen, prefix, exclude=frozenset(int(x) for x in lits if x.isdigit()))
            ids = many if len(many) >= 3 else (candidate_ids(page_url, text, idlen) or many)
            if not ids:
                continue
            key = (rule["site"], rule["host"], rule["path"])
            hit = self._resolved.get(key)
            if hit is None:
                hit = await self._resolve(net, rule, variants, ids)
                if hit is None:
                    continue
                self._resolved[key] = hit
                verified = hit[2]
            else:
                verified = None
            host, vi = hit[0], hit[1]
            sc, ext = rule.get("scheme", "https"), tpl["ext"].lstrip(".") or "mp4"
            if len(many) >= 3:
                return [Found(f"{sc}://{host}{build_path(variants[vi], i)}", "direct", ext, "template") for i in many]
            for i in ids[:4]:
                url = f"{sc}://{host}{build_path(variants[vi], i)}"
                if i == verified or await self._probe(net, url):
                    return [Found(url, "direct", ext, "template")]
        return []

    async def _resolve(self, net, rule: dict, variants: list, ids: list):
        """Find the (host, variant, id) that really serves a video. At most 14 light requests."""
        label, _, rest = rule["host"].partition(".")
        hosts = [rule["host"]]
        if re.search(r"\d", label):  # cdn2 -> also try cdn1, cdn3 ...
            for n in range(1, 7):
                alt = re.sub(r"\d+", str(n), label, count=1)
                if alt != label:
                    hosts.append(alt + "." + rest)
        sc, budget = rule.get("scheme", "https"), 14
        for host in hosts:
            for i in ids[:3]:
                for vi, tpl in enumerate(variants):
                    if budget <= 0:
                        return None
                    budget -= 1
                    if await self._probe(net, f"{sc}://{host}{build_path(tpl, i)}"):
                        return (host, vi, i)
        return None

    def verdicts(self, page_url: str, found: list) -> list[tuple[object, bool]]:
        kept = {f.url for f in self.apply(page_url, found)}
        return [(f, f.url in kept) for f in found]

    async def clean(self, site: str, dry: bool = False) -> int:
        """Mark not-yet-archived sources of `site` that no rule accepts as 'skipped'. Never deletes."""
        rs = [r for r in self.rules if r["site"] == site]
        if not rs:
            return 0
        rows = await self.db.fetch(
            "SELECT v.id, v.video_url, w.host FROM video_sources v JOIN websites w ON w.id=v.website_id "
            "WHERE v.status NOT IN ('archived','skipped') AND w.base_url NOT LIKE 'manual://%'")
        bad = [r["id"] for r in rows if same_site("https://" + r["host"], site)
               and not any(self.match(x, r["video_url"]) for x in rs)]
        if bad and not dry:
            await self.db.execute("UPDATE video_sources SET status='skipped', last_error='filtered by CDN rule' "
                                  "WHERE id=ANY($1::bigint[])", bad)
        return len(bad)
