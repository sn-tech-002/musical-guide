# Universal Video CDN Collector & Private Archive Bot

Admin-only Telegram bot (Python, aiogram 3, asyncpg, aiohttp) that crawls websites **from the bot side only**,
discovers publicly accessible video/CDN sources, stores them in PostgreSQL, and can archive the videos into a
private Telegram channel.

## Deploy on BotKeep.cloud
1. Create a PostgreSQL database and copy its connection string.
2. Set environment variables (see `.env.example`): `BOT_TOKEN`, `DATABASE_URL`, `ADMIN_ID`, optional `ARCHIVE_CHANNEL_ID`.
3. Start command: `python main.py` (`Procfile` included). Use the `Dockerfile` if BotKeep supports it:
   it installs **ffmpeg**, which is required to archive HLS streams and to remux non-MP4 files.
4. Open the bot, send `/start`. Tables are created automatically (versioned, additive migrations).

Restarts and redeploys never wipe data. On boot the bot reconnects to PostgreSQL (with backoff), returns
interrupted queue items to "pending" and resumes any scan that was running.

## Admin menu
➕ Add Website · ▶️ Start Scan · ⏸️ Pause Scan · ▶️ Resume Scan · 🔄 Re-scan (incremental) · 📊 Scan Status ·
🎬 CDN Sources · 🗄️ Database · 📤 Export JSON · 📥 Import JSON · 💾 Backup · ⚙️ Settings

Archive setup: create a private channel, add the bot as admin (post permission), then
⚙️ Settings → *Archive channel* (send the numeric ID or forward a message from it) → toggle **Auto Archive**.
With Auto Archive OFF nothing is ever sent to the channel; sources are still discovered and verified.

## How it works
- **Crawler** (`app/crawler.py`): PostgreSQL-backed queue (`FOR UPDATE SKIP LOCKED`), URL normalisation, depth limit,
  page cap, same-site only, per-host rate limit, robots.txt (incl. crawl-delay), sitemap seeding, retries with backoff,
  pause/resume, incremental re-scan (known pages skipped; start page and depth ≤ 1 re-checked).
- **Extractors** (`app/extractors.py`): independent layers — HTML tags/attributes/meta, JSON & JSON-LD, raw regex over
  HTML/JS (handles `\/` escapes), quoted JS paths, `atob()` base64, CDN-host hints, and redirect probing
  (`/download/…` → 302 → media). Add a layer with `@extractor("name")`; no other code changes needed.
- **Dedupe**: unique `(website_id, source_key)`; the key ignores signing/expiry parameters (token, expires, X-Amz-*…),
  so a re-signed URL updates the existing row instead of duplicating it.
- **Pipeline** (`app/pipeline.py`): validate (HEAD / ranged GET / manifest check) → download (size-capped, streamed)
  → verify with ffprobe (or header check) → upload → private channel. Expired URLs are re-resolved from the original
  public page once before being marked `expired`.
- **Backups** (`app/backup.py`): JSON export; import auto-detects native backups, `{"videos":[…]}`-style objects,
  `{site: [urls]}` maps, lists of objects and lists of URLs; validates, de-dupes, merges in one transaction
  (an error rolls back everything), reports imported/updated/skipped/errors. A safety backup is taken before every
  import and restore. Daily automatic backup is stored in the database (history kept, `BACKUP_KEEP`) and optionally
  sent to you. Restore replaces data atomically after a confirmation.

## Security
Admin-only (everyone else is ignored silently), burst throttling, secrets only via env vars, log redaction of token /
DB URL / channel ID, channel ID masked in the UI and never exported. SSRF: only http(s), no credentials, blocks
localhost / private / link-local / CGNAT / metadata addresses, numeric-IP tricks and internal suffixes; every redirect
hop is re-validated; DNS answers are checked at connect time (anti-rebinding); env proxies disabled; ffmpeg only ever
reads local temp files. Timeouts, size caps and temp cleanup everywhere.

## Boundaries (by design)
No DRM, login, paywall or access-control bypass. Encrypted HLS (`EXT-X-KEY`), live streams and URLs that robots.txt
disallows are marked `skipped`. DASH sources are detected and stored but not archived. Only add sites you are
authorised to crawl and archive from.

## Limits to know
- Cloud Bot API uploads max ~50 MB (`MAX_FILE_MB=49`). Larger files are marked `skipped`; set `LOCAL_BOT_API_URL`
  (self-hosted Bot API) and raise `MAX_FILE_MB` for up to 2000 MB.
- Import upload via Telegram is limited to 20 MB (use `.json.gz`).
- Pure JavaScript-rendered sites that only reveal URLs after running scripts in a browser are covered through static
  JS/JSON analysis, not by executing a browser.

## Quick Save (paste many links)

Send the bot any number of links in one message (or a `.txt` file with one link per line, up to 200 per message).
Direct video files, `.m3u8` streams and public pages with an embedded video are supported. Each video found is
verified and uploaded to the archive channel, even when Auto Archive is OFF, and jumps ahead of the crawl backlog.
A live progress message shows saved / in progress / failed. Already-archived videos are not uploaded twice.
Set the archive channel first (Settings), and make the bot an admin of it. Files over `MAX_FILE_MB`
(49 by default on the cloud Bot API) are skipped.

## Bot does not answer?

Only IDs listed in `ADMIN_ID` are served. Send `/start` or `/id`: a stranger gets their own Telegram ID back,
and the logs print `Ignored message from non-admin user id=...`. Put that number in `ADMIN_ID` and restart.

## CDN rules (fixing "wrong video CDN" results)

Give the bot ONE example (also asked right after ➕ Add Website; you can send the site and the example together: `https://site.com https://cdn.site.com/1/2/3.mp4`) of a correct video URL and it keeps only matching URLs for that site:

    /cdnrule https://cdn2.example.com/5000/5426/5426.mp4

It learns the CDN host plus the path shape (`/\d+/\d+/\d+\.mp4`) and applies it to every page of the site
(`example.com` and its subdomains), in crawls and in Quick Save. Add several rules for several CDNs.
`/cdnrules` (or Settings -> CDN rules) lists/deletes rules, `/cdntest <page url>` shows what is kept (✅) or
dropped (⛔) on a page. After adding a rule you can mark already-found non-matching sources as skipped
(nothing is deleted, archived videos are never touched). Without a rule, ads/banner/preview/thumbnail URLs are
dropped whenever better candidates exist on the page.

## When the page does not show the CDN link

Many sites build the video URL in JavaScript from an id instead of printing it. From your example URL the bot also
learns that pattern (`/5000/5426/5426.mp4` = `/{id rounded down to 1000}/{id}/{id}.mp4`). If a page of that site shows
no matching video, the bot (1) looks inside player iframes on other hosts, then (2) rebuilds the link from the page's
id (URL number, `data-id`, `"video_id"`, `?id=`) and checks with a headers-only request that a real video exists
there (also tries sibling hosts cdn1..cdn6). At most 12 light requests per page. `/cdntest <page>` shows the result
(🧩 template = rebuilt link).

## Big files (up to 2 GB)

`MAX_FILE_MB` defaults to 2000 (2 GB, Telegram's maximum). The cloud Bot API only uploads up to 50 MB, so set `API_ID` and `API_HASH`
(https://my.telegram.org -> API development tools) in the environment and restart: the bot then uploads large files
through its own MTProto connection (same BOT_TOKEN, up to 2000 MB). Without them, files over 49 MB are skipped with the
reason "set API_ID and API_HASH"; after setting them, 🗄️ Database -> Retry re-queues those skipped files.

## Listing / tag pages (many videos at once)

On a listing or tag page the bot collects every video id it can see (`/5475/5475.jpg`, `data-video-id="5475"`,
`video_5475`, `/contents/.../5475/`, plus the learned folder, e.g. `/5000/5475/`), checks ONE sample against the CDN
to find the right host/variant, and then creates a source for every id (`https://cdn2.../5000/{id}/{id}.mp4`).
The normal verify step then checks each file and archives the good ones. The folder in the example (`5000`) is
treated as a constant first; "id rounded to 1000" is only a fallback. Paste several listing-page URLs into Quick Save
to save everything on them, or add the site and start a scan to let the crawler walk the pages.


## No video is skipped
Every discovered video ends up in the channel. If a file cannot be uploaded (too big without API_ID/API_HASH,
DASH, encrypted/live HLS, robots.txt on crawled media, CDN answering 401/403, ffmpeg missing) the bot posts the
**CDN link** (plus the page URL) to the channel instead and marks it `archived` with `link only: <reason>`.
Requests send the source page as `Referer` (fixes most hotlink-protection 403s). Links you send by hand
(Quick Save) ignore robots.txt. Only dead links (404/410) and files that are not media stay marked as failed.
On first start after this update, old skipped/expired items are re-queued automatically (🗄️ Database → Retry does it later).
Sources hidden by a CDN rule you configured ("filtered by CDN rule") stay skipped on purpose.

## 🔢 ID Scan (your own CDNs)
Menu → 🔢 ID Scan → ➕ New CDN → send `https://cdn.example.com/5000/{i}/{i}.mp4 5530 Server-A` (`$i` also works;
the name is optional). Every CDN keeps its **own pattern and own position**, so different servers can use completely
different URL logic. Tap a CDN to check its next 50 IDs; videos that exist go to the channel, then **Next 50** appears.
"All CDNs" runs the next 50 of every saved CDN. Everything is stored in the database (survives restarts).
Use only on CDNs you own or have permission for.

## Multiple archive channels at once
🔒 Archive Channels → open a channel → **📤 Also post here: ON**. The main (✅) channel gets the upload,
every 📤 channel gets an instant copy (no re-upload, same caption + buttons). Up to 5 channels total.
