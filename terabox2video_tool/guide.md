# terabox2video_tool — Guide

## 1. What is this tool?

A small toolkit for working with **TeraBox share links** and **Telegram channels**, made of two tools:

| File | Purpose |
|---|---|
| `terabox2mp4.py` | Converts any TeraBox share link into an MP4 video file (stdlib-only + ffmpeg) |
| `post_bot.py` | Telegram bot that reposts posts from a **source channel** to a **target channel** — each post becomes ONE album: the post's photo/video **plus** the video downloaded from its TeraBox link, with **no caption/text at all** |
| `terabox_poster.py` | Earlier single-threaded version of the bot, kept for reference |

The bot handles long/large videos automatically (compression + lossless splitting), works in
parallel, records every posted file in a JSON manifest, and deletes downloaded media afterwards
so nothing is left on disk.

---

## 2. How to use this tool?

### Requirements

- Python 3.10+ (tested on 3.14)
- `ffmpeg` on PATH (muxing, splitting, compressing)
- Python package: `requests` (for the bot)
- Optional: `playwright` + Chromium (only needed for Cloudflare-gated shortener links)

### Setup (bot only)

1. Copy `.env.example` → `.env` and fill it in:

```ini
TELEGRAM_BOT_TOKEN=123456:ABC-...      # from @BotFather
SOURCE_CHANNEL=-100xxxxxxx             # channel to READ from (bot must be admin)
TARGET_CHANNEL=-100yyyyyyy             # channel to POST to (bot must be admin)
MESSAGE_LIMIT=10                       # posts per one-shot batch
DOWNLOAD_DIR=./downloads               # relative to this folder
SKIP_POSTS_WITHOUT_TERABOX=true        # skip posts that have no TeraBox link
KEEP_DOWNLOADED_FILES=false            # delete media after posting
```

2. Make sure the bot is an **admin of both channels** (needs post + delete rights).

All paths (`.env`, `downloads/`, `posted_files.json`) resolve relative to this tool folder —
you can run the tools from this folder or from anywhere else.

### Convert a TeraBox link (one-off)

```bash
python3 terabox2mp4.py <share-url>                     # → <share name>.mp4, 480p default
python3 terabox2mp4.py <share-url> -q 1080 -o movie.mp4  # higher quality, custom name
python3 terabox2mp4.py <share-url> --info              # just show share/file metadata
python3 terabox2mp4.py <share-url> --url-only          # just print a signed stream URL
```

Qualities: `1080, 720, 480, 360` (free/logged-out accounts cap at 480p — the tool falls
back automatically).

### Run the repost bot

```bash
python3 post_bot.py          # one-shot: process the newest MESSAGE_LIMIT posts, then exit
python3 post_bot.py --drain  # keep processing ALL pending posts until the queue is caught up, then exit
python3 post_bot.py --watch  # run forever (long polling) — reposts new posts as they arrive
```

Failed posts are saved and automatically retried at the start of the next run.

---

## 3. How does the tool work?

### Converter (`terabox2mp4.py`) pipeline

1. **Resolve** the share link → share page (plain HTTP first; headless-browser fallback for
   Cloudflare-gated shorteners).
2. **Parse** the embedded share metadata (`window.__INITIAL_STATE__` → `pinia.share.shareInfo`)
   to get the share id, file id and file list.
3. **Request** a signed HLS playlist URL for the chosen quality.
4. **Poll** the playlist until no new segments appear (each call returns only a small random
   window of ~3 segments), dedupe by (start, end), sort by start time.
5. **Download** all segments and **mux** them into one MP4 with ffmpeg (`-c copy`;
   re-encode fallback if stream copy fails).

### Bot (`post_bot.py`) pipeline — per post

1. Fetch channel posts (`getUpdates`), keep only ones from the source channel that are not
   already processed.
2. **Download** the post's own photo or video from Telegram.
3. **Find the TeraBox link** in the post text and download that video (converter engine).
4. **Fit Telegram limits**: compress if the total is too big, split losslessly if a single
   file is too big (details in §4).
5. **Upload** everything as ONE `sendMediaGroup` album — photo+video or video+video(s),
   **no caption, no text, no links**.
6. **Record** the exact files in `posted_files.json` (post id, source link, Telegram
   file-ids, downloaded file paths, album types, target message ids, timestamp).
7. **Delete** the downloaded media from disk (unless `KEEP_DOWNLOADED_FILES=true`).
8. On failure, the post is stored in the state file and **retried** next run.

---

## 4. What is the logic behind it?

### TeraBox streaming API

- Playlist URLs are **signed**: `sign = HMAC-SHA1("0dubox" + browserid + timestamp,
  "iuuPc64E4Fhn0rTXEzrnbLph0o5qyEEa")` (hex digest) — the same scheme the TeraBox web player
  uses. Stream params include `uk, shareid, type=M3U8_AUTO_<quality>, fid, sign, timestamp,
  jsToken, esl=1, isplayer=1, app_id=250528, web=1, channel=dubox, clienttype=0, psign=0`.
- The playlist response is **stateful**: every call returns a random window of ~3 segments,
  so the tool **polls until idle** (8 consecutive calls with no new segments), dedupes by
  `(start, end)` and sorts by `start` before muxing.
- **Quality fallback**: free/logged-out accounts are capped at 480p; the tool tries the
  requested quality and automatically falls back `1080 → 720 → 480 → 360` until a stream
  resolves.

### Cloudflare-gated shorteners

Some shorteners (e.g. `teraboxlinks.com`) redirect to a Cloudflare challenge page instead of
the share link. The tool opens them in **headless Chromium**, waits out the challenge, and
extracts the real share URL from the page HTML (regex for `…terabox…/s/1…` links, also checks
the `#view-link` anchor) rather than relying on redirects.

### Telegram size-limit logic (why videos get compressed/split)

Telegram imposes three limits that interact:

| Limit | Value | Handling |
|---|---|---|
| Per file | ≤ 50 MB | parts kept at `MAX_PART_MB = 45` (safety margin) |
| Whole media-group request | ≲ 50 MB total (else HTTP 413 "Request Entity Too Large") | `TOTAL_BUDGET_MB = 48` |
| Items per album | ≤ 10 | `MAX_ALBUM_ITEMS = 10` |

Strategy (in order):

1. If the total album size would exceed the budget → **compress**: re-encode the video with
   a target bitrate computed from its duration, reserving ~80% of the budget for video and
   ~15% for audio (leaves margin for encoder overshoot). Long videos would otherwise blow the
   budget on audio alone (e.g. 128 kbps × 48 min ≈ 46 MB).
2. If a single file still exceeds 45 MB → **split losslessly**: ffmpeg segment muxer with
   `-c copy` (stream copy, no re-encode, no quality loss) into equal-duration parts.
3. All parts + the post's photo/video go into **one album** (`sendMediaGroup`), so the
   repost stays a single post.

### Parallelism & rate limits

- Posts are processed by a `ThreadPoolExecutor` with **4 workers**.
- Each worker thread gets its **own Chromium instance** (Playwright's sync API is not
  thread-safe).
- Uploads pass through a **semaphore (max 3 concurrent** `sendMediaGroup` calls) so Telegram
  rate limits are not hit.

### State, retries & manifest

- `downloads/.processed.json` — `done` list (processed post ids) + `retry` dict (failed
  posts, re-attempted at the start of every run).
- `posted_files.json` — the manifest: one entry per posted album with the exact files,
  Telegram file-ids, target message ids and timestamp. Written atomically (tmp +
  `os.replace`) under a lock, since workers post concurrently.
- The bot does **not** receive its own channel posts as updates, so local state is the only
  way to know what was already reposted.
