# newone

Two small tools for TeraBox share links and Telegram reposting, kept in
`terabox2video_tool/`. Run them from inside that folder or from the repo
root — config (`.env`) and data (`downloads/`, `posted_files.json`) are
resolved relative to the tool folder.

## terabox2mp4.py

Converts a TeraBox share link to MP4 using the `/share/streaming` API (stdlib only).
It polls the HLS playlist until all segments are collected, then muxes them with ffmpeg.
Free/logged-out links cap at 480p (auto-fallback 1080→720→480→360).

    python3 terabox2mp4.py <share-url> [-o out.mp4]

## post_bot.py

Reposts posts from a source Telegram channel to a target channel as one album each:
the post's photo/video plus the video downloaded from its TeraBox link — with **no
caption/text at all**. Long videos exceeding Telegram's 50 MB/file limit are split
losslessly (ffmpeg stream copy, no re-encode) into parts that are uploaded together
in the same album. Each run records the exact files in `posted_files.json` and
deletes downloaded media afterwards (configurable). Failed posts are retried on the
next run. Posts are processed in parallel (4 workers) with rate-limit-aware uploads.

    python3 post_bot.py           # process one batch (newest MESSAGE_LIMIT posts)
    python3 post_bot.py --drain   # keep processing ALL new posts until caught up
    python3 post_bot.py --watch   # run forever, long-polling for new posts

Config via `.env` (see `.env.example`): `TELEGRAM_BOT_TOKEN`, `SOURCE_CHANNEL`,
`TARGET_CHANNEL`, `MESSAGE_LIMIT`, `DOWNLOAD_DIR`, `SKIP_POSTS_WITHOUT_TERABOX`,
`KEEP_DOWNLOADED_FILES`.

Requires: `requests`, `ffmpeg` on PATH; `playwright` + chromium optional (used for
Cloudflare-gated shortener links).

## terabox_poster.py

Earlier single-threaded version of `post_bot.py`, kept for reference.