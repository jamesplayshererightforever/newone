#!/usr/bin/env python3
"""post_bot — repost source-channel posts to the target channel as one album each.

Parallel & rate-limit aware. For every post it:
  1. downloads the post's image or video from Telegram
  2. resolves the TeraBox link and downloads that video
  3. uploads them together as ONE media group (image+video or video+video), no caption/text
  4. records the exact files in a JSON manifest (posted_files.json)
  5. deletes the downloaded media from disk, then moves on

Config (.env): TELEGRAM_BOT_TOKEN, SOURCE_CHANNEL, TARGET_CHANNEL, MESSAGE_LIMIT,
DOWNLOAD_DIR, SKIP_POSTS_WITHOUT_TERABOX, KEEP_DOWNLOADED_FILES.
Usage:  python3 post_bot.py [--watch | --drain]
        --drain: keeps processing ALL new posts until the source queue is caught up, then exits
"""
import atexit
import base64
import glob
import json
import math
import mimetypes
import os
import re
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed

import requests

import terabox2mp4 as tb  # reuse the TeraBox resolve/stream/download engine

# --------------------------------------------------------------- config
def _load_env(path=".env"):
    env = {}
    try:
        with open(path, encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if line and not line.startswith("#") and "=" in line:
                    k, v = line.split("=", 1)
                    env[k.strip()] = v.strip()
    except OSError:
        pass
    return env


BASE_DIR = os.path.dirname(os.path.abspath(__file__))   # tool folder: config/data resolve here, any cwd
_ENV = _load_env(os.path.join(BASE_DIR, ".env"))


def _cfg(key, default=""):
    return os.environ.get(key) or _ENV.get(key) or default


TOKEN = _cfg("TELEGRAM_BOT_TOKEN")
SOURCE = _cfg("SOURCE_CHANNEL")
TARGET = _cfg("TARGET_CHANNEL")
LIMIT = int(_cfg("MESSAGE_LIMIT", "10") or 10)
DOWNLOAD_DIR = _cfg("DOWNLOAD_DIR", "./downloads")
if not os.path.isabs(DOWNLOAD_DIR):
    DOWNLOAD_DIR = os.path.join(BASE_DIR, DOWNLOAD_DIR)
SKIP_NO_TERABOX = _cfg("SKIP_POSTS_WITHOUT_TERABOX", "true").lower() == "true"
KEEP_FILES = _cfg("KEEP_DOWNLOADED_FILES", "false").lower() == "true"
API = f"https://api.telegram.org/bot{TOKEN}"
STATE_FILE = os.path.join(DOWNLOAD_DIR, ".processed.json")
MANIFEST_FILE = os.path.join(BASE_DIR, "posted_files.json")   # JSON record of the exact files processed
MAX_WORKERS = 4                       # parallel posts in flight
UPLOAD_CONCURRENCY = 3                # cap concurrent Telegram uploads (rate limits)
MAX_PART_MB = 45                      # keep split parts under Telegram's 50MB/file limit
TOTAL_BUDGET_MB = 48                  # whole media-group request must stay under ~50MB
MAX_ALBUM_ITEMS = 10                  # Telegram media-group limit (items per album)

# --------------------------------------------------------------- manifest
_manifest_lock = threading.Lock()
_manifest = None


def _init_manifest():
    global _manifest
    if _manifest is None:
        try:
            with open(MANIFEST_FILE, encoding="utf-8") as fh:
                _manifest = json.load(fh)
        except (OSError, ValueError):
            _manifest = {"posts": []}


def record_manifest(entry):
    _init_manifest()
    with _manifest_lock:
        _manifest["posts"].append(entry)
        tmp = MANIFEST_FILE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(_manifest, fh, indent=2, ensure_ascii=False)
        os.replace(tmp, MANIFEST_FILE)

# --------------------------------------------------------------- telegram
def api(method, **params):
    j = requests.post(f"{API}/{method}", json=params, timeout=300).json()
    if not j.get("ok"):
        raise RuntimeError(f"{method}: {j.get('description')}")
    return j["result"]


def chat_matches(chat):
    cid = str(chat.get("id", ""))
    uname = (chat.get("username") or "").lstrip("@").lower()
    src = SOURCE.lstrip("@")
    return cid == src or uname == src.lower()


def tg_download(file_id, dest):
    info = api("getFile", file_id=file_id)
    url = f"https://api.telegram.org/file/bot{TOKEN}/{info['file_path']}"
    with requests.get(url, stream=True, timeout=600) as r:
        r.raise_for_status()
        with open(dest, "wb") as fh:
            for chunk in r.iter_content(1 << 16):
                fh.write(chunk)
    return dest


_upload_sem = threading.Semaphore(UPLOAD_CONCURRENCY)


def send_album(items, caption):
    """Upload items as ONE media group; returns the posted Messages."""
    media, files = [], {}
    for i, (kind, path) in enumerate(items):
        key = f"part{i}"
        media.append({"type": kind, "media": f"attach://{key}"})
        ctype = mimetypes.guess_type(path)[0] or "application/octet-stream"
        files[key] = (key, open(path, "rb"), ctype)
    if caption:
        media[0]["caption"] = caption[:1024]
    try:
        with _upload_sem:  # keep Telegram rate limits happy
            j = requests.post(f"{API}/sendMediaGroup",
                              data={"chat_id": TARGET, "media": json.dumps(media)},
                              files=files, timeout=600).json()
    finally:
        for _, (_, fh, _) in files.items():
            fh.close()
    if not j.get("ok"):
        raise RuntimeError(f"sendMediaGroup: {j.get('description')}")
    return j["result"]

# --------------------------------------------------------------- terabox
URL_RE = re.compile(r"https?://[^\s\"'<>]+")
TERA_HINTS = ("terabox", "terafile", "terashare", "1024tera")
SHARE_URL_RE = re.compile(r"https?://[\w.-]*terabox[\w.-]*/s/1[A-Za-z0-9_-]+")

_tl = threading.local()      # one Chromium per worker thread (Playwright sync is not thread-safe)
_all_browsers = []
_browsers_lock = threading.Lock()


def _get_browser():
    if not hasattr(_tl, "browser"):
        from playwright.sync_api import sync_playwright
        pw = sync_playwright().start()
        b = pw.chromium.launch(headless=True,
                               args=["--no-sandbox", "--disable-dev-shm-usage"])
        _tl.browser, _tl.pw = b, pw
        with _browsers_lock:
            _all_browsers.append((pw, b))
    return _tl.browser


def _close_browsers():
    with _browsers_lock:
        for pw, b in _all_browsers:
            try:
                b.close()
            except Exception:
                pass
            try:
                pw.stop()
            except Exception:
                pass
        _all_browsers.clear()


atexit.register(_close_browsers)


def find_link(text):
    """First TeraBox-ish URL in the post text (shorteners count too)."""
    for u in URL_RE.findall(text or ""):
        if any(h in u.lower() for h in TERA_HINTS):
            return u.rstrip(").,;'\"")
    return None


def resolve_link_browser(url):
    """Solve the Cloudflare challenge with headless Chromium; return the share URL."""
    page = _get_browser().new_page(user_agent=tb.UA)
    try:
        page.goto(url, wait_until="domcontentloaded", timeout=60_000)
        for _ in range(45):  # CF challenge + redirect chain can take a while
            page.wait_for_timeout(1000)
            try:
                html = page.content()
            except Exception:
                continue  # page still navigating
            m = SHARE_URL_RE.search(html)
            if m:
                return m.group(0)
            try:
                if re.search(r"surl=|/s/1", page.url):
                    return page.url
                href = page.evaluate(
                    "() => { const e = document.getElementById('view-link');"
                    "return e ? e.href : null; }")
                if href and re.search(r"surl=|/s/1", href):
                    return href
            except Exception:
                pass
        raise RuntimeError(f"could not resolve shortener (stuck at {page.url})")
    finally:
        page.close()


def download_video(link, out_path, quality=480):
    """Resolve a TeraBox link (HTTP first, browser fallback) and save the video."""
    try:
        html, final = tb.resolve_share(link)
        if "__INITIAL_STATE__" not in html:
            raise RuntimeError("not a share page")
    except Exception:
        final = resolve_link_browser(link)
        html, final = tb.resolve_share(final)
        if "__INITIAL_STATE__" not in html:
            raise RuntimeError(f"could not resolve {link}")
    share, files = tb.parse_share_info(html)
    if not files:
        raise RuntimeError("no files in share")
    host = re.match(r"https?://[^/]+", final).group(0)
    fid = files[0].get("fs_id")
    browserid = tb.get_cookie("browserid") or \
        base64.urlsafe_b64encode(os.urandom(32)).decode().rstrip("=")
    js_token = tb.extract_js_token(html)
    for q in [quality] + [x for x in tb.QUALITIES if x < quality]:
        try:
            u = tb.stream_url(host, share, fid, q, browserid, js_token)
            tb.fetch_m3u8(u, headers=tb.hdrs_for(browserid))
            quality = q
            break
        except Exception:
            continue
    else:
        raise RuntimeError("no playable stream quality")
    tmp = tempfile.mkdtemp(prefix="tbpost_")
    try:
        try:
            paths = tb.collect_segments(host, share, fid, quality, browserid, js_token, tmp)
        except SystemExit as e:  # collect_segments sys.exit()s on an empty stream
            raise RuntimeError(f"streaming failed: {e}")
        lst = os.path.join(tmp, "list.txt")
        with open(lst, "w") as fh:
            fh.write("".join(f"file '{p}'\n" for p in paths))
        for args in (["-c", "copy", "-movflags", "+faststart"],
                     ["-c:v", "libx264", "-c:a", "aac"]):
            r = subprocess.run(["ffmpeg", "-y", "-f", "concat", "-safe", "0",
                                "-i", lst] + args + [out_path],
                               capture_output=True, text=True)
            if r.returncode == 0:
                break
        else:
            raise RuntimeError("ffmpeg mux failed: " + r.stderr[-300:])
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
    return out_path

def compress_video(src, out_path, budget_mb):
    """Re-encode a video to fit budget_mb (video + audio, with safety margin)."""
    try:
        out = subprocess.run(
            ["ffprobe", "-v", "error", "-show_entries", "format=duration",
             "-of", "default=noprint_wrappers=1:nokey=1", src],
            capture_output=True, text=True).stdout.strip()
        dur = max(float(out), 30.0)
    except (ValueError, OSError):
        dur = 120.0
    # ~80% of the budget to video, ~15% to audio, leaving margin for overshoot
    bps = int(budget_mb * 0.80 * (1 << 20) * 8 / dur)
    abps = min(128_000, int(budget_mb * 0.15 * (1 << 20) * 8 / dur))
    r = subprocess.run(["ffmpeg", "-y", "-i", src,
                        "-c:v", "libx264", "-b:v", str(bps),
                        "-c:a", "aac", "-b:a", str(abps), out_path],
                       capture_output=True, text=True)
    if r.returncode != 0:
        raise RuntimeError("ffmpeg compress failed: " + r.stderr[-300:])
    return out_path

def split_video(src, out_dir, mid, max_parts=MAX_ALBUM_ITEMS):
    """Losslessly split a video into parts under MAX_PART_MB (stream copy, no re-encode).

    Returns [src] when the file already fits the limit; otherwise the part paths,
    which are uploaded as separate videos inside the SAME album.
    """
    size_mb = os.path.getsize(src) / (1 << 20)
    if size_mb <= MAX_PART_MB:
        return [src]
    n = min(max(2, math.ceil(size_mb / MAX_PART_MB)), max(2, max_parts))
    try:  # equal-length segments from the duration; fall back to 5-minute chunks
        out = subprocess.run(
            ["ffprobe", "-v", "error", "-show_entries", "format=duration",
             "-of", "default=noprint_wrappers=1", src],
            capture_output=True, text=True).stdout
        seg = math.ceil(float(out.split("=")[1]) / n)
    except (ValueError, IndexError):
        seg = 300
    prefix = os.path.join(out_dir, f"post{mid}_part")
    r = subprocess.run(["ffmpeg", "-y", "-i", src, "-c", "copy", "-map", "0",
                        "-segment_time", str(seg), "-f", "segment",
                        "-reset_timestamps", "1", prefix + "_%03d.mp4"],
                       capture_output=True, text=True)
    if r.returncode != 0:
        raise RuntimeError("ffmpeg split failed: " + r.stderr[-300:])
    parts = sorted(glob.glob(prefix + "_*.mp4"))
    if not parts:
        raise RuntimeError("video split produced no parts")
    return parts

# --------------------------------------------------------------- per-post
def process_post(post):
    mid = post["message_id"]
    text = post.get("text") or post.get("caption") or ""
    link = find_link(text)
    if not link and SKIP_NO_TERABOX:
        print(f"post {mid}: skipped (no TeraBox link)", flush=True)
        return False
    os.makedirs(DOWNLOAD_DIR, exist_ok=True)
    tmp_files, items = [], []

    # 1. download the post's own image or video from Telegram
    if "photo" in post:
        best = max(post["photo"], key=lambda p: p.get("file_size") or 0)
        p = os.path.join(DOWNLOAD_DIR, f"post{mid}_tg.jpg")
        tg_download(best["file_id"], p)
        items.append(("photo", p))
        tmp_files.append(p)
    elif "video" in post:
        p = os.path.join(DOWNLOAD_DIR, f"post{mid}_tg.mp4")
        tg_download(post["video"]["file_id"], p)
        tmp_files.append(p)
        if os.path.getsize(p) > MAX_PART_MB * (1 << 20):
            src = compress_video(p, os.path.join(DOWNLOAD_DIR, f"post{mid}_tg_small.mp4"),
                                 MAX_PART_MB)
            tmp_files.append(src)
        else:
            src = p
        for part in split_video(src, DOWNLOAD_DIR, mid):
            items.append(("video", part))
            if part != src:
                tmp_files.append(part)

    # 2. download the video from the TeraBox link; compress/split it to fit the limits
    if link:
        try:
            p = download_video(link, os.path.join(DOWNLOAD_DIR, f"post{mid}_tera.mp4"))
            tmp_files.append(p)
            used_mb = sum(os.path.getsize(f) for _, f in items) / (1 << 20)
            budget = max(5.0, TOTAL_BUDGET_MB - used_mb)
            if os.path.getsize(p) > budget * (1 << 20):
                src = compress_video(p, os.path.join(DOWNLOAD_DIR, f"post{mid}_tera_small.mp4"),
                                     min(budget, MAX_PART_MB))
                tmp_files.append(src)
            else:
                src = p
            for part in split_video(src, DOWNLOAD_DIR, mid,
                                    max_parts=max(2, MAX_ALBUM_ITEMS - len(items))):
                items.append(("video", part))
                if part != src:
                    tmp_files.append(part)
        except Exception as e:
            print(f"post {mid}: TeraBox download failed ({e})", flush=True)

    if not items:
        print(f"post {mid}: nothing to upload", flush=True)
        return False

    # 3. post image+video (or video+video) as ONE album — no text/caption at all
    msgs = send_album(items, None)
    target_ids = [m.get("message_id") for m in msgs] if isinstance(msgs, list) else []

    # 4. record the exact files in the JSON manifest
    record_manifest({
        "post_id": mid,
        "source_link": link,
        "caption": "",
        "telegram_file_ids": {
            "photo": post["photo"][-1]["file_id"] if "photo" in post else None,
            "video": post["video"]["file_id"] if "video" in post else None,
        },
        "downloaded_files": tmp_files,
        "album_types": [k for k, _ in items],
        "target_message_ids": target_ids,
        "posted_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    })

    # 5. delete the media files from this system, then move on
    if not KEEP_FILES:
        for p in tmp_files:
            try:
                os.remove(p)
            except OSError:
                pass
    kinds = "+".join(k for k, _ in items)
    print(f"post {mid}: uploaded [{kinds}] -> {target_ids}", flush=True)
    return True

# --------------------------------------------------------------- state + runner
def _load_state():
    try:
        with open(STATE_FILE, encoding="utf-8") as fh:
            data = json.load(fh)
        if isinstance(data, list):
            return set(data), {}
        return set(data.get("done", [])), data.get("retry", {})
    except (OSError, ValueError):
        return set(), {}


def _save_state(done, retry):
    os.makedirs(DOWNLOAD_DIR, exist_ok=True)
    with open(STATE_FILE, "w", encoding="utf-8") as fh:
        json.dump({"done": sorted(done, key=lambda x: int(x) if x.isdigit() else 0),
                   "retry": retry}, fh)


def run_batch(watch, process_all=False):
    _init_manifest()
    done, retry = _load_state()

    # retry posts that failed in earlier runs (serial, cheap)
    for mid in sorted(retry, key=lambda x: int(x) if x.isdigit() else 0):
        try:
            if process_post(retry[mid]):
                done.add(mid)
                retry.pop(mid, None)
        except Exception as e:
            print(f"post {mid}: retry FAILED ({e})", flush=True)

    params = {"limit": 100}
    if watch:
        params["timeout"] = 30  # long polling
    updates = api("getUpdates", **params)
    known = done | set(retry)
    fresh = [u for u in updates
             if "channel_post" in u
             and chat_matches(u["channel_post"]["chat"])
             and str(u["channel_post"]["message_id"]) not in known]
    fresh.sort(key=lambda u: u["channel_post"]["date"])
    if not process_all:
        fresh = fresh[-LIMIT:]  # single/watch run: just the newest MESSAGE_LIMIT posts

    ok = 0
    if fresh:
        print(f"processing {len(fresh)} post(s) in parallel ({MAX_WORKERS} workers) -> {TARGET}",
              flush=True)
        with ThreadPoolExecutor(max_workers=MAX_WORKERS) as ex:
            futs = {ex.submit(process_post, u["channel_post"]): u["channel_post"]
                    for u in fresh}
            for fut in as_completed(futs):
                p = futs[fut]
                mid = str(p["message_id"])
                try:
                    if fut.result():
                        done.add(mid)
                        ok += 1
                    else:
                        done.add(mid)  # deliberate skip
                except Exception as e:
                    print(f"post {mid}: FAILED ({e}) — will retry next run", flush=True)
                    retry[mid] = p

    _save_state(done, retry)
    if updates:  # ack the queue; failed posts live on in the state file
        api("getUpdates", offset=updates[-1]["update_id"] + 1)
    return ok, len(fresh)


def main():
    if not TOKEN or not SOURCE or not TARGET:
        sys.exit("error: set TELEGRAM_BOT_TOKEN / SOURCE_CHANNEL / TARGET_CHANNEL in .env")
    args = sys.argv[1:]
    if "--watch" in args:
        print(f"watching {SOURCE} -> {TARGET} (Ctrl-C to stop)", flush=True)
        try:
            while True:
                run_batch(watch=True)
        except KeyboardInterrupt:
            print("bye", flush=True)
    elif "--drain" in args:
        # keep going until the source queue is fully caught up (processes ALL new posts)
        print(f"draining {SOURCE} -> {TARGET} until caught up ...", flush=True)
        total, idle, rounds = 0, 0, 0
        while True:
            rounds += 1
            ok, fresh_n = run_batch(watch=False, process_all=True)
            total += ok
            idle = idle + 1 if fresh_n == 0 else 0
            if idle >= 2:  # two consecutive empty polls = caught up
                break
            time.sleep(10)
        print(f"done: drained — {total} post(s) uploaded in {rounds} round(s)", flush=True)
    else:
        ok, _ = run_batch(watch=False)
        print(f"done: {ok} post(s) uploaded", flush=True)


if __name__ == "__main__":
    main()