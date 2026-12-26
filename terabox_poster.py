#!/usr/bin/env python3
"""terabox_poster — repost source-channel posts to the target channel.

For each of the latest MESSAGE_LIMIT channel posts in SOURCE_CHANNEL:
  1. find the TeraBox link + the post's image
  2. download the video from the TeraBox link (browser fallback for
     Cloudflare-gated shorteners)
  3. upload image + video as ONE album (sendMediaGroup) to TARGET_CHANNEL
Links that can't be resolved are skipped (post's own media is used instead).

Config comes from .env (see .env.example). Requires: requests, python-dotenv,
ffmpeg on PATH; playwright+chromium optional (used for CF-challenged shorteners).
"""
import base64
import json
import mimetypes
import os
import re
import shutil
import subprocess
import sys
import tempfile

import requests
from dotenv import load_dotenv

import terabox2mp4 as tb  # reuse resolver + streaming downloader

load_dotenv()

TOKEN = os.environ["TELEGRAM_BOT_TOKEN"]
SOURCE = str(os.environ.get("SOURCE_CHANNEL", ""))
TARGET = str(os.environ.get("TARGET_CHANNEL", ""))
LIMIT = int(os.environ.get("MESSAGE_LIMIT", "10"))
DOWNLOAD_DIR = os.environ.get("DOWNLOAD_DIR", "./downloads")
SKIP_NO_TERABOX = os.environ.get("SKIP_POSTS_WITHOUT_TERABOX", "true").lower() == "true"
KEEP_FILES = os.environ.get("KEEP_DOWNLOADED_FILES", "false").lower() == "true"
API = f"https://api.telegram.org/bot{TOKEN}"

URL_RE = re.compile(r"https?://[^\s\"'<>]+")
TERA_HINTS = ("terabox", "terafile", "terashare", "1024tera", "teraboxlink")


def api(method, **kw):
    r = requests.request(method, f"{API}/{method}", timeout=300, **kw)
    j = r.json()
    if not j.get("ok"):
        raise RuntimeError(f"{method}: {j.get('description')}")
    return j["result"]


def find_link(text):
    for u in URL_RE.findall(text or ""):
        if any(h in u.lower() for h in TERA_HINTS):
            return u.rstrip(").,;")
    return None


SHARE_URL_RE = re.compile(
    r"https?://(?:[\w-]+\.)*[\w-]*terabox[\w-]*\.[a-z]{2,10}/s/1[A-Za-z0-9_-]+")

_HREF_PROBE = """() => {
    const out = [];
    const vl = document.getElementById('view-link');
    if (vl && vl.href) out.push(vl.href);
    document.querySelectorAll('a[href]').forEach(a => out.push(a.href));
    return out;
}"""


def resolve_link_browser(url):
    """Resolve a Cloudflare-gated shortener with headless Chromium.

    The shortener chain ends on an ad landing page that embeds the real
    TeraBox share link; we scrape it from the settled page (HTML regex,
    the #view-link element, or any anchor href).
    """
    from playwright.sync_api import sync_playwright
    with sync_playwright() as p:
        browser = p.chromium.launch(headless=True,
                                    args=["--no-sandbox", "--disable-dev-shm-usage"])
        try:
            page = browser.new_page(user_agent=tb.UA)
            page.goto(url, wait_until="domcontentloaded", timeout=60_000)
            for _ in range(45):  # wait through CF challenge + redirect chain
                page.wait_for_timeout(1000)
                try:
                    m = SHARE_URL_RE.search(page.content())
                    if m:
                        return m.group(0)
                except Exception:
                    pass  # navigation in flight — retry next tick
                try:
                    for cand in page.evaluate(_HREF_PROBE):
                        m = SHARE_URL_RE.search(cand)
                        if m:
                            return m.group(0)
                        if re.search(r"surl=|/s/1", cand):
                            return cand
                except Exception:
                    pass
                try:
                    if re.search(r"surl=|/s/1", page.url):
                        return page.url
                except Exception:
                    pass
            raise RuntimeError(f"could not resolve shortener (stuck at {page.url})")
        finally:
            browser.close()


def download_video(link, out_path, quality=480):
    """Resolve a TeraBox link (HTTP first, browser fallback) and save the video."""
    try:
        html, final = tb.resolve_share(link)
        if "__INITIAL_STATE__" not in html:
            raise RuntimeError("redirected to a challenge page")
    except Exception:
        final = resolve_link_browser(link)
        html, final = tb.resolve_share(final)
    share, files = tb.parse_share_info(html)
    if not files:
        raise RuntimeError("no files in share")
    host = re.match(r"https?://[^/]+", final).group(0)
    fid = files[0].get("fs_id")
    browserid = tb.get_cookie("browserid") or \
        base64.urlsafe_b64encode(os.urandom(32)).decode().rstrip("=")
    js_token = tb.extract_js_token(html)
    quality_ok = None
    for q in [quality] + [x for x in tb.QUALITIES if x < quality]:
        try:
            u = tb.stream_url(host, share, fid, q, browserid, js_token)
            tb.fetch_m3u8(u, headers=tb.hdrs_for(browserid))
            quality_ok = q
            break
        except Exception:
            continue
    if quality_ok is None:
        raise RuntimeError("no playable stream quality")
    tmp = tempfile.mkdtemp(prefix="tbpost_")
    try:
        paths = tb.collect_segments(host, share, fid, quality_ok, browserid, js_token, tmp)
        lst = os.path.join(tmp, "list.txt")
        with open(lst, "w") as fh:
            fh.write("".join(f"file '{p}'\n" for p in paths))
        for args in (["-c", "copy", "-movflags", "+faststart"],
                     ["-c:v", "libx264", "-c:a", "aac"]):
            r = subprocess.run(["ffmpeg", "-y", "-f", "concat", "-safe", "0", "-i", lst]
                               + args + [out_path], capture_output=True, text=True)
            if r.returncode == 0:
                break
        else:
            raise RuntimeError("ffmpeg mux failed: " + r.stderr[-300:])
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
    return out_path


def tg_download(file_id, dest):
    path = api("getFile", params={"file_id": file_id})["file_path"]
    with requests.get(f"{API}/file/{path}", stream=True, timeout=300) as resp:
        resp.raise_for_status()
        with open(dest, "wb") as fh:
            for chunk in resp.iter_content(1 << 16):
                fh.write(chunk)
    return dest


def send_album(items):
    """items: list of (kind, path) — one sendMediaGroup upload."""
    media, files = [], {}
    for i, (kind, path) in enumerate(items):
        key = f"{kind}{i}"
        media.append({"type": kind, "media": f"attach://{key}"})
        ctype = mimetypes.guess_type(path)[0] or "application/octet-stream"
        files[key] = (key, open(path, "rb"), ctype)
    try:
        return api("sendMediaGroup", data={"chat_id": TARGET, "media": json.dumps(media)},
                   files=files)
    finally:
        for f in files.values():
            f[1].close()


def process_post(post, mid):
    text = post.get("text") or post.get("caption") or ""
    link = find_link(text)
    items, tmp_files = [], []

    video_path = None
    if link:
        try:
            video_path = download_video(link, os.path.join(DOWNLOAD_DIR, f"post{mid}.mp4"))
            tmp_files.append(video_path)
        except Exception as e:
            print(f"  post {mid}: link skipped ({e})", flush=True)
    else:
        if SKIP_NO_TERABOX:
            print(f"  post {mid}: skipped (no TeraBox link)", flush=True)
            return False

    photo_path = None
    if "photo" in post:
        photo_path = tg_download(post["photo"][-1]["file_id"],
                                 os.path.join(DOWNLOAD_DIR, f"post{mid}.jpg"))
        tmp_files.append(photo_path)

    if photo_path:
        items.append(("photo", photo_path))
    if video_path:
        items.append(("video", video_path))
    elif not photo_path and "video" in post:  # fallback: the post's own video
        video_path = tg_download(post["video"]["file_id"],
                                 os.path.join(DOWNLOAD_DIR, f"post{mid}_src.mp4"))
        tmp_files.append(video_path)
        items.append(("video", video_path))

    if not items:
        print(f"  post {mid}: nothing to upload", flush=True)
        return False

    send_album(items)
    kinds = "+".join(k for k, _ in items)
    print(f"  post {mid}: uploaded [{kinds}] from {link or 'post media'}", flush=True)
    if not KEEP_FILES:
        for p in tmp_files:
            try:
                os.remove(p)
            except OSError:
                pass
    return True


def main():
    if not TOKEN or not SOURCE or not TARGET:
        sys.exit("error: check .env (TELEGRAM_BOT_TOKEN, SOURCE_CHANNEL, TARGET_CHANNEL)")
    os.makedirs(DOWNLOAD_DIR, exist_ok=True)

    updates = api("getUpdates", params={"limit": 100})
    posts = [u for u in updates
             if "channel_post" in u and str(u["channel_post"]["chat"]["id"]) == SOURCE]
    posts.sort(key=lambda u: u["channel_post"]["date"])
    posts = posts[-LIMIT:]
    print(f"processing {len(posts)} post(s) from {SOURCE} -> {TARGET}", flush=True)

    ok = 0
    for u in posts:
        p = u["channel_post"]
        try:
            ok += process_post(p, p["message_id"])
        except Exception as e:
            print(f"  post {p['message_id']}: FAILED ({e})", flush=True)

    if updates:  # ack everything fetched so posts aren't reprocessed
        api("getUpdates", params={"offset": updates[-1]["update_id"] + 1})
    print(f"done: {ok}/{len(posts)} posted", flush=True)


if __name__ == "__main__":
    main()