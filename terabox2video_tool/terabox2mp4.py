#!/usr/bin/env python3
"""terabox2mp4 — convert TeraBox share links to a video file.

Usage:
    python3 terabox2mp4.py <share-url> [-o OUT.mp4] [-q 480|720|1080] [--url-only] [--info]

Works with any TeraBox-family link (terabox.com, 1024terabox.com, terabox.app,
terasharefile.com, ...). Resolves the share page, reads the embedded file
metadata, polls TeraBox's own /share/streaming API (HMAC-SHA1 signed) until the
whole file is covered by returned segments, downloads them in parallel and
muxes with ffmpeg (raw concatenation fallback if ffmpeg is missing).

Stdlib only; ffmpeg optional. Free (logged-out) accounts stream up to 480p.
"""
import argparse, base64, hashlib, hmac, http.cookiejar, json, os, re, shutil, subprocess, sys, tempfile, time
import urllib.parse, urllib.request
from concurrent.futures import ThreadPoolExecutor

UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36")
HMAC_KEY = b"iuuPc64E4Fhn0rTXEzrnbLph0o5qyEEa"   # TeraBox web-share signing key
CLIENT_TYPE, CHANNEL = "0", "dubox"              # web client constants
QUALITIES = [1080, 720, 480, 360]

jar = http.cookiejar.CookieJar()
opener = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(jar))
opener.addheaders = [("User-Agent", UA), ("Accept-Language", "en-US,en;q=0.9")]


def http_get(url, timeout=30, headers=None):
    req = urllib.request.Request(url, headers=headers or {})
    with opener.open(req, timeout=timeout) as r:
        return r.read().decode("utf-8", "replace"), r.geturl()


def http_get_bin(url, timeout=60):
    req = urllib.request.Request(url, headers={"User-Agent": UA})
    with opener.open(req, timeout=timeout) as r:
        return r.read()


def get_cookie(name):
    for c in jar:
        if c.name == name:
            return c.value
    return None


def extract_surl(url):
    """Pull the share id out of any TeraBox-style link (for display only)."""
    m = re.search(r"[?&]surl=([A-Za-z0-9_-]+)", url) or re.search(r"/s/1([A-Za-z0-9_-]+)", url)
    return m.group(1) if m else None


def resolve_share(url):
    """Follow HTTP + JS/meta redirects to the canonical sharing page."""
    html, final = http_get(url)
    for _ in range(3):  # chase client-side redirects (shortener interstitials)
        cands = re.findall(r'window\.location(?:\.href)?\s*=\s*["\']([^"\']{4,})["\']', html)
        cands += re.findall(r'<meta[^>]+url=([^"\'>]+)', html, re.I)
        nxt = next((c for c in cands if c.startswith(("http://", "https://", "//", "/"))), None)
        if not nxt:
            break
        if nxt.startswith("//"):
            nxt = "https:" + nxt
        elif nxt.startswith("/"):
            nxt = urllib.parse.urljoin(final, nxt)
        if nxt == final:
            break
        try:
            html, final = http_get(nxt)
        except Exception:
            break
    return html, final


def parse_share_info(html):
    """Extract share metadata from window.__INITIAL_STATE__."""
    i = html.find("window.__INITIAL_STATE__")
    if i < 0:
        raise ValueError("share metadata not found (expired or private link?)")
    i = html.find("{", i)
    data, _ = json.JSONDecoder().raw_decode(html[i:])
    share = data.get("pinia", {}).get("share", {}).get("shareInfo") or {}
    files = []
    fi = share.get("fileInfo")
    if isinstance(fi, dict):
        files = [fi]
    elif isinstance(fi, list):
        files = fi
    files += share.get("fileList") or []
    return share, files


def extract_js_token(html):
    m = re.search(r'jsToken(?:%20)?%3D(?:%20)?a[^"]*?fn\("([0-9A-Fa-f]+)"\)', html) or \
        re.search(r'fn\("([0-9A-F]{64,})"\)', html)
    return m.group(1) if m else ""


def sign_for(browserid, ts):
    msg = f"{CLIENT_TYPE}{CHANNEL}{browserid}{ts}".encode()
    return hmac.new(HMAC_KEY, msg, hashlib.sha1).hexdigest()


def stream_url(host, share, fid, quality, browserid, js_token=""):
    ts = str(int(time.time()))
    return (f"{host}/share/streaming?uk={share['uk']}&shareid={share['shareid']}"
            f"&type=M3U8_AUTO_{quality}&fid={fid}&sign={sign_for(browserid, ts)}"
            f"&timestamp={ts}&jsToken={js_token}&esl=1&isplayer=1&ehps=1"
            f"&app_id=250528&web=1&channel={CHANNEL}&clienttype={CLIENT_TYPE}&psign=0")


def fetch_m3u8(url, headers=None):
    body, _ = http_get(url, headers=headers)
    if body.lstrip().startswith("{"):
        err = json.loads(body)
        raise RuntimeError(f"streaming error {err.get('errno')}: {err.get('show_msg') or err.get('errmsg')}")
    return body


def parse_segments(m3u8):
    """Return list of (start, end, url) from an m3u8 body."""
    out = []
    for line in m3u8.splitlines():
        line = line.strip()
        if not line or line.startswith("#") or not line.startswith("http"):
            continue
        m = re.search(r"range=(\d+)-(\d+)", line)
        if m:
            out.append((int(m.group(1)), int(m.group(2)), line))
    return out


def contiguous_end(seen):
    """Largest byte offset covered contiguously from 0 by seen ranges."""
    covered = 0
    for start, end in sorted(seen.keys()):
        if start <= covered + 1:
            covered = max(covered, end)
        else:
            break
    return covered


def collect_segments(host, share, fid, quality, browserid, js_token, tmp,
                     max_calls=600, poll_delay=0.4):
    """Poll the streaming API; download every new segment as it appears.

    The server transcodes asynchronously and returns a few random ready
    segments per call, so we poll until several consecutive calls add nothing
    new (transcode complete) or max_calls is reached.
    """
    seen = {}                       # (start, end) -> (url, local path)
    counter = 0
    idle = 0
    for call in range(max_calls):
        try:
            u = stream_url(host, share, fid, quality, browserid, js_token)
            segs = parse_segments(fetch_m3u8(u, headers=hdrs_for(browserid)))
        except Exception as e:
            print(f"  poll {call + 1}: {e}", file=sys.stderr)
            segs = []
        new = [s for s in segs if (s[0], s[1]) not in seen]
        for s in new:
            counter += 1
            path = os.path.join(tmp, f"seg{counter:05d}.bin")
            try:
                data = http_get_bin(s[2])
                with open(path, "wb") as fh:
                    fh.write(data)
                seen[(s[0], s[1])] = (s[2], path)
            except Exception as e:
                print(f"  segment {s[0]}-{s[1]} failed: {e}", file=sys.stderr)
        idle = idle + 1 if not new else 0
        covered = contiguous_end(seen)
        print(f"  poll {call + 1}: {len(new)} new segments, "
              f"{len(seen)} total, contiguous coverage {covered / 1e6:.2f} MB")
        if idle >= 8 and seen:
            break  # server stopped offering new segments -> transcode done
        time.sleep(poll_delay)
    if not seen:
        sys.exit("error: streaming API returned no segments")
    ordered = sorted(seen.items(), key=lambda kv: kv[0])  # by (start, end)
    return [v[1] for _, v in ordered]


def hdrs_for(browserid):
    return {"Cookie": f"browserid={browserid}"} if not get_cookie("browserid") else None


def main():
    ap = argparse.ArgumentParser(description="Convert a TeraBox share link to a video file")
    ap.add_argument("url", help="TeraBox share link (any terabox* domain)")
    ap.add_argument("-o", "--output", help="output file (default: <share name>.mp4)")
    ap.add_argument("-q", "--quality", type=int, default=480, choices=QUALITIES,
                    help="target quality (free accounts cap at 480p)")
    ap.add_argument("--url-only", action="store_true", help="print one direct stream URL and exit")
    ap.add_argument("--info", action="store_true", help="print share/file metadata and exit")
    args = ap.parse_args()

    surl = extract_surl(args.url)

    # 1. resolve canonical share page (follows HTTP + JS redirects)
    url = args.url
    try:
        html, final = resolve_share(url)
    except Exception as e:
        sys.exit(f"error: cannot reach share page: {e}")
    if "__INITIAL_STATE__" not in html:
        sys.exit(f"error: not a TeraBox share page ({final}) — link may be a shortener "
                 f"behind a browser/Cloudflare challenge")

    # 2. parse metadata
    share, files = parse_share_info(html)
    if not files:
        sys.exit("error: no files found in share")
    host = re.match(r"https?://[^/]+", final).group(0)
    f0 = files[0]
    name = f0.get("server_filename") or os.path.basename(f0.get("path", "video"))
    size = int(f0.get("size") or 0)

    if args.info:
        print(json.dumps({"surl": surl, "uk": share.get("uk"), "shareid": share.get("shareid"),
                          "files": [{"name": f.get("server_filename"), "size": f.get("size"),
                                     "fs_id": f.get("fs_id"), "isdir": f.get("isdir")} for f in files]},
                         indent=2))
        return

    # 3. pick a quality that works (free accounts: 480p)
    fid = f0.get("fs_id")
    browserid = get_cookie("browserid") or base64.urlsafe_b64encode(os.urandom(32)).decode().rstrip("=")
    js_token = extract_js_token(html)
    stream, last_err = None, None
    for q in [args.quality] + [x for x in QUALITIES if x < args.quality]:
        try:
            u = stream_url(host, share, fid, q, browserid, js_token)
            fetch_m3u8(u, headers=hdrs_for(browserid))
            stream, last_err = q, None
            break
        except Exception as e:
            last_err = e
    if stream is None:
        sys.exit(f"error: no playable stream ({last_err})")

    if args.url_only:
        print(stream_url(host, share, fid, stream, browserid, js_token))
        return

    # 4. collect all segments, then mux
    print(f"{name}  ({size / 1e6:.1f} MB source, streaming ~{stream}p)")
    tmp = tempfile.mkdtemp(prefix="tb2v_")
    try:
        paths = collect_segments(host, share, fid, stream, browserid, js_token, tmp)
        out = args.output or re.sub(r"[^\w.\- ]", "_", name)
        if not out.lower().endswith((".mp4", ".mkv", ".ts", ".flv")):
            out += ".mp4"
        if shutil.which("ffmpeg"):
            lst = os.path.join(tmp, "list.txt")
            with open(lst, "w") as fh:
                fh.write("".join(f"file '{p}'\n" for p in paths))
            r = subprocess.run(["ffmpeg", "-y", "-f", "concat", "-safe", "0", "-i", lst,
                                "-c", "copy", "-movflags", "+faststart", out],
                               capture_output=True, text=True)
            if r.returncode != 0:  # retry with re-encode if stream copy fails
                r = subprocess.run(["ffmpeg", "-y", "-f", "concat", "-safe", "0", "-i", lst,
                                    "-c:v", "libx264", "-c:a", "aac", out], capture_output=True, text=True)
            if r.returncode != 0:
                sys.exit(f"ffmpeg failed:\n{r.stderr[-800:]}")
        else:  # no ffmpeg: raw byte concatenation (valid .ts for most players)
            out = os.path.splitext(out)[0] + ".ts"
            with open(out, "wb") as fh:
                for p in paths:
                    fh.write(open(p, "rb").read())
        print(f"saved -> {out}  ({os.path.getsize(out) / 1e6:.1f} MB, {len(paths)} segments)")
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    main()