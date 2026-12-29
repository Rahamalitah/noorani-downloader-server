#!/usr/bin/env python3
"""Noorani Downloader backend: yt-dlp + ffmpeg server-side extraction/conversion.
Thin Android client calls /api/info and /api/download; all heavy work here.
Stdlib only (no Flask) so free hosting stays simple."""
import json, os, re, subprocess, sys, tempfile, threading, urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

PORT = int(os.environ.get("PORT", "7860"))
YTDLP = os.environ.get("YTDLP", "yt-dlp")
API_KEY = os.environ.get("API_KEY", "")
LOCK = threading.Semaphore(2)  # free tier: max 2 concurrent conversions

PLATFORMS = [
    ("youtube", "YouTube"), ("youtu.be", "YouTube"), ("tiktok", "TikTok"),
    ("instagram", "Instagram"), ("facebook", "Facebook"), ("fb.watch", "Facebook"),
    ("pinterest", "Pinterest"), ("pin.it", "Pinterest"), ("threads", "Threads"),
    ("twitter", "X"), ("x.com", "X"),
]

def platform_of(url):
    u = url.lower()
    for k, v in PLATFORMS:
        if k in u:
            return v
    return "Video"

def run(cmd, timeout=120):
    return subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)

def threads_info(url):
    import urllib.request
    embed = url.split("?")[0].rstrip("/") + "/embed"
    req = urllib.request.Request(embed, headers={"User-Agent": "Mozilla/5.0"})
    html = urllib.request.urlopen(req, timeout=30).read().decode("utf-8", "ignore")
    m = re.search(r'property="og:video(?::url)?" content="([^"]+)"', html) or \
        re.search(r'"video_versions":\[{"type":\d+,"url":"([^"]+)"', html)
    if not m:
        return {"ok": False, "error": "No video found in this Threads post."}
    vurl = m.group(1).replace("\\u0026", "&").replace("&amp;", "&")
    t = re.search(r'property="og:title" content="([^"]*)"', html)
    return {"ok": True, "title": (t.group(1) if t else "Threads video"),
            "platform": "Threads", "sourceUrl": url, "thumb": "", "duration": 0,
            "formats": [
                {"kind": "audio", "label": "MP3 HD Audio", "ext": "mp3", "size": 0,
                 "url": dl_url(url, "audio-hd")},
                {"kind": "audio", "label": "MP3 Normal Audio", "ext": "mp3", "size": 0,
                 "url": dl_url(url, "audio-normal")},
                {"kind": "video", "label": "720p", "height": 720, "ext": "mp4",
                 "size": 0, "url": dl_url(url, "video-720")}]}

def info(url):
    if "threads." in url:
        try:
            return threads_info(url)
        except Exception as e:
            return {"ok": False, "error": "Threads post could not be read."}
    # Playlist: flat list first
    p = run([YTDLP, "-J", "--flat-playlist", "--no-warnings", url], 90)
    if p.returncode == 0:
        try:
            d = json.loads(p.stdout)
            entries = d.get("entries") or []
            if len(entries) > 1 and d.get("_type") == "playlist":
                items = []
                for e in entries[:100]:
                    items.append({"title": e.get("title") or "Video",
                                  "url": e.get("url") or e.get("webpage_url") or "",
                                  "thumb": e.get("thumbnail") or ""})
                return {"ok": True, "title": d.get("title") or "Playlist",
                        "platform": platform_of(url), "sourceUrl": url,
                        "thumb": d.get("thumbnail") or "", "playlist": items, "formats": []}
        except Exception:
            pass
    p = run([YTDLP, "-J", "--no-playlist", "--no-warnings", url], 120)
    if p.returncode != 0:
        err = (p.stderr or "Could not read this link.").strip().splitlines()
        return {"ok": False, "error": err[-1][:300] if err else "Could not read this link."}
    d = json.loads(p.stdout)
    if d.get("entries"):
        d = d["entries"][0]
    dur = d.get("duration") or 0
    formats = []
    # Audio first (app also sorts): MP3 HD / Normal, sizes estimated from duration
    formats.append({"kind": "audio", "label": "MP3 HD Audio", "ext": "mp3",
                    "size": int(dur * 192000 / 8) if dur else 0, "approx": True,
                    "url": dl_url(url, "audio-hd")})
    formats.append({"kind": "audio", "label": "MP3 Normal Audio", "ext": "mp3",
                    "size": int(dur * 96000 / 8) if dur else 0, "approx": True,
                    "url": dl_url(url, "audio-normal")})
    # Video heights, highest first down to 144
    heights = {}
    for f in d.get("formats") or []:
        h = f.get("height")
        if h and f.get("vcodec") not in (None, "none"):
            size = f.get("filesize") or f.get("filesize_approx") or 0
            if h not in heights or size > heights[h]:
                heights[h] = size
    for h in sorted(heights, reverse=True):
        if h < 144:
            continue
        formats.append({"kind": "video", "label": f"{h}p", "height": h, "ext": "mp4",
                        "size": int(heights[h] * 1.05) if heights[h] else 0,
                        "approx": True, "url": dl_url(url, f"video-{h}")})
    if not any(f["kind"] == "video" for f in formats):
        # Photo post: best thumbnail/original image
        thumbs = d.get("thumbnails") or []
        if thumbs:
            t = max(thumbs, key=lambda x: (x.get("width") or 0))
            formats.append({"kind": "photo", "label": "Photo", "ext": "jpg",
                            "size": 0, "url": t.get("url") or ""})
    return {"ok": bool(formats), "title": d.get("title") or "Video",
            "author": d.get("uploader") or d.get("channel") or "",
            "duration": dur, "thumb": d.get("thumbnail") or "",
            "platform": platform_of(url), "sourceUrl": url, "formats": formats,
            "error": "" if formats else "No download found for this link."}

def dl_url(url, fmt):
    q = urllib.parse.urlencode({"url": url, "format": fmt})
    return f"/api/download?{q}"

def download(url, fmt, outdir):
    """Returns (filepath, mime). Server converts to H264+AAC-LC mp4 / mp3."""
    base = os.path.join(outdir, "out")
    if "threads." in url:
        import urllib.request
        embed = url.split("?")[0].rstrip("/") + "/embed"
        req = urllib.request.Request(embed, headers={"User-Agent": "Mozilla/5.0"})
        html = urllib.request.urlopen(req, timeout=30).read().decode("utf-8", "ignore")
        m = re.search(r'property="og:video(?::url)?" content="([^"]+)"', html) or \
            re.search(r'"video_versions":\[{"type":\d+,"url":"([^"]+)"', html)
        if not m:
            raise RuntimeError("No video found in this Threads post.")
        url = m.group(1).replace("\\u0026", "&").replace("&amp;", "&")
    if fmt.startswith("audio"):
        br = "192" if fmt == "audio-hd" else "96"
        cmd = [YTDLP, "--no-playlist", "--no-warnings", "-x", "--audio-format", "mp3",
               "--audio-quality", br + "K", "-o", base + ".%(ext)s", url]
        mime, ext = "audio/mpeg", ".mp3"
    else:
        h = int(fmt.split("-")[1])
        cmd = [YTDLP, "--no-playlist", "--no-warnings",
               "-f", f"bv[height<={h}]+ba/b[height<={h}]/b",
               "--merge-output-format", "mkv",
               "-o", base + ".%(ext)s", url]
        mime, ext = "video/mp4", ".mp4"
    p = run(cmd, 900)
    path = base + ext
    if fmt.startswith("video") and p.returncode == 0:
        src = None
        for fn in os.listdir(outdir):
            if fn.startswith("out.") and os.path.join(outdir, fn) != path:
                src = os.path.join(outdir, fn)
        if src:
            conv = run(["ffmpeg", "-y", "-i", src,
                        "-vf", "scale=trunc(iw/2)*2:trunc(ih/2)*2,setsar=1,fps=30",
                        "-c:v", "libx264", "-profile:v", "main", "-level", "4.0",
                        "-bf", "0", "-pix_fmt", "yuv420p",
                        "-c:a", "aac", "-profile:a", "aac_low", "-b:a", "128k",
                        "-movflags", "+faststart", path], 900)
            if conv.returncode != 0:
                raise RuntimeError("conversion failed")
    if p.returncode != 0 or not os.path.exists(path):
        # fallback: any produced file
        for fn in os.listdir(outdir):
            if fn.startswith("out."):
                path = os.path.join(outdir, fn)
                break
    if not os.path.exists(path) or os.path.getsize(path) < 10000:
        raise RuntimeError((p.stderr or "download failed").strip().splitlines()[-1][:300])
    return path, mime

class H(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def send_json(self, obj, code=200):
        body = json.dumps(obj).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        u = urllib.parse.urlparse(self.path)
        q = urllib.parse.parse_qs(u.query)
        if u.path in ("/", "/health"):
            return self.send_json({"ok": True, "service": "Noorani Downloader", "version": "5.0"})
        if API_KEY and q.get("key", [""])[0] != API_KEY:
            return self.send_json({"ok": False, "error": "unauthorized"}, 401)
        url = q.get("url", [""])[0]
        if not re.match(r"https?://", url):
            return self.send_json({"ok": False, "error": "Invalid link."}, 400)
        try:
            if u.path == "/api/info":
                return self.send_json(info(url))
            if u.path == "/api/download":
                fmt = q.get("format", ["video-720"])[0]
                with LOCK, tempfile.TemporaryDirectory() as td:
                    path, mime = download(url, fmt, td)
                    size = os.path.getsize(path)
                    self.send_response(200)
                    self.send_header("Content-Type", mime)
                    self.send_header("Content-Length", str(size))
                    self.end_headers()
                    with open(path, "rb") as fh:
                        while True:
                            chunk = fh.read(262144)
                            if not chunk:
                                break
                            self.wfile.write(chunk)
                return
        except Exception as e:
            return self.send_json({"ok": False, "error": str(e)[:300]}, 500)
        return self.send_json({"ok": False, "error": "not found"}, 404)

if __name__ == "__main__":
    print(f"Noorani Downloader server on :{PORT}", flush=True)
    ThreadingHTTPServer(("0.0.0.0", PORT), H).serve_forever()
