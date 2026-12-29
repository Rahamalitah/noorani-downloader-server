#!/usr/bin/env python3
"""Noorani Downloader backend: yt-dlp + ffmpeg server-side extraction/conversion.
Thin Android client calls /api/info and /api/download; all heavy work here.
Stdlib only (no Flask) so free hosting stays simple."""
import json, os, re, subprocess, sys, tempfile, threading, urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

PORT = int(os.environ.get("PORT", "7860"))
YTDLP = os.environ.get("YTDLP", "yt-dlp")
YT_CLIENT_SETS = [[],  # default: full qualities, sizes, audio tracks
                  ["--extractor-args", "youtube:player_client=tv_embedded"],
                  ["--extractor-args", "youtube:player_client=android_vr"],
                  ["--extractor-args", "youtube:player_client=ios,mweb,web_safari"]]
YT_ARGS = []  # kept for non-YouTube calls; see run_ytdlp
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

def run_ytdlp(args, url, timeout=120):
    """yt-dlp with YouTube client fallback. args excludes the URL.
    A client set that yields only storyboard/360p is not accepted for
    info calls when a later set may give full qualities."""
    if "youtube" not in url and "youtu.be" not in url:
        return run([YTDLP] + args + [url], timeout)
    last = None
    for clients in YT_CLIENT_SETS:
        p = run([YTDLP] + clients + args + [url], timeout)
        last = p
        if p.returncode != 0:
            continue
        if "-J" in args:
            try:
                d = json.loads(p.stdout)
                fmts = (d.get("entries") or [d])[0].get("formats") or []
                heights = [f.get("height") or 0 for f in fmts
                           if f.get("vcodec") not in (None, "none")]
                if heights and max(heights) <= 360 and clients is not YT_CLIENT_SETS[-1]:
                    continue  # limited client; try next for full qualities
            except Exception:
                pass
        return p
    return last

def probe_size(url):
    """Content-Length of a direct media URL via HEAD, else 1-byte range."""
    import urllib.request
    for method, headers in (("HEAD", {}), ("GET", {"Range": "bytes=0-0"})):
        try:
            req = urllib.request.Request(url, method=method,
                headers=dict({"User-Agent": "Mozilla/5.0"}, **headers))
            with urllib.request.urlopen(req, timeout=15) as r:
                cr = r.headers.get("Content-Range") or ""
                if "/" in cr and cr.rsplit("/", 1)[1].isdigit():
                    return int(cr.rsplit("/", 1)[1])
                cl = r.headers.get("Content-Length")
                if cl and cl.isdigit() and int(cl) > 1:
                    return int(cl)
        except Exception:
            pass
    return 0

def est_size(f, dur):
    """Bytes for a yt-dlp format: exact, approx, bitrate*duration, probe."""
    size = f.get("filesize") or f.get("filesize_approx") or 0
    if size:
        return int(size)
    br = f.get("tbr") or ((f.get("vbr") or 0) + (f.get("abr") or 0))  # kbps
    if br and dur:
        return int(br * 1000 / 8 * dur)
    if (f.get("protocol") or "").startswith("http") and f.get("url"):
        return probe_size(f["url"])
    return 0

def heuristic_video_size(height, dur):
    """Last-resort ~MB so a resolution never shows without a size."""
    if not dur:
        return 0
    kbps = {144: 200, 240: 400, 360: 700, 480: 1100, 720: 2200,
            1080: 4200, 1440: 8000, 2160: 16000}
    best = min(kbps, key=lambda k: abs(k - (height or 360)))
    return int(kbps[best] * 1000 / 8 * dur)

def streams(path):
    """(has_video, has_audio, duration) via ffprobe."""
    p = run(["ffprobe", "-v", "quiet", "-show_entries",
             "stream=codec_type", "-show_entries", "format=duration",
             "-of", "json", path], 60)
    try:
        d = json.loads(p.stdout)
        types = [st.get("codec_type") for st in d.get("streams") or []]
        return "video" in types, "audio" in types, float(d.get("format", {}).get("duration") or 0)
    except Exception:
        return False, False, 0


def threads_info(url):
    import urllib.request
    embed = url.split("?")[0].rstrip("/") + "/embed"
    req = urllib.request.Request(embed, headers={"User-Agent": "Mozilla/5.0"})
    html = urllib.request.urlopen(req, timeout=30).read().decode("utf-8", "ignore")
    m = re.search(r'property="og:video(?::url)?" content="([^"]+)"', html) or \
        re.search(r'"video_versions":\[{"type":\d+,"url":"([^"]+)"', html) or \
        re.search(r'(https:[^"\\ ]+\.mp4[^"\\ ]*)', html.replace("\\/", "/"))
    if not m:
        return {"ok": False, "error": "No video found in this Threads post."}
    vurl = m.group(1).replace("\\u0026", "&").replace("&amp;", "&").replace("\\/", "/")
    t = re.search(r'property="og:title" content="([^"]*)"', html)
    vsize = probe_size(vurl)
    return {"ok": True, "title": (t.group(1) if t else "Threads video"),
            "platform": "Threads", "sourceUrl": url, "thumb": "", "duration": 0,
            "formats": [
                {"kind": "audio", "label": "MP3 HD Audio", "ext": "mp3",
                 "size": int(vsize * 0.12), "approx": True,
                 "url": dl_url(url, "audio-hd")},
                {"kind": "audio", "label": "MP3 Normal Audio", "ext": "mp3",
                 "size": int(vsize * 0.06), "approx": True,
                 "url": dl_url(url, "audio-normal")},
                {"kind": "video", "label": "720p", "height": 720, "ext": "mp4",
                 "size": vsize, "approx": True, "url": dl_url(url, "video-720")}]}

def info(url):
    if "threads." in url:
        try:
            return threads_info(url)
        except Exception as e:
            return {"ok": False, "error": "Threads post could not be read."}
    # Playlist: flat list first
    p = run_ytdlp(["-J", "--flat-playlist", "--no-warnings"], url, 90)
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
    p = run_ytdlp(["-J", "--no-playlist", "--no-warnings"], url, 120)
    if p.returncode != 0:
        err = (p.stderr or "Could not read this link.").strip().splitlines()
        return {"ok": False, "error": err[-1][:300] if err else "Could not read this link."}
    d = json.loads(p.stdout)
    if d.get("entries"):
        d = d["entries"][0]
    dur = d.get("duration") or 0
    if not dur:
        for f in d.get("formats") or []:
            dur = max(dur, f.get("duration") or 0)
    if not dur:
        # e.g. Instagram DASH: derive duration from probed size / bitrate
        for f in d.get("formats") or []:
            br = f.get("tbr") or ((f.get("vbr") or 0) + (f.get("abr") or 0))
            if br and (f.get("protocol") or "").startswith("http") and f.get("url"):
                size = probe_size(f["url"])
                if size:
                    dur = size * 8 / (br * 1000)
                    break
    formats = []
    # Audio first (app also sorts): MP3 HD / Normal, sizes estimated from duration
    formats.append({"kind": "audio", "label": "MP3 HD Audio", "ext": "mp3",
                    "size": int(dur * 192000 / 8) if dur else 0, "approx": True,
                    "url": dl_url(url, "audio-hd")})
    formats.append({"kind": "audio", "label": "MP3 Normal Audio", "ext": "mp3",
                    "size": int(dur * 96000 / 8) if dur else 0, "approx": True,
                    "url": dl_url(url, "audio-normal")})
    # Video heights, highest first down to 144
    # Best separate audio size, added to video-only (DASH) formats so the
    # shown MB matches the final file (video + audio), not video alone.
    audio_size = 0
    for f in d.get("formats") or []:
        if f.get("acodec") not in (None, "none") and f.get("vcodec") in (None, "none"):
            audio_size = max(audio_size, est_size(f, dur))
    if dur:
        # Final file audio is AAC 128k after conversion, whatever the source.
        audio_size = min(audio_size or int(dur * 128000 / 8), int(dur * 128000 / 8))
    heights = {}
    for f in d.get("formats") or []:
        h = f.get("height")
        if h and f.get("vcodec") not in (None, "none"):
            size = est_size(f, dur)
            if f.get("acodec") in (None, "none"):
                size += audio_size  # silent DASH copy + audio we mux in
            # Prefer copies with a real filesize over HLS bitrate guesses
            # (YouTube HLS tbr is inflated several times over).
            score = (1 if (f.get("filesize") or f.get("filesize_approx")) else 0,
                     1 if (f.get("protocol") or "").startswith("http") else 0, size)
            if h not in heights or score > heights[h][0]:
                heights[h] = (score, size)
    heights = {h: v[1] for h, v in heights.items()}
    for h in sorted(heights, reverse=True):
        if h < 144:
            continue
        size = heights[h] or heuristic_video_size(h, dur)
        formats.append({"kind": "video", "label": f"{h}p", "height": h, "ext": "mp4",
                        "size": int(size * 1.05), "approx": True,
                        "url": dl_url(url, f"video-{h}")})
    if not any(f["kind"] == "video" for f in formats):
        # Photo post: best thumbnail/original image
        thumbs = d.get("thumbnails") or []
        if thumbs:
            t = max(thumbs, key=lambda x: (x.get("width") or 0))
            formats.append({"kind": "photo", "label": "Photo", "ext": "jpg",
                            "size": probe_size(t.get("url") or ""),
                            "approx": True, "url": t.get("url") or ""})
    return {"ok": bool(formats), "title": d.get("title") or "Video",
            "author": d.get("uploader") or d.get("channel") or "",
            "duration": dur, "thumb": d.get("thumbnail") or "",
            "platform": platform_of(url), "sourceUrl": url, "formats": formats,
            "error": "" if formats else "No download found for this link."}

def dl_url(url, fmt):
    q = urllib.parse.urlencode({"url": url, "format": fmt})
    return f"/api/download?{q}"

def convert_video(src, path, audio_src=None, silent=False):
    """Re-encode to H264 (no B-frames) + AAC-LC. Audio is mandatory:
    from src, else from audio_src, else a silent AAC track (source truly
    has no audio) so the file still plays everywhere."""
    cmd = ["ffmpeg", "-y", "-i", src]
    if audio_src:
        cmd += ["-i", audio_src, "-map", "0:v:0", "-map", "1:a:0", "-shortest"]
    elif silent:
        cmd += ["-f", "lavfi", "-i", "anullsrc=channel_layout=stereo:sample_rate=48000",
                "-map", "0:v:0", "-map", "1:a:0", "-shortest"]
    else:
        cmd += ["-map", "0:v:0", "-map", "0:a:0"]
    cmd += ["-vf", "scale=trunc(iw/2)*2:trunc(ih/2)*2,setsar=1,fps=30",
            "-c:v", "libx264", "-profile:v", "main", "-level", "4.0",
            "-preset", "veryfast", "-crf", "23",
            "-bf", "0", "-pix_fmt", "yuv420p",
            "-c:a", "aac", "-profile:a", "aac_low", "-b:a", "128k",
            "-ar", "48000", "-ac", "2",
            "-movflags", "+faststart", path]
    return run(cmd, 900)

def download(url, fmt, outdir):
    """Returns (filepath, mime). Server converts to H264+AAC-LC mp4 / mp3.
    A video is never served silent: if the picked copy has no audio track,
    the best audio is fetched separately and muxed in."""
    base = os.path.join(outdir, "out")
    src_url = url
    if "threads." in url:
        import urllib.request
        embed = url.split("?")[0].rstrip("/") + "/embed"
        req = urllib.request.Request(embed, headers={"User-Agent": "Mozilla/5.0"})
        html = urllib.request.urlopen(req, timeout=30).read().decode("utf-8", "ignore")
        m = re.search(r'property="og:video(?::url)?" content="([^"]+)"', html) or \
            re.search(r'"video_versions":\[{"type":\d+,"url":"([^"]+)"', html) or \
            re.search(r'(https:[^"\\ ]+\.mp4[^"\\ ]*)', html.replace("\\/", "/"))
        if not m:
            raise RuntimeError("No video found in this Threads post.")
        src_url = m.group(1).replace("\\u0026", "&").replace("&amp;", "&").replace("\\/", "/")
    if fmt.startswith("audio"):
        br = "192" if fmt == "audio-hd" else "96"
        p = run_ytdlp(["--no-playlist", "--no-warnings", "-x", "--audio-format", "mp3",
               "--audio-quality", br + "K", "-o", base + ".%(ext)s"], src_url, 900)
        path = base + ".mp3"
        if p.returncode != 0 or not os.path.exists(path) or os.path.getsize(path) < 10000:
            raise RuntimeError((p.stderr or "audio download failed").strip().splitlines()[-1][:300])
        return path, "audio/mpeg"
    h = int(fmt.split("-")[1])
    # Exact height first, always with best audio merged; combined copy next.
    p = run_ytdlp(["--no-playlist", "--no-warnings",
           "-f", f"bv[height={h}]+ba/bv[height<={h}]+ba/b[height<={h}]/bv+ba/b",
           "--merge-output-format", "mkv",
           "-o", base + ".%(ext)s"], src_url, 900)
    src = None
    for fn in sorted(os.listdir(outdir)):
        if fn.startswith("out.") and not fn.endswith(".part"):
            src = os.path.join(outdir, fn)
    if p.returncode != 0 or not src or os.path.getsize(src) < 10000:
        raise RuntimeError((p.stderr or "download failed").strip().splitlines()[-1][:300])
    has_v, has_a, _ = streams(src)
    if not has_v:
        raise RuntimeError("downloaded file has no video track")
    path = os.path.join(outdir, "final.mp4")
    if has_a:
        conv = convert_video(src, path)
    else:
        # Picked copy is video-only: fetch best audio separately and mux.
        abase = os.path.join(outdir, "aud")
        ap = run_ytdlp(["--no-playlist", "--no-warnings",
                  "-f", "ba/b", "-o", abase + ".%(ext)s"], src_url, 600)
        aud = None
        for fn in sorted(os.listdir(outdir)):
            if fn.startswith("aud.") and not fn.endswith(".part"):
                aud = os.path.join(outdir, fn)
        if aud and streams(aud)[1]:
            conv = convert_video(src, path, audio_src=aud)
        else:
            # Source truly has no audio anywhere: silent AAC track so the
            # file plays in gallery/Files by Google instead of failing.
            conv = convert_video(src, path, silent=True)
    if conv.returncode != 0 or not os.path.exists(path):
        raise RuntimeError("conversion failed: " + (conv.stderr or "")[-200:])
    has_v, has_a, _ = streams(path)
    if not (has_v and has_a) or os.path.getsize(path) < 10000:
        raise RuntimeError("converted file is missing video or audio")
    return path, "video/mp4"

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
            return self.send_json({"ok": True, "service": "Noorani Downloader", "version": "5.2"})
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
