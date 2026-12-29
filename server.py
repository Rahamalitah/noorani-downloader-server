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
                  ["--extractor-args", "youtube:player_client=ios"],
                  ["--extractor-args", "youtube:player_client=mweb"],
                  ["--extractor-args", "youtube:player_client=web_safari"],
                  ["--extractor-args", "youtube:player_client=tv"],
                  ["--extractor-args", "youtube:player_client=android"]]
YT_ARGS = []  # kept for non-YouTube calls; see run_ytdlp
API_KEY = os.environ.get("API_KEY", "")
LOCK = threading.Semaphore(1)  # 512MB free tier: ONE conversion at a time (1920p OOM)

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


def probe(path):
    p = run(["ffprobe", "-v", "quiet", "-show_entries",
             "stream=codec_type,codec_name,width,height,has_b_frames",
             "-of", "json", path], 60)
    try:
        return json.loads(p.stdout).get("streams") or []
    except Exception:
        return []

def mean_volume(path):
    """dB mean volume; -91 = digital silence (silent-track fallback)."""
    p = run(["ffmpeg", "-i", path, "-map", "0:a:0", "-af", "volumedetect",
             "-f", "null", "-"], 300)
    m = re.search(r"mean_volume:\s*(-?[\d.]+) dB", p.stderr or "")
    return float(m.group(1)) if m else -91.0


_VERSIONS = {}
def yt_version():
    if "yt" not in _VERSIONS:
        try:
            _VERSIONS["yt"] = run([YTDLP, "--version"], 30).stdout.strip()
        except Exception:
            _VERSIONS["yt"] = "unknown"
    return _VERSIONS["yt"]

def ff_version():
    if "ff" not in _VERSIONS:
        try:
            _VERSIONS["ff"] = run(["ffmpeg", "-version"], 30).stdout.splitlines()[0]
        except Exception:
            _VERSIONS["ff"] = "unknown"
    return _VERSIONS["ff"]

def direct_download(fmt, dest):
    """Download a format's direct CDN URL ourselves (yt-dlp merge bypass).
    Railway-only Instagram silence: yt-dlp download/merge path produced a
    video-only file there while local worked; direct CDN fetch + our own
    ffmpeg mux removes that whole failure class."""
    import urllib.request
    headers = dict(fmt.get("http_headers") or {})
    headers.setdefault("User-Agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                       "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120 Safari/537.36")
    headers.setdefault("Referer", "https://www.instagram.com/")
    # Instagram CDN sometimes refuses a plain full GET from datacenter IPs
    # but serves byte ranges; fetch in 1MB ranges, fall back to plain GET.
    total = 0
    with open(dest, "wb") as fh:
        start = 0
        while True:
            h2 = dict(headers); h2["Range"] = f"bytes={start}-{start+1048575}"
            req = urllib.request.Request(fmt["url"], headers=h2)
            try:
                with urllib.request.urlopen(req, timeout=120) as r:
                    data = r.read(); status = r.status
            except Exception as e:
                if start == 0:
                    req = urllib.request.Request(fmt["url"], headers=headers)
                    with urllib.request.urlopen(req, timeout=120) as r:
                        data = r.read(); status = r.status
                    fh.write(data); total = len(data); break
                raise RuntimeError(f"range {start} failed after {total} bytes: {e}")
            if not data:
                break
            fh.write(data); total += len(data)
            if status != 206 or len(data) < 1048576:
                break
            start += len(data)
    if total < 10000:
        raise RuntimeError(f"direct CDN gave only {total} bytes")
    return dest

def instagram_formats(url):
    p = run([YTDLP, "-J", "--no-playlist", "--no-warnings", url], 120)
    if p.returncode != 0:
        raise RuntimeError("Instagram read failed: " +
                           (p.stderr or "").strip().splitlines()[-1][:200])
    d = json.loads(p.stdout)
    if d.get("entries"):
        d = d["entries"][0]
    return [f for f in (d.get("formats") or [])
            if (f.get("protocol") or "").startswith("http") and f.get("url")]

def instagram_heavy(url, fmt, outdir, log):
    """Heavy Instagram methods (last try): instaloader GraphQL + Googlebot
    page scrape. Both return combined H264+AAC copy with audible audio
    locally (-16.3 dB) where yt-dlp/Railway gave silent video-only."""
    import urllib.request
    m=re.search(r"instagram\.com/(?:reel|p|tv)/([A-Za-z0-9_-]+)", url)
    if not m: return None
    code=m.group(1); candidates=[]
    try:
        import instaloader
        L=instaloader.Instaloader(download_pictures=False, download_videos=False, quiet=True)
        post=instaloader.Post.from_shortcode(L.context, code)
        if post.is_video and post.video_url: candidates.append(("instaloader", post.video_url))
        # carousel sidecar videos
        try:
            for node in post.get_sidecar_nodes():
                if node.is_video and node.video_url: candidates.append(("instaloader-sidecar", node.video_url))
        except Exception: pass
    except Exception as e: log.append(f"ig instaloader: {e}")
    try:
        req=urllib.request.Request(f"https://www.instagram.com/reel/{code}/",
            headers={"User-Agent":"Mozilla/5.0 (compatible; Googlebot/2.1; +http://www.google.com/bot.html)"})
        html=urllib.request.urlopen(req,timeout=30).read().decode("utf-8","ignore").replace("\\/","/").replace("&amp;","&")
        for u in re.findall(r'https://[^"\ ]+\.mp4[^"\ ]*', html):
            candidates.append(("googlebot-page", u))
    except Exception as e: log.append(f"ig googlebot: {e}")
    seen=set()
    for name, vurl in candidates:
        if vurl in seen: continue
        seen.add(vurl)
        try:
            src=direct_download({"url":vurl,"http_headers":{"User-Agent":"Mozilla/5.0"}}, os.path.join(outdir,"igheavy.bin"))
            has_v,has_a,_=streams(src)
            log.append(f"ig {name}: v={has_v} a={has_a} vol={mean_volume(src) if has_a else 'none'}")
            if not has_a or mean_volume(src)<=-80: continue
            if fmt.startswith("audio"):
                br="192" if fmt=="audio-hd" else "96"
                out=os.path.join(outdir,"out.mp3")
                conv=run(["ffmpeg","-y","-i",src,"-map","0:a:0","-vn","-c:a","libmp3lame","-b:a",br+"k",out],600)
                if conv.returncode==0 and os.path.getsize(out)>=10000 and mean_volume(out)>-80:
                    return out,"audio/mpeg"
            elif has_v:
                path=os.path.join(outdir,"final.mp4")
                conv=convert_video(src,path)
                if conv.returncode==0 and os.path.exists(path):
                    hv,ha,_=streams(path)
                    if hv and ha and mean_volume(path)>-80: return path,"video/mp4"
        except Exception as e: log.append(f"ig {name}: {e}")
    return None


def instagram_download(url, fmt, outdir, log):
    """Instagram via direct CDN URLs from yt-dlp JSON (GraphQL extraction),
    muxed by our ffmpeg. Combined progressive copies (unknown height/codec,
    H264+HE-AAC) and DASH video+audio are both tried. Never silent."""
    fmts = instagram_formats(url)
    log.append("ig formats: " + ",".join(
        f"{f.get('format_id')}:{f.get('height')}:{f.get('vcodec')}/{f.get('acodec')}"
        for f in fmts))
    path = os.path.join(outdir, "final.mp4")

    def audible_video(pth):
        has_v, has_a, _ = streams(pth)
        return has_v and has_a and mean_volume(pth) > -80

    if fmt.startswith("audio"):
        br = "192" if fmt == "audio-hd" else "96"
        out = os.path.join(outdir, "out.mp3")
        audios = [f for f in fmts if f.get("acodec") not in (None, "none")
                  and f.get("vcodec") in (None, "none")]
        combined = [f for f in fmts if f.get("vcodec") is None and f.get("acodec") is None]
        for i, f in enumerate(audios + combined):
            try:
                src = direct_download(f, os.path.join(outdir, f"iga{i}.bin"))
                if not src or not streams(src)[1]:
                    log.append(f"ig audio {f.get('format_id')}: no audio stream")
                    continue
                conv = run(["ffmpeg", "-y", "-i", src, "-map", "0:a:0", "-vn",
                            "-c:a", "libmp3lame", "-b:a", br + "k", out], 600)
                if conv.returncode == 0 and os.path.exists(out) \
                        and os.path.getsize(out) >= 10000 and mean_volume(out) > -80:
                    return out, "audio/mpeg"
                log.append(f"ig audio {f.get('format_id')}: convert/volume fail")
            except Exception as e:
                log.append(f"ig audio {f.get('format_id')}: {e}")
        return None

    h = int(fmt.split("-")[1])
    videos = [f for f in fmts if f.get("height") and f.get("vcodec") not in (None, "none")]
    audios = [f for f in fmts if f.get("acodec") not in (None, "none")
              and f.get("vcodec") in (None, "none")]
    combined = [f for f in fmts if f.get("vcodec") is None and f.get("acodec") is None]
    # de-dupe combined (same URL repeated as formats 1/2/3)
    seen, comb = set(), []
    for f in combined:
        if f["url"] not in seen:
            seen.add(f["url"]); comb.append(f)
    # 1) DASH exact/nearest height video + separate audio, direct CDN
    vids = sorted([f for f in videos if f["height"] <= h] or videos,
                  key=lambda f: (f["height"], f.get("tbr") or 0), reverse=True)
    for vf in vids[:2]:
        for af in audios[:1]:
            try:
                v = direct_download(vf, os.path.join(outdir, "igv.bin"))
                a = direct_download(af, os.path.join(outdir, "iga.bin"))
                if v and a and streams(v)[0] and streams(a)[1]:
                    conv = convert_video(v, path, audio_src=a)
                    if conv.returncode == 0 and os.path.exists(path) and audible_video(path):
                        return path, "video/mp4"
                    log.append(f"ig dash {vf.get('format_id')}+{af.get('format_id')}: "
                               f"convert rc={conv.returncode} vol={mean_volume(path) if os.path.exists(path) else 'none'}")
                else:
                    log.append(f"ig dash {vf.get('format_id')}: v/a stream missing")
            except Exception as e:
                log.append(f"ig dash {vf.get('format_id')}: {e}")
    # 2) Combined progressive copy (has own audio), direct CDN
    for i, f in enumerate(comb):
        try:
            src = direct_download(f, os.path.join(outdir, f"igc{i}.bin"))
            if not src:
                log.append(f"ig combined {f.get('format_id')}: direct empty")
                continue
            has_v, has_a, _ = streams(src)
            log.append(f"ig combined {f.get('format_id')}: v={has_v} a={has_a} "
                       f"vol={mean_volume(src) if has_a else 'none'}")
            if has_v and has_a:
                conv = convert_video(src, path)
                if conv.returncode == 0 and os.path.exists(path) and audible_video(path):
                    return path, "video/mp4"
                log.append(f"ig combined convert rc={conv.returncode}")
            elif has_v and audios:
                a = direct_download(audios[0], os.path.join(outdir, "iga2.bin"))
                if a and streams(a)[1]:
                    conv = convert_video(src, path, audio_src=a)
                    if conv.returncode == 0 and os.path.exists(path) and audible_video(path):
                        return path, "video/mp4"
        except Exception as e:
            log.append(f"ig combined {f.get('format_id')}: {e}")
    # 3) yt-dlp explicit combined format ids (0/1/2 on Railway, where direct
    # CDN fetch of the combined copy fails but yt-dlp itself may succeed)
    for f in comb:
        fid = str(f.get('format_id'))
        try:
            base = os.path.join(outdir, f"igyt{fid}")
            pr = run([YTDLP, "--no-playlist", "--no-warnings", "-f", fid,
                 "-o", base + ".%(ext)s", url], 300)
            if pr.returncode != 0:
                log.append(f"ig ytdlp {fid} rc={pr.returncode}: "
                           + (pr.stderr or "").strip().splitlines()[-1][:160] if (pr.stderr or "").strip() else f"ig ytdlp {fid} rc={pr.returncode}")
            cands = [os.path.join(outdir, fn) for fn in os.listdir(outdir)
                     if fn.startswith(f"igyt{fid}.")]
            if not cands:
                log.append(f"ig ytdlp {fid}: no file produced")
            for src in cands:
                has_v, has_a, _ = streams(src)
                log.append(f"ig ytdlp {fid}: v={has_v} a={has_a} "
                           f"vol={mean_volume(src) if has_a else 'none'}")
                if has_v and has_a:
                    conv = convert_video(src, path)
                    if conv.returncode == 0 and os.path.exists(path) and audible_video(path):
                        return path, "video/mp4"
        except Exception as e:
            log.append(f"ig ytdlp {fid}: {e}")
    return None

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

def convert_video(src, path, audio_src=None):
    """Re-encode to H264 (no B-frames) + AAC-LC. Audio is mandatory and
    must come from src or audio_src; there is NO silent-track fallback."""
    cmd = ["ffmpeg", "-y", "-i", src]
    if audio_src:
        cmd += ["-i", audio_src, "-map", "0:v:0", "-map", "1:a:0", "-shortest"]
    else:
        cmd += ["-map", "0:v:0", "-map", "0:a:0"]
    # Low-memory encode for 512MB hosts: ultrafast + few threads/lookahead
    # on big frames (1080x1920 Facebook OOM-killed veryfast), level 4.2.
    big = False
    for st in probe(src):
        if st.get("codec_type") == "video":
            big = (st.get("width") or 0) * (st.get("height") or 0) > 1280 * 720
    cmd += ["-vf", "scale=trunc(iw/2)*2:trunc(ih/2)*2,setsar=1,fps=30",
            "-c:v", "libx264", "-profile:v", "main", "-level", "4.2",
            "-preset", "ultrafast" if big else "veryfast", "-crf", "23",
            "-x264-params", "threads=2:ref=1:rc-lookahead=10:sync-lookahead=0",
            "-bf", "0", "-pix_fmt", "yuv420p",
            "-af", "aresample=async=1:first_pts=0",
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
    log = []
    if "instagram." in url:
        try:
            got = instagram_heavy(url, fmt, outdir, log) or instagram_download(url, fmt, outdir, log)
            if got:
                return got
        except Exception as e:
            log.append(f"ig direct: {e}")
        print("instagram direct failed: " + " | ".join(log), flush=True)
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
        # Explicit audio format (m4a first): default -x pick can hit YouTube
        # SABR/bot-blocked streams on datacenter IPs; client fallback in
        # run_ytdlp then tries tv_embedded/android_vr/ios/... in turn.
        for sel in ("ba[ext=m4a]/ba/bestaudio", "b[height<=360]/b"):
            for fn in os.listdir(outdir):
                if fn.startswith("out."):
                    os.remove(os.path.join(outdir, fn))
            p = run_ytdlp(["--no-playlist", "--no-warnings", "-f", sel,
                   "-x", "--audio-format", "mp3",
                   "--audio-quality", br + "K", "-o", base + ".%(ext)s"], src_url, 900)
            path = base + ".mp3"
            if p.returncode == 0 and os.path.exists(path) and os.path.getsize(path) >= 10000 \
                    and mean_volume(path) > -80:
                return path, "audio/mpeg"
        # Fallback: audio-only streams can hit YouTube bot-check on
        # datacenter IPs while the 360p video path works. Download that
        # video and extract its audio as MP3.
        vb = os.path.join(outdir, "vid")
        run_ytdlp(["--no-playlist", "--no-warnings",
                   "-f", "bv[height<=360]+ba/b[height<=360]/b[height<=?360]/b",
                   "--merge-output-format", "mkv",
                   "-o", vb + ".%(ext)s"], src_url, 900)
        for fn in sorted(os.listdir(outdir)):
            if fn.startswith("vid.") and not fn.endswith(".part"):
                cand = os.path.join(outdir, fn)
                if streams(cand)[1]:
                    path = base + ".mp3"
                    conv = run(["ffmpeg", "-y", "-i", cand, "-map", "0:a:0",
                                "-vn", "-c:a", "libmp3lame", "-b:a", br + "k",
                                path], 600)
                    if conv.returncode == 0 and os.path.exists(path) \
                            and os.path.getsize(path) >= 10000 \
                            and mean_volume(path) > -80:
                        return path, "audio/mpeg"
        raise RuntimeError(((p.stderr or "audio download failed").strip().splitlines()[-1][:200])
                           + " | " + " | ".join(log[1:] or log)[-300:])
    h = int(fmt.split("-")[1])
    path = os.path.join(outdir, "final.mp4")

    def fetch(selector, name):
        """yt-dlp one selector; return downloaded file or None."""
        b = os.path.join(outdir, name)
        r = run_ytdlp(["--no-playlist", "--no-warnings", "-f", selector,
                       "--merge-output-format", "mkv",
                       "-o", b + ".%(ext)s"], src_url, 900)
        cands = [os.path.join(outdir, fn) for fn in sorted(os.listdir(outdir))
                 if fn.startswith(name + ".") and not fn.endswith(".part")
                 and os.path.getsize(os.path.join(outdir, fn)) >= 10000]
        # Prefer merged file (video+audio), then any video, then anything.
        # Intermediate DASH parts can linger if the merge step failed.
        for c in cands:
            has_v, has_a, _ = streams(c)
            if has_v and has_a:
                return c
        for c in cands:
            if streams(c)[0]:
                return c
        return cands[0] if cands else None

    def try_convert(src, audio_src=None):
        if os.path.exists(path):
            os.remove(path)
        conv = convert_video(src, path, audio_src=audio_src)
        if conv.returncode != 0 or not os.path.exists(path):
            return False
        has_v, has_a, _ = streams(path)
        # Never serve silent: audio track must exist AND be audible.
        return has_v and has_a and mean_volume(path) > -80

    # Strategy 1: exact-height video + best audio merged (normal case).
    src = fetch(f"bv[height={h}]+ba/bv[height<={h}]+ba", "out")
    if src and streams(src)[0] and streams(src)[1] and try_convert(src):
        return path, "video/mp4"
    # Strategy 2: video-only copy + audio fetched separately. Instagram on
    # some IPs returns DASH video with NO audio format in bv+ba; the audio
    # then lives only in the combined copy, so extract from that too.
    vid = src if (src and streams(src)[0]) else fetch(f"bv[height<={h}]/bv", "vid")
    if vid and streams(vid)[0]:
        # Instagram combined copies report unknown height/codecs, so
        # height filters must use <=? (include unknown) and an explicit
        # combined selector is tried before the generic best.
        for sel, name in (("ba/bestaudio", "aud"),
                          ("b[acodec!=none][vcodec!=none]", "comb2"),
                          ("b[height<=?720]/b", "comb")):
            aud = fetch(sel, name)
            if aud and streams(aud)[1] and try_convert(vid, audio_src=aud):
                return path, "video/mp4"
        # Strategy 3: combined copy alone (has its own audio).
        for fn in sorted(os.listdir(outdir)):
            if fn.startswith("comb"):
                comb = os.path.join(outdir, fn)
                if streams(comb)[0] and streams(comb)[1] \
                        and try_convert(comb):
                    return path, "video/mp4"
    # NO silent fallback: a silent file must never be served as Completed.
    raise RuntimeError("download failed: no audible audio found for this "
                       "quality. " + " | ".join(log[1:] or log)[-400:])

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
            return self.send_json({"ok": True, "service": "Noorani Downloader", "version": "5.8", "yt_dlp": yt_version(), "ffmpeg": ff_version()})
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

def update_ytdlp():
    """Docker layer cache can freeze yt-dlp at first-build version while
    extractors (Instagram/YouTube) change; refresh it on each start."""
    try:
        run([sys.executable, "-m", "pip", "install", "--quiet",
             "--no-cache-dir", "-U", "yt-dlp", "instaloader"], 600)
        print("yt-dlp updated", flush=True)
    except Exception as e:
        print(f"yt-dlp update skipped: {e}", flush=True)

if __name__ == "__main__":
    if YTDLP == "yt-dlp" and os.environ.get("UPDATE_YTDLP", "1") != "0":
        threading.Thread(target=update_ytdlp, daemon=True).start()
    print(f"Noorani Downloader server on :{PORT}", flush=True)
    ThreadingHTTPServer(("0.0.0.0", PORT), H).serve_forever()
