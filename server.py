#!/usr/bin/env python3
"""Noorani Downloader backend: yt-dlp + ffmpeg server-side extraction/conversion.
Thin Android client calls /api/info and /api/download; all heavy work here.
Stdlib only (no Flask) so free hosting stays simple."""
import copy, hashlib, hmac, json, os, re, select, shutil, subprocess, sys, tempfile, threading, time, urllib.parse, uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

PORT = int(os.environ.get("PORT", "7860"))
YTDLP = os.environ.get("YTDLP", "yt-dlp")
# v7.7 (app v7.6 public release): /api/version announces app 7.6/77,
# download via /api/app-download (counts, redirects to the public
# Drive APK direct-download link so in-app update gets the APK).
# Private counting: POST /api/stats/ping (anonymous install id only,
# returns ok only), GET /api/stats key-protected (admin code SHA-256
# hash only in code; counts never public / never in What's New).
# Announcements: GET /api/announcements public read, POST write and
# delete key-protected with the same admin code hash.
# v7.6.1: report-read hash key (env REPORT_KEY value unknown/lost;
# Muse reads reports with private key, hash only in code).
# v7.6: TikTok quality fix (Raham screenshot 2027-01-02: SaveFrom clear,
# Noorani heavily pixelated). Cause: top TikTok copy is HEVC 720x1280
# 719k total; converting to H264 with preset ultrafast, -bf 0, ref=1,
# tight VBV (maxrate 1.05x) at the HEVC size destroyed detail
# (local SSIM 0.837 vs source). Native H264 copy was also re-encoded
# because remux/verify rejected has_b_frames, though the clear
# SaveFrom/native copy itself has B-frames=2 and plays in gallery.
# Fix: preset veryfast (superfast above 1280 height), B-frames 3,
# maxrate 1.5x/bufsize 3x, rc-lookahead=30 (local SSIM 0.925 same
# size); B-frame rejection removed so native H264+AAC remux-copies
# at source quality; HEVC-source qualities plan 1.35x size in info
# (H264 needs more bitrate than HEVC for same quality; shown size
# is still the exact served size, SSIM 0.952 at 1.35x locally).
# Server-only: no app APK change.
# v7.5: /api/version in-app update (latest app, changelog, Drive APK).
# v7.4: auto crash reports. POST /api/report stores a sanitised
# report (app version/android/model/platform/error only, no personal
# data) in a JSONL file; GET /api/reports?key=REPORT_KEY lists them
# (REPORT_KEY env, falls back to API_KEY; locked if neither set).
# v7.3: TikTok duplicate-quality dedupe + Full HD label.
# v7.2: TikTok 10231 cross_border_violation raw yt-dlp/GitHub text
# reached app (7720273033985789204). TikTok now retries mobile/desktop
# UA + embed/oembed page parse for a stream, then clean region error.
# ALL platforms: clean_error() only, never raw extractor/GitHub text
# (info + download 500 paths). yt-dlp already self-updates on start.
# v7.1: live v7.0 good video regressed: info 63s, only 360p,
# download cut ~0.6MB of 5.0MB x3. Cause: Invidious miss fell to
# Cobalt probe (2x30s) + yt-dlp limited client (360p only), then
# prepare_stream used the yt-dlp pipe-stream, which dies mid-file
# AFTER headers (same cut as TikTok v6.6). Now: YouTube is FILE
# PATH ONLY (download+convert+exact verify before headers, never
# pipe-stream); info tries known-good Invidious directly first
# (no instances.json fetch, no duplicate retry), Cobalt probe is
# one 10s try and only to confirm unavailable, yt-dlp backoff
# 2/5s; range_download retries chunks, honours 200-vs-206, and
# Cobalt tunnel uses it too; alt download tries up to 3 video
# candidates. Clean v7.0 errors kept.
# v7.0: hHz7nC5iH7E bot error screenshot - Invidious 404 unavailable,
# yt-dlp bot error surfaced raw (cookies/github text, unreadable).
# Fallback order now Invidious(retry) -> Cobalt probe -> yt-dlp ->
# Invidious retry; clean errors only, never raw bot/cookies text.
# v6.9: YouTube bot-check live again v6.8 (both test videos, pot:true)
# - Railway IP flagged. Different route: Invidious public instance
# (yt.chocolatemoo53.com, only api=true instance; tested 2026-12-30
# both videos, exact clen sizes, h264+AAC itag140) FIRST for YouTube
# info, yt-dlp/POT as fallback, Cobalt tunnel as download fallback
# (100/day/IP cap, fallback only). Piped dead (same bot wall).
# Alt formats normalised to yt-dlp dict; download range-chunks the
# googlevideo streams (plain GET throttled) then existing convert/
# exact-pad. Alt source uses file path, not yt-dlp pipe stream.
# v6.8: YouTube bot-check intermittent live (v6.4 pass, v6.7 same
# video bot-blocked 3x, pot:true). Cause: info hammered 19 separate
# yt-dlp processes (many non-WebPO/invalid clients) from one datacenter
# IP, deepening the flag. Now: ONE call per round with WebPO client
# combos (web_safari,mweb,tv / web,web_embedded,mweb / tv_simply,...),
# max 3 rounds, backoff between rounds, fresh visitor_data +
# player_skip=webpage,configs on later rounds, POT server restarted
# (new BotGuard session) between rounds, permanent errors (private/
# unavailable) return at once instead of hammering.
# v6.7: TikTok MP3 exact-size live fail (vt.tiktok audio-normal:
# shown 2020096, served 2694864). yt-dlp kept the source 128k MP3
# for both HD/Normal (--audio-quality not honoured on that path),
# the over-target re-encode/pad result was ignored, and a wrong-size
# cached file was served without checking size == target. Now:
# audio is normalised to the promised bitrate (capped by target),
# over-target audio re-encodes at lower factors until it fits or
# errors (never serves wrong size), cache hits must match target
# exactly, and MP3 padding lives inside an ID3v2 tag at the front
# (trailing zero pad inflated ffprobe duration 168s -> 252s).
# v6.6: TikTok stream cut live (vt.tiktok 1024p: CL 5906297,
# got 5718661; audio-normal also short). Stream ABR/CBR encode can
# overshoot the exact target; stream_spec then kills ffmpeg AFTER
# headers, so the app gets a short file. TikTok now uses the file
# path (like Instagram/Threads): download+convert+verify <=target
# and pad exact BEFORE headers. Remaining stream encodes get a
# bigger safety margin (0.95 -> 0.90) for the same reason.
# v6.5: TikTok combined-copy selector + yt-dlp pipe (500 fix).
# v6.4: first-tap download 500 (ZMHfoUe-i1A live): stream pre-read
# failed, file-path fallback also hit a transient block, and the whole
# request returned 500 at 0%; tapping Retry then succeeded. Now the
# download request retries internally (up to 3 attempts, fresh temp
# dir + fresh stream spec each time, remembered YouTube client cleared
# between attempts) BEFORE any headers are sent, so one tap succeeds.
# RAW/planned cache is kept across attempts so the exact shown size
# never changes mid-request. Once headers are sent there is no retry.
# v6.3: v6.2 pot:false live - npm ci built native canvas + all devDeps
# on 512MB slim image and failed silently. Now: npm ci --ignore-scripts
# --omit=dev (canvas is only jsdom-optional; token mints without it),
# typescript alone for tsc, checked return codes, pot diagnostics in
# /health. v6.2: client rotation alone still hit the bot-check live
# (ZMHfoUe-i1A). Different method: bgutil PO-token provider (no user
# cookies) + yt-dlp-ejs JS challenge solver on Node, fetch_pot=always.
# Default/visionos/web_embedded gave full 144-1080p locally with it;
# whichever client opens the video is reused for the download pipe.
YT_COMBOS = ["web_safari,mweb,tv", None,
             "android_vr,web_embedded,ios"]
def yt_set(combo, visitor=""):
    # visitor_data+player_skip tested 2026-12-30: breaks extraction
    # ("No player URL available" / "page needs to be reloaded"), so
    # rounds rotate combos + fresh POT session instead.
    ex = ("youtube:fetch_pot=always" if combo is None else
          f"youtube:player_client={combo};fetch_pot=always")
    return ["--extractor-args", ex, "--extractor-args",
            "youtubepot-bgutilhttp:base_url=http://127.0.0.1:4416"]
YT_CLIENT_SETS = [yt_set(c) for c in YT_COMBOS]
POT_READY = threading.Event()
POT_OK = False
POT_STAGE = "starting"
POT_ERROR = ""
POT_PROC = None
POT_SRV = ""
NODE_BIN = os.environ.get("NODE_BIN", "node")
YT_CLIENT_USED = {}  # url -> client args that opened it
YT_ARGS = []  # kept for non-YouTube calls; see run_ytdlp
API_KEY = os.environ.get("API_KEY", "")
LOCK = threading.Semaphore(1)  # 512MB free tier: ONE conversion at a time (1920p OOM)
# v6.0: stream pre-read + fallback (live YouTube 502 fix). v5.9 speed + exact-size: info/raw-format cache lets download reuse the
# extraction the user just did (no second yt-dlp extraction), and the
# size shown in results is the planned output size: encode targets it
# and a valid MP4 free-box pad makes the served file exactly that size.
INFO_TTL = 900
INFO_CACHE = {}   # url -> (ts, result)
RAW_CACHE = {}    # url -> (ts, yt-dlp dict, planned {format: bytes}, duration)
OUT_DIR = os.path.join(tempfile.gettempdir(), "noorani-out-cache")
OUT_TTL = 1800
REPORT_FILE = os.environ.get("REPORT_FILE",
    os.path.join(tempfile.gettempdir(), "noorani-reports.jsonl"))
REPORT_KEY = os.environ.get("REPORT_KEY", "") or API_KEY
# Muse report-read key: only its SHA-256 hash lives here (this file is
# public on GitHub); the key itself is kept privately by Muse.
REPORT_READ_HASH = "e9138acb93c05aa50c519ff6bba3c7293372b2308a945fdd19dd2f33ba5272c0"
REPORT_LOCK = threading.Lock()
REPORT_RATE = {}  # ip -> [timestamps], simple anti-spam

def _clean_report(d):
    if not isinstance(d, dict):
        return None
    def txt(k, n):
        v = d.get(k, "")
        return str(v)[:n] if v is not None else ""
    err = txt("error", 20000)
    # No personal data: redact emails / long digit runs (phone-like).
    err = re.sub(r"[\w.+-]+@[\w-]+\.[\w.]+", "[email]", err)
    err = re.sub(r"\b\d{10,}\b", "[number]", err)
    plat = txt("platform", 40).lower()
    if plat not in ("youtube","tiktok","instagram","facebook",
                    "pinterest","threads","x","whatsapp","other",""):
        plat = "other"
    return {"ts": int(time.time()),
            "app_version": txt("app_version", 20),
            "android": txt("android", 20),
            "sdk": txt("sdk", 10),
            "manufacturer": txt("manufacturer", 60),
            "model": txt("model", 80),
            "platform": plat,
            "error": err}

def store_report(rep):
    with REPORT_LOCK:
        with open(REPORT_FILE, "a", encoding="utf-8") as f:
            f.write(json.dumps(rep, ensure_ascii=False) + "\n")
        # Keep only the newest 500 reports.
        try:
            if os.path.getsize(REPORT_FILE) > 5_000_000:
                lines = open(REPORT_FILE, encoding="utf-8").readlines()
                with open(REPORT_FILE, "w", encoding="utf-8") as f:
                    f.writelines(lines[-500:])
        except Exception:
            pass

def list_reports(limit=100):
    try:
        lines = open(REPORT_FILE, encoding="utf-8").readlines()
    except Exception:
        return []
    out = []
    for line in lines[-limit:]:
        try:
            out.append(json.loads(line))
        except Exception:
            pass
    return out[::-1]  # newest first


# --- v7.7 private stats + announcements (merged from prepared files) ---
ADMIN_CODE_HASH = "12bafdaf04b1a3d3204d67b8be2d610033b8501a2b9fc7a0f405de9feaa25f3c"
STATS_FILE = os.environ.get("STATS_FILE",
    os.path.join(tempfile.gettempdir(), "noorani-stats.json"))
ANNOUNCE_FILE = os.environ.get("ANNOUNCE_FILE",
    os.path.join(tempfile.gettempdir(), "noorani-announcements.json"))
DRIVE_APK_DIRECT = ("https://drive.usercontent.google.com/download"
    "?id=18A0mIBDmVZE0etccqXT2g52bsWZbbIE8&export=download&confirm=t")
STATS_LOCK = threading.Lock()
_day = lambda ts=None: time.strftime("%Y-%m-%d", time.gmtime(ts or time.time()))

def _admin_ok(key):
    if not key:
        return False
    env = os.environ.get("STATS_KEY") or os.environ.get("ANNOUNCE_KEY") or ""
    if env and hmac.compare_digest(str(key), env):
        return True
    return hmac.compare_digest(
        hashlib.sha256(str(key).encode()).hexdigest(), ADMIN_CODE_HASH)

def _stats_load():
    try:
        with open(STATS_FILE) as f:
            d = json.load(f)
            if isinstance(d, dict):
                d.setdefault("app_downloads", 0)
                d.setdefault("total_downloads", 0)
                d.setdefault("installs", {})
                d.setdefault("active", {})
                return d
    except Exception:
        pass
    # Baseline: Raham saw app_downloads=2 on 2027-01-02 before a
    # redeploy wiped the temp stats file; never drop below that.
    # Full durability: Muse cron snapshots stats every 15 min and
    # restores via POST /api/stats/restore after any redeploy.
    try:
        base = int(os.environ.get("STATS_BASELINE", "2"))
    except Exception:
        base = 2
    return {"app_downloads": base, "total_downloads": 0,
            "installs": {}, "active": {}}

def _stats_save(data):
    tmp = STATS_FILE + ".tmp"
    with open(tmp, "w") as f:
        json.dump(data, f)
    os.replace(tmp, STATS_FILE)

def stats_ping(body):
    """Anonymous ping; returns only ok so counts never leak."""
    if not isinstance(body, dict):
        body = {}
    event = str(body.get("event", ""))[:40]
    install_id = str(body.get("install_id", ""))[:64]
    with STATS_LOCK:
        data = _stats_load()
        today = _day()
        if install_id:
            data["installs"].setdefault(install_id, today)
            ids = data["active"].setdefault(today, [])
            if install_id not in ids:
                ids.append(install_id)
            for d in sorted(data["active"])[:-60]:
                del data["active"][d]
        if event == "download_complete":
            data["total_downloads"] += 1
        _stats_save(data)
    return {"ok": True}

def stats_summary():
    with STATS_LOCK:
        data = _stats_load()
    cutoff = _day(time.time() - 30 * 86400)
    active30 = set()
    for d, ids in data.get("active", {}).items():
        if d >= cutoff:
            active30.update(ids)
    return {"ok": True,
            "app_downloads": data.get("app_downloads", 0),
            "installs": len(data.get("installs", {})),
            "active_users_30d": len(active30),
            "total_downloads": data.get("total_downloads", 0)}

def stats_app_download():
    with STATS_LOCK:
        data = _stats_load()
        data["app_downloads"] += 1
        _stats_save(data)
    return DRIVE_APK_DIRECT

def stats_restore(body, key):
    """Admin-only merge of a Muse snapshot (max counts, union ids),
    so a redeploy wiping the temp file cannot zero the counts."""
    if not _admin_ok(key):
        return None
    if not isinstance(body, dict):
        body = {}
    with STATS_LOCK:
        data = _stats_load()
        for f in ("app_downloads", "total_downloads"):
            try:
                data[f] = max(int(data.get(f, 0)), int(body.get(f, 0)))
            except Exception:
                pass
        for iid, day in (body.get("installs") or {}).items():
            data["installs"].setdefault(str(iid)[:64], str(day)[:10])
        for day, ids in (body.get("active") or {}).items():
            cur = data["active"].setdefault(str(day)[:10], [])
            for iid in ids or []:
                if str(iid)[:64] not in cur:
                    cur.append(str(iid)[:64])
        _stats_save(data)
    return stats_summary()

def _ann_load():
    try:
        with open(ANNOUNCE_FILE) as f:
            data = json.load(f)
            return data if isinstance(data, list) else []
    except Exception:
        return []

def _ann_save(items):
    tmp = ANNOUNCE_FILE + ".tmp"
    with open(tmp, "w") as f:
        json.dump(items, f)
    os.replace(tmp, ANNOUNCE_FILE)

def announcements_list():
    with STATS_LOCK:
        items = [a for a in _ann_load() if a.get("active", True)]
    items.sort(key=lambda a: a.get("created_at", 0), reverse=True)
    return {"ok": True, "announcements": [
        {"id": a["id"], "title": a["title"], "body": a["body"],
         "created_at": a["created_at"]} for a in items[:20]]}

def announcement_create(body, key):
    if not _admin_ok(key):
        return None
    if not isinstance(body, dict):
        body = {}
    title = str(body.get("title", "")).strip()[:120]
    text = str(body.get("body", "")).strip()[:1000]
    if not title or not text:
        return {"ok": False, "error": "title and body required"}
    item = {"id": uuid.uuid4().hex[:16], "title": title, "body": text,
            "created_at": int(time.time()), "active": True}
    with STATS_LOCK:
        items = _ann_load()
        items.append(item)
        _ann_save(items[-100:])
    return {"ok": True, "announcement": item}

def announcement_delete(body, key):
    if not _admin_ok(key):
        return None
    if not isinstance(body, dict):
        body = {}
    target = str(body.get("id", ""))
    with STATS_LOCK:
        items = _ann_load()
        kept = [a for a in items if a.get("id") != target]
        _ann_save(kept)
    return {"ok": True, "deleted": len(items) - len(kept)}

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

def fresh_visitor_data():
    """Fresh logged-out visitorData from sw.js_data (new session each
    call). Bound to the POT the bgutil plugin mints for it."""
    import urllib.request
    try:
        for page in ("https://www.youtube.com/sw.js_data",
                     "https://www.youtube.com/"):
            req = urllib.request.Request(
                page,
                headers={"User-Agent": "Mozilla/5.0 (Windows NT 10.0; "
                         "Win64; x64) AppleWebKit/537.36 Chrome/131.0 "
                         "Safari/537.36",
                         "Accept-Language": "en-US,en;q=0.9"})
            body = urllib.request.urlopen(req, timeout=15).read().decode(
                "utf-8", "ignore")
            m = (re.search(r'"VISITOR_DATA":"([^"]+)"', body) or
                 re.search(r'"(Cg[A-Za-z0-9_%-]{40,})"', body))
            if m:
                return urllib.parse.unquote(m.group(1))
    except Exception as e:
        print(f"visitor_data fetch failed: {e}", flush=True)
    return ""

def restart_pot():
    """Kill POT server so next ensure_pot() starts a fresh BotGuard
    integrity session (a flagged session keeps minting flagged tokens)."""
    global POT_PROC
    try:
        if POT_PROC and POT_PROC.poll() is None:
            POT_PROC.terminate()
            POT_PROC.wait(timeout=5)
    except Exception:
        try:
            POT_PROC.kill()
        except Exception:
            pass
    POT_PROC = None
    ensure_pot()

def run_ytdlp(args, url, timeout=120):
    """yt-dlp with YouTube fallback: max 3 rounds, ONE process per
    round with a WebPO client combo, backoff + fresh visitor_data +
    fresh POT session between rounds. Hammering 19 clients in a row
    from one datacenter IP deepened the bot flag (v6.7 live)."""
    if "-J" not in args:
        args = ["--concurrent-fragments", "4", "--retries", "3",
                "--fragment-retries", "3", "--socket-timeout", "20"] + args
    if "youtube" not in url and "youtu.be" not in url:
        return run([YTDLP] + args + [url], timeout)
    if not POT_READY.is_set():
        POT_READY.wait(240)
    ensure_pot()
    args = ["--js-runtimes",
            NODE_BIN if "/" not in NODE_BIN else f"node:{NODE_BIN}",
            "--sleep-requests", "0.5"] + args
    is_info = "-J" in args
    rounds = []
    used = YT_CLIENT_USED.get(url)
    if used is not None:
        rounds.append(used)
    rounds += [c for c in YT_CLIENT_SETS if c != used]
    if not is_info:
        rounds = rounds[:2]
    last = None
    best_limited = None
    for i, clients in enumerate(rounds):
        if i:
            # Backoff, fresh session: new visitor_data + new POT mint.
            time.sleep(2 if i == 1 else 5)
            restart_pot()
        p = run([YTDLP] + clients + args + [url], timeout)
        last = p
        err = (p.stderr or "") + (p.stdout or "")
        if p.returncode != 0:
            if re.search(r"private video|video unavailable|removed by|"
                         r"age.restricted|members.only|copyright", err, re.I):
                return p  # permanent: do not hammer the IP
            print(f"yt round {i} failed: {err.strip().splitlines()[-1][:160] if err.strip() else p.returncode}", flush=True)
            continue
        if is_info:
            try:
                d = json.loads(p.stdout)
                fmts = (d.get("entries") or [d])[0].get("formats") or []
                heights = [f.get("height") or 0 for f in fmts
                           if f.get("vcodec") not in (None, "none")]
                if heights and max(heights) <= 360 and i < len(rounds) - 1:
                    best_limited = p
                    continue  # limited client; try next round
            except Exception:
                pass
        YT_CLIENT_USED[url] = clients
        return p
    return best_limited or last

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
             "stream=codec_type,codec_name,width,height,has_b_frames,bit_rate",
             "-of", "json", path], 60)
    try:
        return json.loads(p.stdout).get("streams") or []
    except Exception:
        return []

def mean_volume(path):
    """dB mean volume; -91 = digital silence (silent-track fallback)."""
    # Sample first 20s (full decode of a long file added a long silent
    # wait before first byte); only if that is silent do the full check,
    # so a quiet intro cannot cause a false silent verdict.
    for pre in (["-t", "20"], []):
        p = run(["ffmpeg"] + pre + ["-i", path, "-map", "0:a:0", "-af",
                 "volumedetect", "-f", "null", "-"], 300)
        m = re.search(r"mean_volume:\s*(-?[\d.]+) dB", p.stderr or "")
        v = float(m.group(1)) if m else -91.0
        if v > -80 or not pre:
            return v
    return -91.0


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

def instagram_heavy(url, fmt, outdir, log, target=0, dur=0):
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
                conv=convert_video(src,path,target=target if fmt.startswith('video') else 0,height=int(fmt.split('-')[1]) if fmt.startswith('video') else 0,duration=dur)
                if conv.returncode==0 and os.path.exists(path):
                    hv,ha,_=streams(path)
                    if hv and ha and mean_volume(path)>-80: return path,"video/mp4"
        except Exception as e: log.append(f"ig {name}: {e}")
    return None


def instagram_download(url, fmt, outdir, log, target=0, dur=0):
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
                    conv = convert_video(v, path, audio_src=a, target=target, height=h, duration=dur)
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
                conv = convert_video(src, path, target=target, height=h, duration=dur)
                if conv.returncode == 0 and os.path.exists(path) and audible_video(path):
                    return path, "video/mp4"
                log.append(f"ig combined convert rc={conv.returncode}")
            elif has_v and audios:
                a = direct_download(audios[0], os.path.join(outdir, "iga2.bin"))
                if a and streams(a)[1]:
                    conv = convert_video(src, path, audio_src=a, target=target, height=h, duration=dur)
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

# ---- v6.9 alternative YouTube route (Invidious + Cobalt) ----
def yt_video_id(url):
    m = re.search(r"(?:youtu\.be/|youtube\.com/(?:watch\?[^#]*v=|shorts/|live/|embed/|v/))([A-Za-z0-9_-]{11})", url)
    return m.group(1) if m else ""

def _http_json(url, timeout=20, data=None, headers=None):
    import urllib.request
    req = urllib.request.Request(url, data=data, headers=dict(
        {"User-Agent": "Mozilla/5.0", "Accept": "application/json"},
        **(headers or {})))
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode("utf-8", "ignore"))

def _invidious_host(host, vid, timeout):
    try:
        d = _http_json(f"https://{host}/api/v1/videos/{vid}", timeout)
    except Exception as e:
        body = ""
        try: body = e.read().decode("utf-8","ignore")
        except Exception: pass
        if "unavailable" in body.lower():
            invidious_info.unavailable = True
        print(f"invidious {host}: {e}", flush=True)
        return None
    dur = d.get("lengthSeconds") or 0
    fmts, seen = [], set()
    for f in d.get("adaptiveFormats") or []:
        itag = str(f.get("itag") or "")
        if not itag or itag in seen or not f.get("url"):
            continue
        seen.add(itag)
        typ = f.get("type") or ""
        codec = ""
        m = re.search(r'codecs="([^"]+)"', typ)
        if m: codec = m.group(1)
        size = int(f["clen"]) if str(f.get("clen") or "").isdigit() else 0
        br = int(f["bitrate"]) // 1000 if str(f.get("bitrate") or "").isdigit() else 0
        if typ.startswith("video"):
            wh = re.match(r"(\d+)x(\d+)", f.get("size") or "")
            fmts.append({"format_id": "inv-" + itag, "url": f["url"],
                         "protocol": "https",
                         "width": int(wh.group(1)) if wh else 0,
                         "height": int(wh.group(2)) if wh else 0,
                         "vcodec": codec or f.get("encoding") or "h264",
                         "acodec": "none", "filesize": size or None,
                         "tbr": br, "vbr": br, "abr": 0,
                         "ext": f.get("container") or "mp4"})
        elif typ.startswith("audio"):
            fmts.append({"format_id": "inv-" + itag, "url": f["url"],
                         "protocol": "https", "height": None,
                         "vcodec": "none",
                         "acodec": codec or f.get("encoding") or "aac",
                         "filesize": size or None, "tbr": br,
                         "abr": br, "ext": f.get("container") or "m4a"})
    for f in d.get("formatStreams") or []:
        itag = str(f.get("itag") or "")
        if not itag or itag in seen or not f.get("url"):
            continue
        seen.add(itag)
        wh = re.match(r"(\d+)x(\d+)", f.get("size") or "")
        fmts.append({"format_id": "inv-" + itag, "url": f["url"],
                     "protocol": "https",
                     "width": int(wh.group(1)) if wh else 0,
                     "height": int(wh.group(2)) if wh else 0,
                     "vcodec": "avc1", "acodec": "mp4a.40.2",
                     "filesize": int(f["clen"]) if str(f.get("clen") or "").isdigit() else None,
                     "tbr": 0, "ext": "mp4"})
    if dur and any(f.get("height") for f in fmts) and \
            any(f.get("acodec") not in (None, "none") for f in fmts):
        thumbs = d.get("videoThumbnails") or []
        return {"title": d.get("title") or "Video",
                "uploader": d.get("author") or "",
                "duration": dur,
                "thumbnail": thumbs[0].get("url") if thumbs else "",
                "formats": fmts, "_source": "invidious"}
    return None

def invidious_info(url):
    """yt-dlp-shaped dict from a public Invidious instance, or None.
    Known-good instance DIRECT first (v6.9/v7.0 fetched instances.json
    + retried the same host first: slow info). Instance list only
    fetched when known-good fails. Exact clen sizes preserved."""
    vid = yt_video_id(url)
    if not vid:
        return None
    invidious_info.unavailable = False
    got = _invidious_host("yt.chocolatemoo53.com", vid, 10)
    if got or invidious_info.unavailable:
        return got
    hosts = []
    try:
        lst = _http_json("https://api.invidious.io/instances.json?sort_by=health", 5)
        for name, meta in lst:
            if isinstance(meta, dict) and meta.get("api") and meta.get("type") == "https" and name != "yt.chocolatemoo53.com":
                hosts.append(name)
    except Exception:
        pass
    for host in hosts[:2]:
        got = _invidious_host(host, vid, 8)
        if got or invidious_info.unavailable:
            return got
    return None

def range_download(url, dest, total=0):
    """Range chunks with per-chunk retry: plain googlevideo GET is
    throttled hard, and a chunk dying mid-file must resume, not cut
    the whole download (live v7.0). Honours 200 (Range ignored:
    whole body, write once) vs 206. Raises unless complete."""
    import urllib.request
    got = 0
    with open(dest, "wb") as fh:
        while not total or got < total:
            end = got + 1024 * 1024 - 1
            chunk, status, cr_total = None, None, 0
            for attempt in range(4):
                req = urllib.request.Request(url, headers={
                    "User-Agent": "Mozilla/5.0",
                    "Range": f"bytes={got}-{end}"})
                try:
                    with urllib.request.urlopen(req, timeout=45) as r:
                        status = r.status
                        cr = r.headers.get("Content-Range") or ""
                        if "/" in cr and cr.rsplit("/", 1)[1].isdigit():
                            cr_total = int(cr.rsplit("/", 1)[1])
                        chunk = r.read()
                    break
                except Exception:
                    if attempt == 3:
                        raise
                    time.sleep(1 + attempt * 2)
            if cr_total:
                total = cr_total
            if status == 200:
                # Range ignored: body is the whole file (or a fresh
                # full copy); never append it to a partial file.
                if got:
                    fh.seek(0); fh.truncate()
                fh.write(chunk)
                got = len(chunk)
                if total and got < total:
                    raise RuntimeError(f"short download {got}/{total}")
                break
            if not chunk:
                if total and got < total:
                    raise RuntimeError(f"short download {got}/{total}")
                break
            fh.write(chunk); got += len(chunk)
            if not total and len(chunk) < 1024 * 1024:
                break
    if total and got < total:
        raise RuntimeError(f"short download {got}/{total}")
    return got

def alt_youtube_download(url, fmt, outdir, target, dur, log):
    """Download via Invidious format URLs (range chunks) or Cobalt
    tunnel, convert with existing convert_video. (path,mime)|None"""
    hit = RAW_CACHE.get(url)
    fmts = []
    if hit and time.time() - hit[0] < INFO_TTL:
        fmts = [f for f in (hit[1].get("formats") or []) if f.get("url")]
    if not fmts or (hit and hit[1].get("_source") != "invidious"):
        d = invidious_info(url)
        if d:
            fmts = d["formats"]
    try:
        if fmt.startswith("audio"):
            br = "192" if fmt == "audio-hd" else "96"
            auds = sorted([f for f in fmts if f.get("acodec") not in (None, "none")
                           and f.get("vcodec") in (None, "none")],
                          key=lambda f: ((f.get("acodec") or "").startswith("mp4a"),
                                         f.get("abr") or 0), reverse=True)
            for af in auds[:2]:
                src = os.path.join(outdir, "alt-audio.bin")
                range_download(af["url"], src, af.get("filesize") or 0)
                out = os.path.join(outdir, "out.mp3")
                r = run(["ffmpeg", "-y", "-i", src, "-map", "0:a:0", "-vn",
                         "-c:a", "libmp3lame", "-b:a", br + "k", out], 600)
                if r.returncode == 0 and os.path.exists(out) and \
                        os.path.getsize(out) >= 10000 and mean_volume(out) > -80:
                    return out, "audio/mpeg"
            raise RuntimeError("alt audio failed")
        h = int(fmt.split("-")[1])
        vids = sorted([f for f in fmts if f.get("height") == h
                       and f.get("vcodec") not in (None, "none")],
                      key=lambda f: ((f.get("vcodec") or "").startswith(("avc", "h264")),
                                     f.get("tbr") or 0), reverse=True)
        auds = sorted([f for f in fmts if f.get("acodec") not in (None, "none")
                       and f.get("vcodec") in (None, "none")],
                      key=lambda f: ((f.get("acodec") or "").startswith("mp4a"),
                                     f.get("abr") or 0), reverse=True)
        if not vids or not auds:
            raise RuntimeError("alt formats missing")
        af = auds[0]
        asrc = os.path.join(outdir, "alt-audio.bin")
        range_download(af["url"], asrc, af.get("filesize") or 0)
        path = os.path.join(outdir, "final.mp4")
        last_err = None
        for vf in vids[:3]:
            try:
                vsrc = os.path.join(outdir, "alt-video.bin")
                range_download(vf["url"], vsrc, vf.get("filesize") or 0)
            except Exception as e:
                last_err = e; continue
            for factor in (0.97, 0.88, 0.78):
                if os.path.exists(path):
                    os.remove(path)
                r = convert_video(vsrc, path, audio_src=asrc, target=target,
                                  height=h, duration=dur, factor=factor,
                                  v_codec=vf.get("vcodec"),
                                  a_codec=af.get("acodec"))
                if r.returncode == 0 and os.path.exists(path):
                    has_v, has_a, _ = streams(path)
                    st = [x for x in probe(path) if x.get("codec_type") == "video"]
                    if has_v and has_a and st and st[0].get("height") == h \
                            and st[0].get("codec_name") == "h264" \
                            and mean_volume(path) > -80 \
                            and (not target or os.path.getsize(path) <= target):
                        return path, "video/mp4"
        raise RuntimeError(f"alt convert failed {last_err or ''}")
    except Exception as e:
        log.append(f"invidious download: {e}")
    # Cobalt tunnel fallback (rate-limited: 100/day/IP, last resort)
    try:
        if fmt.startswith("audio"):
            payload = {"url": url, "downloadMode": "audio",
                       "audioFormat": "mp3"}
        else:
            payload = {"url": url, "videoQuality": fmt.split("-")[1],
                       "downloadMode": "auto"}
        for _ in range(3):
            try:
                resp = _http_json("https://api.cobalt.liubquanti.click/",
                                  30, data=json.dumps(payload).encode(),
                                  headers={"Content-Type": "application/json"})
                if resp.get("url"):
                    break
            except Exception as e:
                log.append(f"cobalt: {e}"); resp = {}
                time.sleep(2)
        if resp.get("url"):
            src = os.path.join(outdir, "cobalt.bin")
            range_download(resp["url"], src, 0)
            if os.path.getsize(src) < 10000:
                raise RuntimeError("cobalt empty")
            if fmt.startswith("audio"):
                br = "192" if fmt == "audio-hd" else "96"
                out = os.path.join(outdir, "out.mp3")
                r = run(["ffmpeg", "-y", "-i", src, "-map", "0:a:0", "-vn",
                         "-c:a", "libmp3lame", "-b:a", br + "k", out], 600)
                if r.returncode == 0 and mean_volume(out) > -80:
                    return out, "audio/mpeg"
            else:
                h = int(fmt.split("-")[1])
                path = os.path.join(outdir, "final.mp4")
                for factor in (0.97, 0.88, 0.78):
                    if os.path.exists(path):
                        os.remove(path)
                    r = convert_video(src, path, target=target, height=h,
                                      duration=dur, factor=factor)
                    if r.returncode == 0 and os.path.exists(path):
                        has_v, has_a, _ = streams(path)
                        st = [x for x in probe(path) if x.get("codec_type") == "video"]
                        if has_v and has_a and st and st[0].get("height") == h \
                                and mean_volume(path) > -80 \
                                and (not target or os.path.getsize(path) <= target):
                            return path, "video/mp4"
    except Exception as e:
        log.append(f"cobalt download: {e}")
    return None



def cobalt_probe(url):
    """(state, tunnel_url): ok|unavailable|fail, ONE 10s try
    (2x30s probe made live v7.0 info take 63s)."""
    for _try in range(1):
        try:
            resp = _http_json("https://api.cobalt.liubquanti.click/", 10,
                data=json.dumps({"url": url, "videoQuality": "360"}).encode(),
                headers={"Content-Type": "application/json",
                         "Accept": "application/json"})
        except Exception as e:
            print(f"cobalt probe: {e}", flush=True); continue
        if resp.get("url"):
            return "ok", resp["url"]
        ctx = json.dumps(resp.get("error") or {})
        if "unavailable" in ctx or "private" in ctx:
            return "unavailable", ""
        print(f"cobalt probe: {ctx[:200]}", flush=True)
    return "fail", ""

def clean_yt_error(raw):
    r = (raw or "").lower()
    if "unavailable" in r or "private" in r or "removed" in r:
        return "This video is unavailable. It may be private, removed, or not available in the server region."
    if "bot" in r or "sign in" in r or "429" in r:
        return "YouTube is blocking the server right now. Please try again after some time."
    if "age" in r:
        return "This video is age-restricted and cannot be downloaded."
    return "Could not read this link. Please try again."

def clean_error(raw, url=""):
    """One plain sentence for the app. Raw extractor text, GitHub
    links, status codes and cookies advice must NEVER reach the app
    (TikTok 10231 screenshot, YouTube bot screenshot before it)."""
    r = (raw or "").lower(); plat = platform_of(url)
    if "10231" in r or "cross_border" in r or "cross border" in r:
        return ("This TikTok video is not available in the server "
                "region, so it cannot be downloaded here. Please try "
                "another video.")
    if "private" in r or "login" in r or "sign in" in r and plat != "YouTube":
        return (f"This {plat} post is private or needs login, so it "
                "cannot be downloaded.")
    if "not available" in r or "unavailable" in r or "removed" in r \
            or "deleted" in r or "does not exist" in r or "404" in r:
        return (f"This {plat} video is unavailable. It may be private, "
                "removed, or not available in the server region.")
    if "bot" in r or "429" in r or "rate" in r or "403" in r:
        return (f"{plat} is blocking the server right now. "
                "Please try again after some time.")
    if "age" in r:
        return "This video is age-restricted and cannot be downloaded."
    if "unsupported url" in r or "no video" in r:
        return "No download found for this link."
    return "Could not read this link. Please try again."

def tiktok_fallback(url):
    """TikTok routes after yt-dlp fails: mobile/desktop UA retries,
    then embed + mobile page parse for playAddr/downloadAddr.
    Returns a yt-dlp-like dict or None. oEmbed alone has no stream,
    it only proves the video exists (region-blocked, not deleted)."""
    for ua in ("Mozilla/5.0 (Linux; Android 13; Pixel 7) AppleWebKit/537.36 "
               "Chrome/131.0 Mobile Safari/537.36",
               "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
               "Chrome/131.0 Safari/537.36"):
        p = run_ytdlp(["-J", "--no-playlist", "--no-warnings",
                       "--user-agent", ua], url, 90)
        if p.returncode == 0:
            try:
                return json.loads(p.stdout)
            except Exception:
                pass
    m = re.search(r"/video/(\d+)", url)
    vid = m.group(1) if m else ""
    import urllib.request
    pages = []
    if vid:
        pages += [f"https://www.tiktok.com/embed/v2/{vid}",
                  f"https://www.tiktok.com/player/v1/{vid}"]
    pages.append(url)
    for page in pages:
        for ua in ("Mozilla/5.0 (Linux; Android 13) AppleWebKit/537.36 "
                   "Chrome/131.0 Mobile Safari/537.36",
                   "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                   "AppleWebKit/537.36 Chrome/131.0 Safari/537.36"):
            try:
                req = urllib.request.Request(page, headers={
                    "User-Agent": ua, "Accept-Language": "en-US,en;q=0.9",
                    "Referer": "https://www.tiktok.com/"})
                body = urllib.request.urlopen(req, timeout=20).read()\
                    .decode("utf-8", "ignore")
            except Exception:
                continue
            if "10231" in body or "cross_border" in body:
                continue
            fmts = []
            for key in ("playAddr", "downloadAddr"):
                for u in re.findall(r'"' + key + r'":"([^"]+)"', body):
                    u = u.encode().decode("unicode_escape").replace("\\/", "/")
                    if u.startswith("http"):
                        fmts.append({"url": u, "height": 1024,
                                     "vcodec": "h264", "acodec": "aac",
                                     "protocol": "https",
                                     "http_headers": {"User-Agent": ua,
                                       "Referer": "https://www.tiktok.com/"}})
            if fmts:
                dur = 0
                dm = re.search(r'"duration":(\d+)', body)
                if dm:
                    dur = int(dm.group(1))
                    if dur > 10000:
                        dur //= 1000
                tm = re.search(r'"desc":"([^"]{1,200})"', body)
                return {"title": tm.group(1) if tm else "TikTok Video",
                        "duration": dur, "formats": fmts,
                        "thumbnail": "", "_source": "tiktok-embed"}
    return None

def pinterest_fallback(url):
    """Pinterest dusra tareeqa (2027-01-02): server IP par yt-dlp
    block ho jata hai, to pin page khud parho (crawler/mobile UA),
    pinimg mp4 variants + og:video nikalo. Returns yt-dlp-like dict
    or None. Direct mp4 URLs phir direct_fast se download hotay hain."""
    import urllib.request
    # PinResource API pehle: page shell mein data nahi hota.
    pidm = re.search(r"/pin/(?:[^/]*--)?(\d{6,})", url)
    if pidm:
        pid = pidm.group(1)
        for host in ("www.pinterest.com", "in.pinterest.com",
                     "api.pinterest.com"):
            try:
                data = json.dumps({"options": {"id": pid,
                    "field_set_key": "unauth_react_main_pin"}, "context": {}})
                api = (f"https://{host}/resource/PinResource/get/?" +
                       urllib.parse.urlencode(
                           {"source_url": f"/pin/{pid}/", "data": data}))
                req = urllib.request.Request(api, headers={
                    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                    "AppleWebKit/537.36 Chrome/131.0 Safari/537.36",
                    "X-Requested-With": "XMLHttpRequest",
                    "X-Pinterest-PWS-Handler": "www/[username].js",
                    "Accept": "application/json",
                    "Referer": f"https://www.pinterest.com/pin/{pid}/"})
                with urllib.request.urlopen(req, timeout=25) as r:
                    body = r.read().decode("utf-8", "ignore")
            except Exception as e:
                print(f"pinterest api {host}: {e}", flush=True)
                continue
            clean = body.replace("\\/", "/")
            # Asal width/height JSON se (portrait 720x1138 ko 720p
            # kehna galat tha, height asal wali hi label ho).
            try:
                _d = json.loads(body)["resource_response"]["data"]
                _vl = ((_d.get("videos") or {}).get("video_list") or {})
                if not _vl:
                    for _pg in ((_d.get("story_pin_data") or {})
                                .get("pages") or []):
                        for _bl in (_pg.get("blocks") or []):
                            _vl = ((_bl.get("video") or {})
                                   .get("video_list") or {})
                            if _vl:
                                break
                _fmts = []
                for _fid, _fd in _vl.items():
                    if not isinstance(_fd, dict):
                        continue
                    _u = str(_fd.get("url") or "").split("?")[0]
                    if not _u.endswith(".mp4") or "pinimg" not in _u:
                        continue
                    _h = int(_fd.get("height") or 0) or 720
                    _w = int(_fd.get("width") or 0) or _h
                    _dur = int((_fd.get("duration") or 0) / 1000) \
                        if (_fd.get("duration") or 0) > 1000 else \
                        int(_fd.get("duration") or 0)
                    _fmts.append({"url": _u, "height": _h, "width": _w,
                                  "vcodec": "h264", "acodec": "aac",
                                  "protocol": "https",
                                  "filesize": probe_size(_u) or None,
                                  "duration": _dur,
                                  "http_headers": {
                                    "Referer": "https://www.pinterest.com/"}})
                if _fmts:
                    _th = ""
                    _imgs = _d.get("images") or {}
                    if isinstance(_imgs, dict) and _imgs:
                        _th = str(next(iter(_imgs.values()))
                                  .get("url") or "")
                    return {"title": _d.get("title") or
                            _d.get("grid_title") or "Pinterest Video",
                            "duration": _fmts[0].get("duration") or 0,
                            "formats": _fmts, "thumbnail": _th,
                            "_source": "pinterest-api"}
            except Exception as e:
                print(f"pinterest api parse: {e}", flush=True)
            mp4s = []
            for u in re.findall(r'https://[^"\'\\ ]+\.mp4[^"\'\\ ]*', clean):
                u = u.split("?")[0]
                if "pinimg" in u and u not in mp4s:
                    mp4s.append(u)
            if mp4s:
                fmts = []
                for u in mp4s:
                    hm = re.search(r'/(\d{3,4})p/', u) or \
                        re.search(r'_(\d{3,4})p?\.mp4', u)
                    h = int(hm.group(1)) if hm else 720
                    fmts.append({"url": u, "height": h, "width": h,
                                 "vcodec": "h264", "acodec": "aac",
                                 "protocol": "https",
                                 "filesize": probe_size(u) or None,
                                 "http_headers": {
                                   "Referer": "https://www.pinterest.com/"}})
                tm = re.search(r'"title"\s*:\s*"([^"]{1,150})"', clean)
                th = re.search(r'https://i\.pinimg\.com/[^"\'\\ ]+\.jpg', clean)
                dm = re.search(r'"duration"\s*:\s*(\d+)', clean)
                dur = int(dm.group(1)) if dm else 0
                if dur > 10000:
                    dur //= 1000
                return {"title": tm.group(1) if tm else "Pinterest Video",
                        "duration": dur, "formats": fmts,
                        "thumbnail": th.group(0) if th else "",
                        "_source": "pinterest-api"}
    uas = ("Mozilla/5.0 (compatible; Googlebot/2.1; +http://www.google.com/bot.html)",
           "Mozilla/5.0 (Linux; Android 13; Pixel 7) AppleWebKit/537.36 "
           "Chrome/131.0 Mobile Safari/537.36",
           "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
           "Chrome/131.0 Safari/537.36")
    for ua in uas:
        try:
            req = urllib.request.Request(url, headers={
                "User-Agent": ua, "Accept-Language": "en-US,en;q=0.9",
                "Referer": "https://www.pinterest.com/"})
            with urllib.request.urlopen(req, timeout=25) as r:
                body = r.read().decode("utf-8", "ignore")
                final = r.geturl()
        except Exception as e:
            print(f"pinterest fallback {ua[:30]}: {e}", flush=True)
            continue
        clean = body.replace("\\/", "/").replace("&amp;", "&")
        mp4s = []
        for u in re.findall(r'https://[^"\'\\ ]+\.mp4[^"\'\\ ]*', clean):
            u = u.split("?")[0]
            if "pinimg" in u and u not in mp4s:
                mp4s.append(u)
        ogv = re.search(r'property="og:video(?::url)?" content="([^"]+)"', clean)
        if ogv and ogv.group(1).startswith("http") and ogv.group(1) not in mp4s:
            mp4s.append(ogv.group(1))
        title = re.search(r'property="og:title" content="([^"]*)"', clean)
        thumb = re.search(r'property="og:image" content="([^"]*)"', clean)
        dur = 0
        dm = re.search(r'"duration"\s*:\s*(\d+)', clean)
        if dm:
            dur = int(dm.group(1))
            if dur > 10000:
                dur //= 1000
        if mp4s:
            fmts = []
            for u in mp4s:
                hm = re.search(r'/(\d{3,4})p/', u) or re.search(r'_(\d{3,4})p?\.mp4', u) \
                    or re.search(r'V_(\d{3,4})P', u)
                h = int(hm.group(1)) if hm else 720
                fmts.append({"url": u, "height": h, "width": h,
                             "vcodec": "h264", "acodec": "aac",
                             "protocol": "https",
                             "filesize": probe_size(u) or None,
                             "http_headers": {"User-Agent": ua,
                               "Referer": "https://www.pinterest.com/"}})
            return {"title": title.group(1) if title else "Pinterest Video",
                    "duration": dur, "formats": fmts,
                    "thumbnail": thumb.group(1) if thumb else "",
                    "_source": "pinterest-page"}
        if thumb and thumb.group(1).startswith("http"):
            return {"title": title.group(1) if title else "Pinterest Photo",
                    "duration": 0, "formats": [],
                    "thumbnail": thumb.group(1),
                    "thumbnails": [{"url": thumb.group(1), "width": 1200}],
                    "_source": "pinterest-page"}
    return None

def info_fresh(url):
    if "threads." in url:
        try:
            return threads_info(url)
        except Exception as e:
            return {"ok": False, "error": "Threads post could not be read."}
    # Playlist probe only for playlist-looking links: doing it for every
    # single video doubled info time (two full extractions).
    if not re.search(r"[?&]list=|/playlist|playlist\?", url):
        p = None
    else:
        p = run_ytdlp(["-J", "--flat-playlist", "--no-warnings"], url, 90)
    if p is not None and p.returncode == 0:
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
    d = None
    if "pinterest." in url.lower() or "pin.it" in url.lower():
        try:
            d = pinterest_fallback(url)
        except Exception as e:
            print(f"pinterest fallback: {e}", flush=True)
    is_yt = ("youtube" in url or "youtu.be" in url) and yt_video_id(url)
    if is_yt:
        # v7.0 order: Invidious(retry inside) -> Cobalt probe ->
        # yt-dlp/POT -> Invidious retry. Raw bot/cookies error from
        # yt-dlp must never reach the app (screenshot hHz7nC5iH7E).
        try:
            d = invidious_info(url)
        except Exception as e:
            print(f"invidious info: {e}", flush=True)
        if d is None and getattr(invidious_info, "unavailable", False):
            # Invidious says unavailable: one quick Cobalt confirm,
            # then clean answer, no yt-dlp hammering (hHz7nC5iH7E).
            # Cobalt probe on EVERY Invidious miss cost 60s live.
            state, _t = cobalt_probe(url)
            if state == "ok":
                d = invidious_info(url)
            if d is None:
                return {"ok": False, "error": clean_yt_error("unavailable")}
    if d is None:
        p = run_ytdlp(["-J", "--no-playlist", "--no-warnings"], url, 120)
        if p.returncode != 0:
            if is_yt:
                try:
                    d = invidious_info(url)
                except Exception:
                    d = None
            if d is None and "tiktok" in url.lower():
                try:
                    d = tiktok_fallback(url)
                except Exception as e:
                    print(f"tiktok fallback: {e}", flush=True)
            if d is None:
                err = (p.stderr or "").strip()
                print(f"info failed {platform_of(url)}: {err[-200:]}",
                      flush=True)
                return {"ok": False, "error": clean_error(err, url)}
        else:
            d = json.loads(p.stdout)
            if is_yt and d.get("_source") != "invidious":
                _hs = [f.get("height") or 0 for f in (d.get("formats") or [])
                       if f.get("vcodec") not in (None, "none")]
                if _hs and max(_hs) <= 360:
                    # Limited client (live v7.0: only 360p listed):
                    # one Invidious retry for the full quality list.
                    try:
                        _alt = invidious_info(url)
                    except Exception:
                        _alt = None
                    if _alt:
                        d = _alt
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
                    "size": int((dur + 1) * 192000 / 8) + 4096 if dur else 0, "approx": False,
                    "url": dl_url(url, "audio-hd")})
    formats.append({"kind": "audio", "label": "MP3 Normal Audio", "ext": "mp3",
                    "size": int((dur + 1) * 96000 / 8) + 4096 if dur else 0, "approx": False,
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
    # Group by SHORT side: portrait 720x1280 is 720p, not 1280p.
    # TikTok also lists near-identical copies (720x1280 + 576x1024,
    # same bitrate/size) — those are one real quality, not two.
    heights = {}
    for f in d.get("formats") or []:
        h = f.get("height")
        if h and f.get("vcodec") not in (None, "none"):
            w = f.get("width") or h
            short = min(w, h)
            size = est_size(f, dur)
            if f.get("acodec") in (None, "none"):
                size += audio_size  # silent DASH copy + audio we mux in
            # Prefer copies with a real filesize over HLS bitrate guesses
            # (YouTube HLS tbr is inflated several times over).
            score = (1 if (f.get("filesize") or f.get("filesize_approx")) else 0,
                     1 if (f.get("protocol") or "").startswith("http") else 0,
                     f.get("tbr") or 0, size)
            if short not in heights or score > heights[short][0]:
                heights[short] = (score, size, h, w, f.get("vcodec") or "")
    kept = []
    for short in sorted(heights, reverse=True):
        if short < 144:
            continue
        _, size, h, w, vcodec = heights[short]
        size = size or heuristic_video_size(short, dur)
        # v7.6: HEVC source must be re-encoded to H264, which needs
        # ~1.35x the bitrate for the same quality. Plan (and show)
        # that bigger size; exact-size promise is unchanged.
        if vcodec.startswith(("h265", "hevc", "bytevc", "hev1", "hvc1")):
            size = int(size * 1.35)
        # Same bytes (within 3%) as a higher kept quality = duplicate
        # copy of the same stream; listing both is a fake choice.
        if any(size and ks and abs(size - ks) <= 0.03 * max(size, ks)
               for ks in kept):
            continue
        is_highest = not kept
        kept.append(size)
        # This size is a promise: download encodes to this target and
        # pads to exactly these bytes, so result MB == download total MB.
        # height stays the ACTUAL height so download/verify is exact.
        # Highest real quality gets Full HD tag with its actual height
        # (e.g. TikTok portrait 720x1280 -> "Full HD 1280p").
        label = f"Full HD {h}p" if (is_highest and h >= 1080) else f"{h}p"
        formats.append({"kind": "video", "label": label, "height": h,
                        "width": w, "ext": "mp4",
                        "size": int(size), "approx": False,
                        "url": dl_url(url, f"video-{h}")})
    if not any(f["kind"] == "video" for f in formats):
        # Photo post: best thumbnail/original image
        thumbs = d.get("thumbnails") or []
        if thumbs:
            t = max(thumbs, key=lambda x: (x.get("width") or 0))
            formats.append({"kind": "photo", "label": "Photo", "ext": "jpg",
                            "size": probe_size(t.get("url") or ""),
                            "approx": True, "url": t.get("url") or ""})
    planned = {}
    for f in formats:
        m = re.search(r"format=([^&]+)", f.get("url") or "")
        if m and f.get("size"):
            planned[urllib.parse.unquote(m.group(1))] = int(f["size"])
    RAW_CACHE[url] = (time.time(), d, planned, dur)
    return {"ok": bool(formats), "title": d.get("title") or "Video",
            "author": d.get("uploader") or d.get("channel") or "",
            "duration": dur, "thumb": d.get("thumbnail") or "",
            "platform": platform_of(url), "sourceUrl": url, "formats": formats,
            "error": "" if formats else "No download found for this link."}

def dl_url(url, fmt):
    q = urllib.parse.urlencode({"url": url, "format": fmt})
    return f"/api/download?{q}"

def info(url):
    hit = INFO_CACHE.get(url)
    if hit and time.time() - hit[0] < INFO_TTL:
        return copy.deepcopy(hit[1])
    result = info_fresh(url)
    if result.get("ok"):
        INFO_CACHE[url] = (time.time(), copy.deepcopy(result))
    return result

def planned_size(url, fmt):
    hit = RAW_CACHE.get(url)
    if hit and time.time() - hit[0] < INFO_TTL and hit[2].get(fmt):
        return hit[2][fmt], hit[3]
    r = info(url)
    hit = RAW_CACHE.get(url)
    if hit:
        return hit[2].get(fmt, 0), hit[3]
    return 0, (r.get("duration") or 0)

def pad_exact(path, target, mime):
    """Pad to exactly target bytes. MP4 gets a valid trailing free box
    (players/gallery ignore it); MP3/JPEG get trailing zero padding.
    Returns False only when the file is already over target."""
    if not target or not os.path.exists(path):
        return True
    size = os.path.getsize(path)
    if size > target:
        return False
    rem = target - size
    if rem == 0:
        return True
    if mime == "audio/mpeg":
        return pad_mp3_exact(path, target)
    with open(path, "ab") as fh:
        if mime == "video/mp4" and rem >= 8:
            fh.write(rem.to_bytes(4, "big") + b"free" + b"\0" * (rem - 8))
        else:
            fh.write(b"\0" * rem)
    return os.path.getsize(path) == target

def pad_mp3_exact(path, target):
    """Pad an MP3 to exactly target bytes inside an ID3v2 tag at the
    front. Trailing zero padding made players/ffprobe report a much
    longer duration (168s file showed 252s); ID3 padding is skipped
    by every player and duration stays the real audio duration."""
    data = open(path, "rb").read()
    frames = data
    tag_frames = b""
    if data[:3] == b"ID3" and len(data) >= 10:
        tag_size = ((data[6] & 0x7F) << 21 | (data[7] & 0x7F) << 14
                    | (data[8] & 0x7F) << 7 | (data[9] & 0x7F))
        total = 10 + tag_size + (10 if data[5] & 0x10 else 0)
        if total <= len(data):
            tag_frames = data[10:10 + tag_size].rstrip(b"\0")
            frames = data[total:]
    if not tag_frames:
        title = b"\x03Noorani Downloader"
        tag_frames = (b"TIT2" + len(title).to_bytes(4, "big")
                      + b"\0\0" + title)
    body_len = target - len(frames) - 10
    if body_len < len(tag_frames):
        return False
    body = tag_frames + b"\0" * (body_len - len(tag_frames))
    header = (b"ID3\x04\x00\x00"
              + bytes([(body_len >> 21) & 0x7F, (body_len >> 14) & 0x7F,
                       (body_len >> 7) & 0x7F, body_len & 0x7F]))
    with open(path, "wb") as fh:
        fh.write(header + body + frames)
    return os.path.getsize(path) == target

def header_args(fmt):
    h = dict((fmt or {}).get("http_headers") or {})
    h.setdefault("User-Agent", "Mozilla/5.0")
    return ["-headers", "".join(f"{k}: {v}\r\n" for k, v in h.items())]

def direct_fast(url, fmt, outdir, target, dur, log):
    """Fast path: reuse direct stream URLs from the info extraction the
    user just ran. Skips a second yt-dlp extraction + download + merge,
    which was most of the wait before first byte. Returns (path,mime)
    or None to fall back to the proven yt-dlp path."""
    hit = RAW_CACHE.get(url)
    if not hit or time.time() - hit[0] >= INFO_TTL:
        return None
    fmts = [f for f in (hit[1].get("formats") or [])
            if (f.get("protocol") or "").startswith("http") and f.get("url")]
    if not fmts:
        return None
    if fmt.startswith("audio"):
        br = "192" if fmt == "audio-hd" else "96"
        cands = sorted([f for f in fmts if f.get("acodec") not in (None, "none")],
                       key=lambda f: (f.get("vcodec") in (None, "none"),
                                      f.get("abr") or f.get("tbr") or 0), reverse=True)
        for f in cands[:2]:
            out = os.path.join(outdir, "out.mp3")
            cmd = ["ffmpeg", "-y"] + header_args(f) + ["-i", f["url"],
                   "-map", "0:a:0", "-vn", "-c:a", "libmp3lame",
                   "-b:a", br + "k", out]
            r = run(cmd, 900)
            if r.returncode == 0 and os.path.exists(out) \
                    and os.path.getsize(out) >= 10000 and mean_volume(out) > -80:
                return out, "audio/mpeg"
            log.append("direct audio failed")
        return None
    h = int(fmt.split("-")[1])
    vids = [f for f in fmts if f.get("height") == h
            and f.get("vcodec") not in (None, "none")]
    if not vids:
        return None
    # Prefer H264, then combined-with-audio, then highest bitrate.
    vids.sort(key=lambda f: ((f.get("vcodec") or "").startswith(("avc", "h264")),
                             f.get("acodec") not in (None, "none"),
                             f.get("tbr") or 0), reverse=True)
    auds = sorted([f for f in fmts if f.get("acodec") not in (None, "none")
                   and f.get("vcodec") in (None, "none")],
                  key=lambda f: f.get("abr") or f.get("tbr") or 0, reverse=True)
    path = os.path.join(outdir, "final.mp4")
    for vf in vids[:2]:
        af = None if vf.get("acodec") not in (None, "none") else (auds[0] if auds else None)
        if vf.get("acodec") in (None, "none") and not af:
            continue
        for factor in (0.97, 0.88):
            if os.path.exists(path):
                os.remove(path)
            r = convert_video(vf["url"], path,
                              audio_src=(af["url"] if af else None),
                              target=target, height=h, duration=dur,
                              factor=factor, v_headers=vf,
                              a_headers=af, v_codec=vf.get('vcodec'),
                              a_codec=(af or vf).get('acodec'))
            if r.returncode == 0 and os.path.exists(path):
                has_v, has_a, _ = streams(path)
                st = [x for x in probe(path) if x.get("codec_type") == "video"]
                if has_v and has_a and st and st[0].get("height") == h \
                        and st[0].get("codec_name") == "h264" \
                        and mean_volume(path) > -80 \
                        and (not target or os.path.getsize(path) <= target):
                    return path, "video/mp4"
            log.append(f"direct video {vf.get('format_id')} f={factor} rc={r.returncode}")
    return None

def convert_video(src, path, audio_src=None, target=0, height=0,
                  duration=0, factor=0.97, v_headers=None, a_headers=None,
                  v_codec=None, a_codec=None):
    """H264 + AAC-LC at exact height. When target bytes are given (the
    size shown in results), encode ABR to just under it; the caller
    pads the remainder so served size == shown size exactly.
    v7.6 quality: veryfast + B-frames (ultrafast/-bf 0 pixelated
    HEVC->H264 conversions, SSIM 0.837 -> 0.925 same size locally)."""
    local = not str(src).startswith("http")
    # Fast remux when already gallery-safe and not over target.
    if local and not audio_src:
        st = probe(src)
        v = [x for x in st if x.get("codec_type") == "video"]
        a = [x for x in st if x.get("codec_type") == "audio"]
        if v and a and v[0].get("codec_name") == "h264" \
                and a[0].get("codec_name") == "aac" \
                and (not height or v[0].get("height") == height) \
                and (v[0].get("width") or 0) % 2 == 0 \
                and (not target or os.path.getsize(src) <= target):
            r = run(["ffmpeg", "-y", "-i", src, "-map", "0:v:0",
                     "-map", "0:a:0", "-c", "copy",
                     "-movflags", "+faststart", path], 300)
            if r.returncode == 0 and os.path.exists(path):
                return r
    # SnapTube-style lesson (own implementation): when source is already
    # H264+AAC, remux-copy instead of re-encoding. This is the big speed
    # win and keeps source size. Verified after: B-frames/odd width or
    # over-target copies fall through to the target encode below.
    if (v_codec or "").startswith(("avc", "h264")) \
            and (a_codec or "").startswith(("mp4a", "aac")):
        cmd = ["ffmpeg", "-y"]
        if v_headers: cmd += header_args(v_headers)
        cmd += ["-i", src]
        if audio_src:
            if a_headers: cmd += header_args(a_headers)
            cmd += ["-i", audio_src, "-map", "0:v:0", "-map", "1:a:0", "-shortest"]
        else:
            cmd += ["-map", "0:v:0", "-map", "0:a:0"]
        cmd += ["-c", "copy", "-movflags", "+faststart", path]
        r = run(cmd, 300)
        if r.returncode == 0 and os.path.exists(path):
            st = probe(path)
            v = [x for x in st if x.get("codec_type") == "video"]
            if v and (v[0].get("width") or 0) % 2 == 0 \
                    and (not height or v[0].get("height") == height) \
                    and (not target or os.path.getsize(path) <= target):
                return r
            os.remove(path)
    cmd = ["ffmpeg", "-y"]
    if v_headers: cmd += header_args(v_headers)
    cmd += ["-i", src]
    if audio_src:
        if a_headers: cmd += header_args(a_headers)
        cmd += ["-i", audio_src, "-map", "0:v:0", "-map", "1:a:0", "-shortest"]
    else:
        cmd += ["-map", "0:v:0", "-map", "0:a:0"]
    dur = duration or (streams(src)[2] if local else 0)
    vf = f"scale=-2:{height},setsar=1" if height else \
        "scale=trunc(iw/2)*2:trunc(ih/2)*2,setsar=1"
    preset = "veryfast" if (height or 720) <= 1280 else "superfast"
    cmd += ["-vf", vf, "-c:v", "libx264", "-profile:v", "main",
            "-level", "4.2", "-preset", preset]
    a_bps = 128000
    if target and dur:
        total_bps = target * 8 / dur
        # Low qualities: fixed 128k audio alone can exceed the shown
        # size (144p target was smaller than its audio track).
        a_bps = int(min(128000, max(32000, total_bps * 0.30)))
        v_bps = int(max(30000, total_bps - a_bps - 8000) * factor)
        cmd += ["-b:v", str(v_bps), "-maxrate", str(int(v_bps * 1.5)),
                "-bufsize", str(v_bps * 3)]
    else:
        cmd += ["-crf", "24", "-maxrate", "2500k", "-bufsize", "5000k"]
    cmd += ["-x264-params", "rc-lookahead=30",
            "-bf", "3", "-pix_fmt", "yuv420p",
            "-af", "aresample=async=1:first_pts=0",
            "-c:a", "aac", "-profile:a", "aac_low", "-b:a", str(a_bps),
            "-ar", "48000", "-ac", "2",
            "-movflags", "+faststart", path]
    return run(cmd, 900)

def download_uncached(url, fmt, outdir, target=0, dur=0, skip_direct=False):
    """Returns (filepath, mime). Server converts to H264+AAC-LC mp4 / mp3.
    A video is never served silent: if the picked copy has no audio track,
    the best audio is fetched separately and muxed in."""
    base = os.path.join(outdir, "out")
    src_url = url
    log = []
    _hit = RAW_CACHE.get(url)
    _alt = bool(_hit and _hit[1].get("_source") == "invidious")
    if ("youtube" in url or "youtu.be" in url) and yt_video_id(url):
        try:
            got = alt_youtube_download(url, fmt, outdir, target, dur, log)
            if got:
                return got
        except Exception as e:
            log.append(f"alt: {e}")
        print("alt youtube fallback: " + " | ".join(log), flush=True)
    if not skip_direct and not _alt and "instagram." not in url and "threads." not in url \
            and "tiktok" not in url.lower():
        try:
            got = direct_fast(url, fmt, outdir, target, dur, log)
            if got:
                return got
        except Exception as e:
            log.append(f"direct: {e}")
        print("direct fast fallback: " + " | ".join(log), flush=True)
    if "instagram." in url:
        try:
            got = instagram_heavy(url, fmt, outdir, log, target, dur) or instagram_download(url, fmt, outdir, log, target, dur)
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
        for factor in (0.97, 0.88, 0.78):
            if os.path.exists(path):
                os.remove(path)
            conv = convert_video(src, path, audio_src=audio_src,
                                 target=target, height=h, duration=dur,
                                 factor=factor)
            if conv.returncode != 0 or not os.path.exists(path):
                return False
            if target and os.path.getsize(path) > target:
                continue  # over shown size: re-encode lower, never serve over
            has_v, has_a, _ = streams(path)
            st = [x for x in probe(path) if x.get("codec_type") == "video"]
            # Never serve silent or wrong height/codec.
            return bool(has_v and has_a and st and st[0].get("height") == h
                        and st[0].get("codec_name") == "h264"
                        and mean_volume(path) > -80)
        return False

    # Strategy 1: exact-height video + best audio merged (normal case).
    src = fetch(f"bv[height={h}]+ba/b[height={h}]/bv[height<={h}]+ba/b[height<={h}]", "out")
    if src and streams(src)[0] and streams(src)[1] and try_convert(src):
        return path, "video/mp4"
    # Strategy 2: video-only copy + audio fetched separately. Instagram on
    # some IPs returns DASH video with NO audio format in bv+ba; the audio
    # then lives only in the combined copy, so extract from that too.
    vid = src if (src and streams(src)[0]) else fetch(f"bv[height<={h}]/b[height<={h}]/bv/b", "vid")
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

def download(url, fmt, outdir, skip_direct=False):
    """Exact-size + output cache wrapper. The size in /api/info is the
    target; whatever path produced the file, pad it to exactly that
    many bytes (or re-encode if over) so result MB == download MB.
    Cached output also makes resume/retry instant and Range-able."""
    target, dur = (0, 0)
    if "threads." not in url:
        try:
            target, dur = planned_size(url, fmt)
        except Exception as e:
            print(f"planned size failed: {e}", flush=True)
    os.makedirs(OUT_DIR, exist_ok=True)
    key = hashlib.sha256(f"{url}|{fmt}|{target}".encode()).hexdigest()
    cached = os.path.join(OUT_DIR, key + ".bin")
    meta = cached + ".json"
    if os.path.exists(cached) and os.path.exists(meta) \
            and time.time() - os.path.getmtime(cached) < OUT_TTL \
            and (not target or os.path.getsize(cached) == target):
        mime = json.load(open(meta)).get("mime", "video/mp4")
        dest = os.path.join(outdir, "cached" + (".mp3" if mime == "audio/mpeg" else ".mp4"))
        shutil.copyfile(cached, dest)
        return dest, mime
    path, mime = download_uncached(url, fmt, outdir, target, dur, skip_direct)
    if mime == "audio/mpeg" and target:
        # Normalise to the promised bitrate: yt-dlp kept TikTok's
        # source 128k for both HD (192k) and Normal (96k), so Normal
        # came out over the shown size. Cap by target/actual duration
        # so the result always fits, then pad exact.
        want = 192 if fmt == "audio-hd" else 96
        d = streams(path)[2] or dur
        cap = int((target * 8 / d) / 1000 * 0.999) if d else want  # 0.97 dropped 96k->80k, 192k->160k
        br = max(32, min(want, cap))
        # libmp3lame only does standard rates; 93k silently became 80k.
        br = max([b for b in (32, 40, 48, 56, 64, 80, 96, 112, 128,
                              160, 192, 224, 256, 320) if b <= br] or [32])
        cur = 0
        for st in probe(path):
            if st.get("codec_type") == "audio":
                cur = int(st.get("bit_rate") or 0) // 1000
        if abs(cur - br) > max(4, br * 0.05) or os.path.getsize(path) > target:
            for factor in (1.0, 0.92, 0.84, 0.76):
                fixed = os.path.join(outdir, "fixed.mp3")
                r = run(["ffmpeg", "-y", "-i", path, "-map", "0:a:0", "-vn",
                         "-c:a", "libmp3lame", "-b:a",
                         f"{max(32, int(br * factor))}k", fixed], 600)
                if r.returncode == 0 and os.path.exists(fixed) \
                        and 10000 <= os.path.getsize(fixed) <= target \
                        and mean_volume(fixed) > -80:
                    path = fixed
                    break
            else:
                raise RuntimeError("audio could not be made to the shown size")
    elif target and os.path.getsize(path) > target:
        fixed = os.path.join(outdir, "fixed.mp4")
        hh = int(fmt.split("-")[1]) if fmt.startswith("video-") else 0
        r = convert_video(path, fixed, target=target, height=hh,
                          duration=dur, factor=0.88)
        if r.returncode == 0 and os.path.exists(fixed) \
                and os.path.getsize(fixed) <= target:
            path = fixed
    if target and not pad_exact(path, target, mime):
        raise RuntimeError("file could not be made to the shown size")
    try:
        shutil.copyfile(path, cached)
        json.dump({"mime": mime}, open(meta, "w"))
        # prune old cache
        for fn in os.listdir(OUT_DIR):
            fp = os.path.join(OUT_DIR, fn)
            if time.time() - os.path.getmtime(fp) > OUT_TTL:
                os.remove(fp)
    except Exception:
        pass
    return path, mime

def prepare_stream(url, fmt):
    """Cobalt-style tunnel: stream ffmpeg output as it is produced so
    first byte arrives in seconds instead of after whole-file convert.
    Content-Length is the exact shown size; final pad makes bytes match.
    Returns dict or None (caller falls back to file preparation)."""
    if "instagram." in url or "threads." in url or "tiktok" in url.lower() \
            or "youtube" in url or "youtu.be" in url:
        # TikTok v6.6 + YouTube v7.1: file path only. Pipe-stream
        # dies mid-file AFTER headers (live cut ~0.6MB/5.0MB), and
        # once headers are sent there is no retry. File path
        # downloads+converts+verifies exact size before headers.
        return None
    try:
        target, dur = planned_size(url, fmt)
    except Exception:
        return None
    hit = RAW_CACHE.get(url)
    if not target or not hit or time.time() - hit[0] >= INFO_TTL:
        return None
    if hit[1].get("_source") == "invidious":
        return None  # file path: range chunks + exact verify pre-headers
    fmts = [f for f in (hit[1].get("formats") or [])
            if (f.get("protocol") or "").startswith("http") and f.get("url")]
    if "youtube" in url or "youtu.be" in url:
        # Direct googlevideo URLs 403 from datacenter IPs (live 502);
        # yt-dlp itself can fetch them, so pipe yt-dlp -> ffmpeg and
        # stream that. Pre-read in stream_spec still protects headers,
        # and failure falls back to the yt-dlp file path.
        if not dur:
            return None
        yt = [YTDLP, "--js-runtimes",
              NODE_BIN if "/" not in NODE_BIN else f"node:{NODE_BIN}"] + YT_CLIENT_USED.get(url, []) + \
             ["--no-playlist", "--no-warnings", "--no-progress",
              "--concurrent-fragments", "4", "--retries", "3",
              "--fragment-retries", "3", "--socket-timeout", "20"]
        if fmt.startswith("audio"):
            br = "192" if fmt == "audio-hd" else "96"
            return {"pipe_cmd": yt + ["-f", "ba[ext=m4a]/ba/bestaudio",
                                      "-o", "-", url],
                    "cmd": ["ffmpeg", "-y", "-i", "pipe:0", "-map", "0:a:0",
                            "-vn", "-c:a", "libmp3lame", "-b:a", br + "k",
                            "-f", "mp3", "pipe:1"],
                    "mime": "audio/mpeg", "target": target}
        h = int(fmt.split("-")[1])
        total_bps = target * 8 / dur
        a_bps = int(min(128000, max(32000, total_bps * 0.30)))
        v_bps = int(max(30000, total_bps - a_bps - 8000) * 0.90)
        return {"pipe_cmd": yt + ["-f",
                                  f"bv[height={h}]+ba/b[height={h}]/bv[height<={h}]+ba/b[height<={h}]",
                                  "--merge-output-format", "mkv",
                                  "-o", "-", url],
                "cmd": ["ffmpeg", "-y", "-i", "pipe:0",
                        "-map", "0:v:0", "-map", "0:a:0",
                        "-vf", f"scale=-2:{h},setsar=1", "-c:v", "libx264",
                        "-profile:v", "main", "-level", "4.2",
                        "-preset", "veryfast" if h <= 1280 else "superfast",
                        "-b:v", str(v_bps),
                        "-maxrate", str(int(v_bps * 1.5)),
                        "-bufsize", str(v_bps * 3),
                        "-x264-params", "rc-lookahead=30",
                        "-bf", "3", "-pix_fmt", "yuv420p",
                        "-af", "aresample=async=1:first_pts=0",
                        "-c:a", "aac", "-profile:a", "aac_low",
                        "-b:a", str(a_bps), "-ar", "48000", "-ac", "2",
                        "-movflags",
                        "frag_keyframe+empty_moov+default_base_moof",
                        "-frag_duration", "2000000", "-f", "mp4", "pipe:1"],
                "mime": "video/mp4", "target": target}
    if fmt.startswith("audio"):
        br = "192" if fmt == "audio-hd" else "96"
        cands = sorted([f for f in fmts if f.get("acodec") not in (None, "none")],
                       key=lambda f: (f.get("vcodec") in (None, "none"),
                                      f.get("abr") or f.get("tbr") or 0), reverse=True)
        if not cands:
            return None
        f = cands[0]
        cmd = ["ffmpeg", "-y"] + header_args(f) + ["-i", f["url"],
               "-map", "0:a:0", "-vn", "-c:a", "libmp3lame",
               "-b:a", br + "k", "-f", "mp3", "pipe:1"]
        return {"cmd": cmd, "mime": "audio/mpeg", "target": target}
    h = int(fmt.split("-")[1])
    vids = [f for f in fmts if f.get("height") == h
            and f.get("vcodec") not in (None, "none")]
    if not vids:
        return None
    vids.sort(key=lambda f: ((f.get("vcodec") or "").startswith(("avc", "h264")),
                             f.get("acodec") not in (None, "none"),
                             f.get("tbr") or 0), reverse=True)
    auds = sorted([f for f in fmts if f.get("acodec") not in (None, "none")
                   and f.get("vcodec") in (None, "none")],
                  key=lambda f: f.get("abr") or f.get("tbr") or 0, reverse=True)
    vf = vids[0]
    af = None if vf.get("acodec") not in (None, "none") else (auds[0] if auds else None)
    if vf.get("acodec") in (None, "none") and not af:
        return None
    cmd = ["ffmpeg", "-y"] + header_args(vf) + ["-i", vf["url"]]
    if af:
        cmd += header_args(af) + ["-i", af["url"],
                                   "-map", "0:v:0", "-map", "1:a:0", "-shortest"]
    else:
        cmd += ["-map", "0:v:0", "-map", "0:a:0"]
    copy_ok = (vf.get("vcodec") or "").startswith(("avc", "h264")) and \
        ((af or vf).get("acodec") or "").startswith(("mp4a", "aac")) and \
        (vf.get("width") or 0) % 2 == 0
    # Copy only when known source size fits target; otherwise ABR encode.
    src_size = est_size(vf, dur) + (est_size(af, dur) if af else 0)
    if copy_ok and src_size and src_size <= target:
        cmd += ["-c", "copy"]
    else:
        total_bps = target * 8 / dur if dur else 1000000
        a_bps = int(min(128000, max(32000, total_bps * 0.30)))
        v_bps = int(max(30000, total_bps - a_bps - 8000) * 0.90)
        cmd += ["-vf", f"scale=-2:{h},setsar=1", "-c:v", "libx264",
                "-profile:v", "main", "-level", "4.2",
                "-preset", "veryfast" if h <= 1280 else "superfast",
                "-b:v", str(v_bps), "-maxrate", str(int(v_bps * 1.5)),
                "-bufsize", str(v_bps * 3),
                "-x264-params", "rc-lookahead=30",
                "-bf", "3", "-pix_fmt", "yuv420p",
                "-af", "aresample=async=1:first_pts=0",
                "-c:a", "aac", "-profile:a", "aac_low", "-b:a", str(a_bps),
                "-ar", "48000", "-ac", "2"]
    cmd += ["-movflags", "frag_keyframe+empty_moov+default_base_moof",
            "-frag_duration", "2000000", "-f", "mp4", "pipe:1"]
    return {"cmd": cmd, "mime": "video/mp4", "target": target}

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

    def stream_spec(self, url, fmt, spec):
        """Tunnel-stream, but prove ffmpeg can produce bytes BEFORE
        sending headers. Live v5.9 YouTube 502: some googlevideo URLs
        403 from the Railway IP, ffmpeg exited with zero output after
        headers were queued, the connection closed with no response,
        and the Railway proxy returned 502 upstream error. Now the
        first chunk is pre-read; failure before headers returns False
        and the caller falls back to the proven yt-dlp file path in
        the same request. Returns True once headers are sent."""
        target, mime = spec["target"], spec["mime"]
        os.makedirs(OUT_DIR, exist_ok=True)
        key = hashlib.sha256(f"{url}|{fmt}|{target}".encode()).hexdigest()
        cached = os.path.join(OUT_DIR, key + ".bin")
        tmp = cached + ".part"
        err = tempfile.TemporaryFile()
        pipe_proc = None
        if spec.get("pipe_cmd"):
            pipe_proc = subprocess.Popen(spec["pipe_cmd"],
                                         stdout=subprocess.PIPE, stderr=err)
            proc = subprocess.Popen(spec["cmd"], stdin=pipe_proc.stdout,
                                    stdout=subprocess.PIPE, stderr=err)
            pipe_proc.stdout.close()
        else:
            proc = subprocess.Popen(spec["cmd"], stdout=subprocess.PIPE,
                                    stderr=err)
        sent = 0
        buf = b""
        eof = False
        try:
            deadline = time.time() + 30
            while len(buf) < 65536 and not eof:
                remain = deadline - time.time()
                if remain <= 0:
                    break
                r, _, _ = select.select([proc.stdout], [], [],
                                        min(remain, 1.0))
                if r:
                    chunk = os.read(proc.stdout.fileno(), 131072)
                    if not chunk:
                        eof = True
                    else:
                        buf += chunk
                elif proc.poll() is not None:
                    chunk = os.read(proc.stdout.fileno(), 131072)
                    if chunk:
                        buf += chunk
                    else:
                        eof = True
            if eof:
                proc.wait(timeout=60)
            magic_ok = (buf[4:8] == b"ftyp") if mime == "video/mp4" else \
                (buf[:3] == b"ID3" or (len(buf) > 1 and buf[0] == 0xFF
                                       and (buf[1] & 0xE0) == 0xE0))
            if not buf or len(buf) > target or not magic_ok \
                    or (eof and (len(buf) < 10000 or proc.returncode != 0)):
                try: proc.kill()
                except Exception: pass
                if pipe_proc:
                    try: pipe_proc.kill()
                    except Exception: pass
                try: proc.wait(timeout=10)
                except Exception: pass
                err.seek(0)
                tail = err.read().decode("utf-8", "ignore").strip().splitlines()
                print(f"stream pre-read failed {fmt} bytes={len(buf)} "
                      f"rc={proc.returncode}: "
                      f"{tail[-1][:200] if tail else ''}", flush=True)
                return False
            self.send_response(200)
            self.send_header("Content-Type", mime)
            self.send_header("Accept-Ranges", "bytes")
            self.send_header("Content-Length", str(target))
            self.end_headers()
            with open(tmp, "wb") as cf:
                self.wfile.write(buf)
                cf.write(buf)
                sent = len(buf)
                while not eof:
                    chunk = proc.stdout.read(131072)
                    if not chunk:
                        break
                    if sent + len(chunk) > target:
                        proc.kill()
                        if pipe_proc:
                            try: pipe_proc.kill()
                            except Exception: pass
                        raise RuntimeError("stream over target size")
                    self.wfile.write(chunk)
                    cf.write(chunk)
                    sent += len(chunk)
            if not eof:
                proc.wait(timeout=60)
            if proc.returncode != 0 or sent < 10000:
                raise RuntimeError(f"stream ffmpeg rc={proc.returncode} sent={sent}")
            rem = target - sent
            if rem:
                if mime == "video/mp4" and rem >= 8:
                    pad = rem.to_bytes(4, "big") + b"free" + b"\0" * (rem - 8)
                else:
                    pad = b"\0" * rem
                self.wfile.write(pad)
                with open(tmp, "ab") as cf:
                    cf.write(pad)
            os.replace(tmp, cached)
            json.dump({"mime": mime}, open(cached + ".json", "w"))
            return True
        except Exception as e:
            try: proc.kill()
            except Exception: pass
            if pipe_proc:
                try: pipe_proc.kill()
                except Exception: pass
            try: os.remove(tmp)
            except Exception: pass
            print(f"stream failed {fmt}: {e}", flush=True)
            # Headers already sent with exact length: closing short makes
            # the app report incomplete instead of saving a partial file.
            self.close_connection = True
            return True
        finally:
            err.close()

    def do_POST(self):
        u = urllib.parse.urlparse(self.path)
        if u.path in ("/api/stats/ping", "/api/stats/restore",
                      "/api/announcements",
                      "/api/announcements/delete"):
            try:
                n = int(self.headers.get("Content-Length") or 0)
            except Exception:
                n = 0
            if n <= 0 or n > 65536:
                return self.send_json({"ok": False, "error": "bad size"}, 400)
            try:
                body = json.loads(self.rfile.read(n).decode("utf-8", "ignore"))
            except Exception:
                body = {}
            if u.path == "/api/stats/ping":
                return self.send_json(stats_ping(body))
            if u.path == "/api/stats/restore":
                key = (self.headers.get("X-Announce-Key")
                       or (body.get("key") if isinstance(body, dict) else ""))
                res = stats_restore(body, key)
                if res is None:
                    return self.send_json(
                        {"ok": False, "error": "unauthorized"}, 401)
                return self.send_json(res)
            key = (self.headers.get("X-Announce-Key")
                   or (body.get("key") if isinstance(body, dict) else ""))
            if u.path == "/api/announcements":
                res = announcement_create(body, key)
            else:
                res = announcement_delete(body, key)
            if res is None:
                return self.send_json({"ok": False, "error": "unauthorized"}, 401)
            return self.send_json(res, 200 if res.get("ok") else 400)
        if u.path != "/api/report":
            return self.send_json({"ok": False, "error": "not found"}, 404)
        ip = self.client_address[0] if self.client_address else "?"
        now = time.time()
        with REPORT_LOCK:
            hits = [t for t in REPORT_RATE.get(ip, []) if now - t < 3600]
            if len(hits) >= 20:
                return self.send_json({"ok": False, "error": "too many reports"}, 429)
            hits.append(now); REPORT_RATE[ip] = hits
        try:
            n = int(self.headers.get("Content-Length") or 0)
        except Exception:
            n = 0
        if n <= 0 or n > 65536:
            return self.send_json({"ok": False, "error": "bad report size"}, 400)
        try:
            rep = _clean_report(json.loads(self.rfile.read(n).decode("utf-8", "ignore")))
        except Exception:
            rep = None
        if not rep or not rep["error"].strip():
            return self.send_json({"ok": False, "error": "empty report"}, 400)
        try:
            store_report(rep)
        except Exception as e:
            print(f"report store failed: {e}", flush=True)
            return self.send_json({"ok": False, "error": "could not store report"}, 500)
        return self.send_json({"ok": True})

    def do_GET(self):
        u = urllib.parse.urlparse(self.path)
        q = urllib.parse.parse_qs(u.query)
        if u.path in ("/", "/health"):
            return self.send_json({"ok": True, "service": "Noorani Downloader", "version": "7.7", "pot": POT_OK, "pot_stage": POT_STAGE, "pot_ping": _pot_ping(), "pot_error": POT_ERROR[:300], "yt_dlp": yt_version(), "ffmpeg": ff_version()})
        if u.path == "/api/version":
            return self.send_json({"ok": True, "app": "Noorani Downloader",
                "version": "7.6", "version_code": 77,
                "download_url": "https://noorani-downloader-production.up.railway.app/api/app-download",
                "size": "about 309 KB",
                "changelog": ["Notification bell with full history - updates, downloads and announcements, unread badge",
                              "New Settings: every option opens on its own page",
                              "Urdu language option for the whole app",
                              "Clear marks on the bottom tabs so you always know where you are",
                              "History shows completed downloads only; Downloads is now in three clear parts",
                              "YouTube now tries three ways, so more videos download successfully",
                              "The app recovers by itself if the screen ever goes blank",
                              "Copied link is ready in the app when you open it - just tap Download"]})
        if u.path == "/api/announcements":
            return self.send_json(announcements_list())
        if u.path == "/api/stats":
            if not _admin_ok(q.get("key", [""])[0]):
                return self.send_json({"ok": False, "error": "unauthorized"}, 401)
            out = stats_summary()
            if q.get("full", [""])[0] == "1":
                with STATS_LOCK:
                    out["snapshot"] = _stats_load()
            return self.send_json(out)
        if u.path == "/api/app-download":
            target = stats_app_download()
            self.send_response(302)
            self.send_header("Location", target)
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        if u.path == "/api/reports":
            given = q.get("key", [""])[0]
            ok = bool(REPORT_KEY and given == REPORT_KEY) or \
                hashlib.sha256(given.encode()).hexdigest() == REPORT_READ_HASH or \
                _admin_ok(given)
            if not ok:
                return self.send_json({"ok": False, "error": "unauthorized"}, 401)
            try:
                limit = max(1, min(500, int(q.get("limit", ["100"])[0])))
            except Exception:
                limit = 100
            return self.send_json({"ok": True, "reports": list_reports(limit)})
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
                # v6.4 internal auto-retry: a transient block on the
                # first attempt (stream pre-read + file fallback both
                # failing) used to return 500 at 0% and only the app
                # Retry tap succeeded. Retry the whole attempt here,
                # before headers, so the first tap succeeds. Planned
                # size cache is kept, so exact shown bytes never move.
                last_err = None
                with LOCK:
                    for attempt in range(1, 4):
                        headers_sent = False
                        try:
                            spec = None
                            # Cached file (Range/resume) wins; else stream.
                            try:
                                _t, _d = planned_size(url, fmt)
                                _key = hashlib.sha256(
                                    f"{url}|{fmt}|{_t}".encode()).hexdigest()
                                _cached = os.path.join(OUT_DIR, _key + ".bin")
                                if not (os.path.exists(_cached)
                                        and time.time()
                                        - os.path.getmtime(_cached) < OUT_TTL
                                        and (not _t or os.path.getsize(_cached) == _t)):
                                    spec = prepare_stream(url, fmt)
                            except Exception as e:
                                print(f"stream prep failed: {e}", flush=True)
                            with tempfile.TemporaryDirectory() as td:
                                if spec and self.stream_spec(url, fmt, spec):
                                    return
                                # TikTok CDN direct URLs 403; skip straight
                                # to the yt-dlp file path (v6.6).
                                skip_direct = bool(spec) or attempt > 1 \
                                    or "tiktok" in url.lower()
                                # Stream failed before headers: proven
                                # yt-dlp file path, same exact size.
                                path, mime = download(
                                    url, fmt, td, skip_direct=skip_direct)
                                size = os.path.getsize(path)
                                start, end = 0, size - 1
                                rng = self.headers.get("Range") or ""
                                m = re.match(r"bytes=(\d+)-(\d*)", rng)
                                if m:
                                    start = min(int(m.group(1)), size - 1)
                                    if m.group(2):
                                        end = min(int(m.group(2)), size - 1)
                                headers_sent = True
                                self.send_response(206 if m else 200)
                                self.send_header("Content-Type", mime)
                                self.send_header("Accept-Ranges", "bytes")
                                if m:
                                    self.send_header(
                                        "Content-Range",
                                        f"bytes {start}-{end}/{size}")
                                self.send_header("Content-Length",
                                                 str(end - start + 1))
                                self.end_headers()
                                with open(path, "rb") as fh:
                                    fh.seek(start)
                                    left = end - start + 1
                                    while left > 0:
                                        chunk = fh.read(min(262144, left))
                                        if not chunk:
                                            break
                                        self.wfile.write(chunk)
                                        left -= len(chunk)
                            return
                        except Exception as e:
                            if headers_sent:
                                # Already streaming to the app; a retry
                                # would corrupt the response.
                                print(f"download send failed {fmt}: {e}",
                                      flush=True)
                                self.close_connection = True
                                return
                            last_err = e
                            print(f"download attempt {attempt}/3 failed "
                                  f"{fmt}: {str(e)[:200]}", flush=True)
                            if attempt < 3:
                                # Forget the remembered YouTube client so
                                # the next attempt rotates clients; keep
                                # RAW/planned cache (exact shown size).
                                YT_CLIENT_USED.pop(url, None)
                                ensure_pot()
                                time.sleep(2)
                raise last_err or RuntimeError("download failed")
        except Exception as e:
            print(f"request failed: {str(e)[:300]}", flush=True)
            return self.send_json({"ok": False, "error": clean_error(str(e), url)}, 500)
        return self.send_json({"ok": False, "error": "not found"}, 404)

def _node_major(node):
    try:
        return int(run([node, "-v"], 15).stdout.strip().lstrip("v").split(".")[0])
    except Exception:
        return 0

def _pot_ping():
    try:
        import urllib.request
        with urllib.request.urlopen("http://127.0.0.1:4416/ping",
                                    timeout=3) as r:
            return r.status == 200
    except Exception:
        return False

def ensure_pot():
    """Restart the POT server if it died after warm-up (512MB tier);
    POT_OK alone would otherwise stay stale-true in /health."""
    global POT_PROC, POT_OK
    if not POT_SRV or _pot_ping():
        return
    try:
        base = os.path.join(tempfile.gettempdir(), "noorani-pot")
        log = open(os.path.join(base, "pot.log"), "ab")
        POT_PROC = subprocess.Popen(
            [NODE_BIN, "build/main.js", "--port", "4416"], cwd=POT_SRV,
            stdout=log, stderr=log,
            env=dict(os.environ, NODE_OPTIONS="--max-old-space-size=256"))
        for _ in range(20):
            time.sleep(1)
            if _pot_ping():
                POT_OK = True
                print("pot server restarted", flush=True)
                return
    except Exception as e:
        print(f"pot restart failed: {e}", flush=True)

def setup_pot():
    """Install yt-dlp-ejs + bgutil PO-token provider (no cookies) and
    run its HTTP server on 127.0.0.1:4416. Self-contained in server.py
    so only this file needs replacing on GitHub. Portable Node 22 is
    fetched when the image Node is older (bgutil needs >=22).
    v6.3 light install: --ignore-scripts --omit=dev skips the native
    canvas build (jsdom-optional, token mints without it) and the
    eslint/prettier devDeps that sank v6.2 on the 512MB slim image;
    typescript alone is fetched to run tsc. Every step is checked and
    /health reports pot_stage/pot_error instead of a silent false."""
    global POT_OK, NODE_BIN, POT_STAGE, POT_ERROR, POT_PROC, POT_SRV
    def stage(name):
        global POT_STAGE
        POT_STAGE = name
        print(f"pot setup: {name}", flush=True)
    def checked(cmd, timeout, cwd=None, env=None):
        r = subprocess.run(cmd, cwd=cwd, env=env, capture_output=True,
                           text=True, timeout=timeout)
        if r.returncode != 0:
            tail = (r.stderr or r.stdout or "").strip()[-400:]
            raise RuntimeError(f"{cmd[0]} rc={r.returncode}: {tail}")
        return r
    try:
        stage("pip")
        # Plugin + ejs are required; yt-dlp update and instaloader are
        # best-effort so their failure cannot sink the POT setup.
        checked([sys.executable, "-m", "pip", "install", "--quiet",
                 "--no-cache-dir", "--break-system-packages", "yt-dlp-ejs",
                 "bgutil-ytdlp-pot-provider==1.3.2"], 600)
        for extra in (["-U", "yt-dlp"], ["instaloader"]):
            try:
                run([sys.executable, "-m", "pip", "install", "--quiet",
                     "--no-cache-dir", "--break-system-packages"] + extra, 600)
            except Exception as e:
                print(f"optional pip {extra} failed: {e}", flush=True)
        print("yt-dlp + ejs + pot plugin updated", flush=True)
        base = os.path.join(tempfile.gettempdir(), "noorani-pot")
        os.makedirs(base, exist_ok=True)
        stage("node")
        node = shutil.which("node") or "node"
        if _node_major(node) < 22:
            import platform, tarfile, urllib.request
            arch = "arm64" if platform.machine() in ("aarch64", "arm64") else "x64"
            name = f"node-v22.14.0-linux-{arch}"
            dest = os.path.join(base, name)
            if not os.path.exists(os.path.join(dest, "bin", "node")):
                tgz = os.path.join(base, "node.tgz")
                urllib.request.urlretrieve(
                    f"https://nodejs.org/dist/v22.14.0/{name}.tar.gz", tgz)
                with tarfile.open(tgz) as tf:
                    tf.extractall(base)
            node = os.path.join(dest, "bin", "node")
        NODE_BIN = node
        srv = os.path.join(base, "bgutil-ytdlp-pot-provider-1.3.2", "server")
        if not os.path.exists(os.path.join(srv, "build", "main.js")):
            stage("download")
            import tarfile, urllib.request
            tgz = os.path.join(base, "bgutil.tgz")
            urllib.request.urlretrieve(
                "https://codeload.github.com/Brainicism/"
                "bgutil-ytdlp-pot-provider/tar.gz/refs/tags/1.3.2", tgz)
            with tarfile.open(tgz) as tf:
                tf.extractall(base)
            npm = (os.path.join(os.path.dirname(node), "npm")
                   if os.path.exists(os.path.join(os.path.dirname(node), "npm"))
                   else shutil.which("npm") or "npm")
            env = dict(os.environ, PATH=os.path.dirname(node) + ":" +
                       os.environ.get("PATH", ""),
                       NODE_OPTIONS="--max-old-space-size=256")
            stage("npm-ci")
            checked([npm, "ci", "--silent", "--ignore-scripts",
                     "--omit=dev", "--no-audit", "--no-fund"],
                    900, cwd=srv, env=env)
            stage("typescript")
            checked([npm, "install", "--silent", "--ignore-scripts",
                     "--no-save", "--no-audit", "--no-fund",
                     "typescript@6.0.3"], 600, cwd=srv, env=env)
            stage("tsc")
            checked([os.path.join(srv, "node_modules", ".bin", "tsc")],
                    300, cwd=srv, env=env)
        stage("start")
        log = open(os.path.join(base, "pot.log"), "ab")
        POT_SRV = srv
        proc = POT_PROC = subprocess.Popen([node, "build/main.js", "--port", "4416"],
                                cwd=srv, stdout=log, stderr=log,
                                env=dict(os.environ,
                                         NODE_OPTIONS="--max-old-space-size=256"))
        import urllib.request
        for _ in range(30):
            time.sleep(1)
            try:
                with urllib.request.urlopen(
                        "http://127.0.0.1:4416/ping", timeout=5) as r:
                    if r.status == 200:
                        break
            except Exception:
                if proc.poll() is not None:
                    log.flush()
                    tail = open(os.path.join(base, "pot.log"),
                                errors="ignore").read()[-400:]
                    raise RuntimeError(f"pot server exited: {tail}")
        else:
            raise RuntimeError("pot server did not answer ping")
        # Warm the integrity token: first mint is slow enough that the
        # plugin times out, later tokens are fast. Retry once; the
        # server answering ping already helps even if warm-up fails.
        stage("warm")
        last = None
        for _ in range(2):
            try:
                req = urllib.request.Request(
                    "http://127.0.0.1:4416/get_pot",
                    data=json.dumps({"content_binding": "ZMHfoUe-i1A"}).encode(),
                    headers={"Content-Type": "application/json"})
                with urllib.request.urlopen(req, timeout=120) as r:
                    POT_OK = b"poToken" in r.read()
                if POT_OK:
                    break
            except Exception as e:
                last = e
                time.sleep(2)
        if not POT_OK and last is not None:
            POT_ERROR = f"warm: {last}"[:300]
        stage("ready" if POT_OK else "warm-failed")
        print(f"PO-token provider ready: {POT_OK}", flush=True)
    except Exception as e:
        POT_ERROR = f"{POT_STAGE}: {e}"[:300]
        print(f"PO-token setup failed (ejs/clients still tried): {e}",
              flush=True)
    finally:
        POT_READY.set()

def update_ytdlp():
    setup_pot()

if __name__ == "__main__":
    if YTDLP == "yt-dlp" and os.environ.get("UPDATE_YTDLP", "1") != "0":
        threading.Thread(target=update_ytdlp, daemon=True).start()
    print(f"Noorani Downloader server on :{PORT}", flush=True)
    ThreadingHTTPServer(("0.0.0.0", PORT), H).serve_forever()
