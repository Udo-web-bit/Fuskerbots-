"""One download job in its own process.  main.py spawns:  python worker.py   (job JSON on stdin)

Why a separate process: a hung/crashing extractor, ffmpeg or a memory spike can only kill THIS job.
It is also killable on cancel/stall. Talks to main.py with JSON lines on stdout:

  {"e":"info","title":..,"thumb":..,"duration":..,"uploader":..}
  {"e":"progress","pct":0-100,"done":bytes,"total":bytes,"speed":B/s,"eta":s}
  {"e":"phase","p":"processing"}
  {"e":"done","files":[{"path":..,"size":..}],"title":..,"duration":..,"width":..,"height":..}
  {"e":"error","raw":"..","log":[..]}
"""
from __future__ import annotations

import html as _html
import json
import os
import re
import shutil
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

# ---- stdout is reserved for events; anything else goes to stderr ----------------------------
_OUT = os.fdopen(os.dup(1), "w", buffering=1, encoding="utf-8")
sys.stdout = sys.stderr


def emit(**kw) -> None:
    try:
        _OUT.write(json.dumps(kw, default=str, ensure_ascii=False) + "\n")
        _OUT.flush()
    except Exception:
        pass


try:
    os.nice(5)
except Exception:
    pass

UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/131.0.0.0 Safari/537.36"
)
SKIP_EXT = {".part", ".ytdl", ".json", ".vtt", ".srt", ".description", ".temp", ".webp.part"}
LOG: list[str] = []


def note(level: str, msg: object) -> None:
    if len(LOG) < 500:
        LOG.append(f"[{level}] {str(msg)[:700]}")


class YLog:
    def debug(self, m): note("debug", m)
    def info(self, m): note("info", m)
    def warning(self, m): note("warn", m)
    def error(self, m): note("error", m)


# ---------------------------------------------------------------------------------------------
# yt-dlp path
# ---------------------------------------------------------------------------------------------
class Progress:
    """Turns yt-dlp hooks into throttled events with an overall percentage."""

    def __init__(self, parts: int) -> None:
        self.parts = max(1, parts)
        self.finished = 0
        self.cur_file = None
        self.last = 0.0
        self.pct = 0.0

    def hook(self, d: dict) -> None:
        st = d.get("status")
        fn = d.get("filename")
        if fn != self.cur_file:
            self.cur_file = fn
        if st == "downloading":
            total = d.get("total_bytes") or d.get("total_bytes_estimate") or 0
            done = d.get("downloaded_bytes") or 0
            frac = (done / total) if total else 0.0
            self.pct = min(99.0, (self.finished + min(frac, 1.0)) / self.parts * 100)
            now = time.monotonic()
            if now - self.last >= 0.6:
                self.last = now
                emit(e="progress", pct=round(self.pct, 1), done=done, total=total,
                     speed=d.get("speed"), eta=d.get("eta"))
        elif st == "finished":
            self.finished += 1
            self.pct = min(99.0, self.finished / self.parts * 100)
            emit(e="progress", pct=round(self.pct, 1))


def fmt_string(audio: bool, small: bool, max_mb: int, max_h: int) -> str:
    if audio:
        return "ba/b"
    if small:
        return "wv*+wa/w"
    m = max_mb * 1024 * 1024
    return f"bv*[height<=?{max_h}][filesize<?{m}]+ba/b[height<=?{max_h}][filesize<?{m}]/b"


def ydl_attempt(job: dict, url: str, outdir: Path, *, small: bool, impersonate: bool) -> list[Path]:
    import yt_dlp

    audio = job["audio"]
    fmt = fmt_string(audio, small, job["max_mb"], int(job.get("height") or job["max_h"]))
    note("info", f"yt-dlp attempt: small={small} impersonate={impersonate} fmt={fmt} url={url}")
    opts: dict = {
        "outtmpl": str(outdir / "%(autonumber)03d_%(id).50s.%(ext)s"),
        "logger": YLog(),
        "quiet": True,
        "noprogress": True,
        "format": fmt,
        "format_sort": ["res", "ext:mp4:m4a"],
        "merge_output_format": "mp4",
        "noplaylist": not job["playlist"],
        "playlistend": 10,
        "socket_timeout": 25,
        "retries": 3,
        "extractor_retries": 2,
        "fragment_retries": 5,
        "concurrent_fragment_downloads": 8,
        "restrictfilenames": True,
        "max_filesize": job["max_mb"] * 1024 * 1024,
        "verbose": bool(job.get("verbose")),
    }
    ck = job.get("cookies")
    if ck and Path(ck).exists():
        opts["cookiefile"] = ck
    if audio:
        opts["postprocessors"] = [{"key": "FFmpegExtractAudio", "preferredcodec": "mp3", "preferredquality": "192"}]
    if impersonate:
        from yt_dlp.networking.impersonate import ImpersonateTarget

        opts["impersonate"] = ImpersonateTarget("chrome")

    with yt_dlp.YoutubeDL(opts) as ydl:
        info = ydl.extract_info(url, download=False)
        if not info:
            raise yt_dlp.utils.DownloadError("yt-dlp returned no info")
        entry = info
        parts = 1
        if info.get("_type") == "playlist":
            entries = [x for x in (info.get("entries") or []) if x]
            info["entries"] = entries
            entry = entries[0] if entries else {}
            parts = sum(len(x.get("requested_formats") or [1]) for x in entries) or 1
        else:
            parts = len(info.get("requested_formats") or [1])
        thumb = pick_thumb(entry) or info.get("thumbnail")
        emit(e="info", title=(entry.get("title") or info.get("title") or "").strip(),
             thumb=thumb, duration=entry.get("duration"), uploader=entry.get("uploader") or entry.get("channel"),
             width=entry.get("width"), height=entry.get("height"), count=parts)
        prog = Progress(parts)
        ydl.add_progress_hook(prog.hook)
        ydl.add_postprocessor_hook(lambda d: emit(e="phase", p="processing") if d.get("status") == "started" else None)
        ydl.process_ie_result(info, download=True)
        job["_meta"] = {
            "title": (entry.get("title") or info.get("title") or "").strip(),
            "duration": entry.get("duration"), "width": entry.get("width"), "height": entry.get("height"),
        }
    return collect(outdir)


def media_meta(path: Path, outdir: Path, idx: int) -> dict:
    """Real width/height/duration (ffprobe) + a Telegram-ready thumbnail + faststart for streaming."""
    meta: dict = {}
    ext = path.suffix.lower()
    try:
        p = subprocess.run(
            ["ffprobe", "-v", "error", "-select_streams", "v:0", "-show_entries",
             "stream=width,height:format=duration", "-of", "json", str(path)],
            capture_output=True, text=True, timeout=40)
        j = json.loads(p.stdout or "{}")
        st = (j.get("streams") or [{}])[0]
        if st.get("width") and st.get("height"):
            meta["w"], meta["h"] = int(st["width"]), int(st["height"])
        dur = (j.get("format") or {}).get("duration")
        if dur:
            meta["d"] = int(float(dur))
    except Exception as e:  # noqa: BLE001
        note("warn", f"ffprobe failed: {e}")
    if ext in (".mp4", ".m4v", ".mov") and path.stat().st_size <= int(os.environ.get("FASTSTART_MAX_MB", "800")) * 1048576:
        tmp = path.with_suffix(".fs.tmp.mp4")
        try:
            emit(e="phase", p="processing")
            r = subprocess.run(["ffmpeg", "-y", "-loglevel", "error", "-i", str(path), "-c", "copy",
                                "-movflags", "+faststart", str(tmp)], capture_output=True, text=True, timeout=300)
            if r.returncode == 0 and tmp.exists() and tmp.stat().st_size > 1000:
                tmp.replace(path)
            else:
                note("warn", f"faststart failed: {r.stderr[-200:]}")
        except Exception as e:  # noqa: BLE001
            note("warn", f"faststart error: {e}")
        finally:
            tmp.unlink(missing_ok=True)
    if ext in (".mp4", ".m4v", ".mov", ".mkv", ".webm") and meta.get("w"):
        tdir = outdir / ".thumbs"
        tdir.mkdir(exist_ok=True)
        thumb = tdir / f"{idx:03d}.jpg"
        at = min(3.0, max(0.0, meta.get("d", 0) * 0.1))
        for q in ("5", "12", "20"):
            try:
                subprocess.run(["ffmpeg", "-y", "-loglevel", "error", "-ss", f"{at:.2f}", "-i", str(path),
                                "-frames:v", "1", "-vf", "scale=320:320:force_original_aspect_ratio=decrease",
                                "-q:v", q, str(thumb)], capture_output=True, timeout=60)
            except Exception:  # noqa: BLE001
                break
            if thumb.exists() and 0 < thumb.stat().st_size <= 195_000:
                meta["thumb"] = str(thumb)
                break
    return meta


def collect(outdir: Path) -> list[Path]:
    return sorted(p for p in outdir.iterdir() if p.is_file() and p.suffix.lower() not in SKIP_EXT)


# ---------------------------------------------------------------------------------------------
# Direct downloads (fallbacks for Pinterest images and TikTok when the extractor is blocked)
# ---------------------------------------------------------------------------------------------
class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *a, **k):
        return None


_OPENER = urllib.request.build_opener(_NoRedirect)


def http_get(url: str, *, data: bytes | None = None, timeout: int = 25, headers: dict | None = None):
    """urlopen that follows 301/302/303/307/308 itself (Python 3.10 chokes on 308)."""
    h = {"User-Agent": UA, "Accept-Language": "en-US,en;q=0.9"}
    h.update(headers or {})
    for _ in range(8):
        req = urllib.request.Request(url, data=data, headers=h)
        try:
            return _OPENER.open(req, timeout=timeout)
        except urllib.error.HTTPError as e:
            loc = e.headers.get("Location") if e.headers else None
            if e.code in (301, 302, 303, 307, 308) and loc:
                url = urllib.parse.urljoin(url, loc)
                if e.code in (301, 302, 303):
                    data = None
                continue
            raise
    raise RuntimeError("too many redirects")


def fetch_text(url: str, **kw) -> tuple[str, str]:
    with http_get(url, **kw) as r:
        raw = r.read(3_000_000)
        return raw.decode(r.headers.get_content_charset() or "utf-8", "replace"), r.geturl()


def direct_download(urls: list[str], outdir: Path, max_bytes: int, referer: str | None = None) -> list[Path]:
    out: list[Path] = []
    n = len(urls)
    for i, u in enumerate(urls):
        ext = Path(urllib.parse.urlparse(u).path).suffix.lower()
        if ext not in {".mp4", ".jpg", ".jpeg", ".png", ".webp", ".gif", ".mov", ".m4v"}:
            ext = ".mp4"
        dest = outdir / f"{i + 1:03d}_direct{ext}"
        last = 0.0
        with http_get(u, timeout=30, headers={"Referer": referer} if referer else None) as r, open(dest, "wb") as f:
            total = int(r.headers.get("Content-Length") or 0)
            if total and total > max_bytes:
                raise RuntimeError(f"File is larger than max-filesize ({total} > {max_bytes})")
            done = 0
            t0 = time.monotonic()
            while True:
                chunk = r.read(256 * 1024)
                if not chunk:
                    break
                f.write(chunk)
                done += len(chunk)
                if done > max_bytes:
                    raise RuntimeError("File is larger than max-filesize")
                now = time.monotonic()
                if now - last >= 0.6:
                    last = now
                    frac = (done / total) if total else 0.0
                    emit(e="progress", pct=round(min(99.0, (i + frac) / n * 100), 1), done=done, total=total,
                         speed=done / max(now - t0, 0.1), eta=None)
        out.append(dest)
    return out


def jsunescape(s: str) -> str:
    s = s.replace("\\u002F", "/").replace("\\/", "/").replace("\\u0026", "&").replace("&amp;", "&")
    return _html.unescape(s)


def _pin_best_video(vl: dict | None) -> str | None:
    vl = vl or {}
    best = None
    for k, v in vl.items():
        u = (v or {}).get("url") or ""
        if u.endswith(".mp4"):
            score = (v.get("width") or 0) * (v.get("height") or 0)
            if best is None or score > best[0]:
                best = (score, u)
    return best[1] if best else None


def pinterest_api(job: dict, url: str, outdir: Path) -> list[Path] | None:
    """Pinterest's own pin JSON: gives original images, carousels (up to 10) and story-pin pages."""
    _, final = fetch_text(url, timeout=20) if "pin.it" in url else ("", url)
    m = re.search(r"/pin/(\d+)", final) or re.search(r"/pin/(\d+)", url)
    if not m:
        return None
    pid = m.group(1)
    data = json.dumps({"options": {"id": pid, "field_set_key": "detailed"}, "context": {}})
    api = ("https://www.pinterest.com/resource/PinResource/get/?source_url=" + urllib.parse.quote(f"/pin/{pid}/")
           + "&data=" + urllib.parse.quote(data))
    with http_get(api, timeout=25, headers={"Accept": "application/json", "X-Requested-With": "XMLHttpRequest",
                                            "X-Pinterest-AppState": "active"}) as r:
        j = json.loads(r.read(4_000_000).decode("utf-8", "replace"))
    d = (j.get("resource_response") or {}).get("data") or {}
    if not d:
        note("warn", "pinterest api: empty data")
        return None
    title = (d.get("title") or d.get("grid_title") or d.get("seo_title") or d.get("description") or "").strip()
    urls: list[str] = []
    for slot in ((d.get("carousel_data") or {}).get("carousel_slots") or []):
        u = ((slot.get("images") or {}).get("orig") or {}).get("url")
        if u:
            urls.append(u)
    for page in ((d.get("story_pin_data") or {}).get("pages") or []):
        for blk in page.get("blocks") or []:
            v = _pin_best_video((blk.get("video") or {}).get("video_list"))
            if v:
                urls.append(v)
                continue
            u = (((blk.get("image") or {}).get("images") or {}).get("originals") or {}).get("url")
            if u:
                urls.append(u)
    if not urls:
        v = _pin_best_video((d.get("videos") or {}).get("video_list"))
        if v and not job["audio"]:
            urls = [v]
    if not urls:
        u = ((d.get("images") or {}).get("orig") or {}).get("url")
        if u:
            urls = [u]
    urls = list(dict.fromkeys(urls))[:10]
    if not urls:
        note("warn", "pinterest api: no media urls in pin json")
        return None
    thumb = next((u for u in urls if not u.endswith(".mp4")), None)
    emit(e="info", title=title, thumb=thumb, count=len(urls))
    note("info", f"pinterest api: {len(urls)} media url(s)")
    job["_meta"] = {"title": title}
    return direct_download(urls, outdir, job["max_mb"] * 1024 * 1024, referer="https://www.pinterest.com/")


def pinterest_fallback(job: dict, url: str, outdir: Path) -> list[Path]:
    """Image pins (and anything yt-dlp's extractor can't read)."""
    try:
        got = pinterest_api(job, url, outdir)
        if got:
            return got
    except Exception as e:  # noqa: BLE001  -> fall through to scraping the page
        note("warn", f"pinterest api failed: {type(e).__name__}: {e}")
        for p in outdir.iterdir():
            if p.is_file():
                p.unlink(missing_ok=True)
    page, final = fetch_text(url)
    note("info", f"pinterest fallback: fetched {final} ({len(page)} chars)")
    title = ""
    m = re.search(r'<meta[^>]+property="og:title"[^>]+content="([^"]*)"', page) or \
        re.search(r'<meta[^>]+content="([^"]*)"[^>]+property="og:title"', page)
    if m:
        title = jsunescape(m.group(1))
    mp4 = re.findall(r'https:[\\/]+v1\.pinimg\.com[\\/]+videos[\\/][^"\\]*?\.mp4', page.replace("\\u002F", "/"))
    mp4 = [jsunescape(x) for x in mp4]
    m3u8 = [jsunescape(x) for x in re.findall(r'https:[\\/]+[^"\s]*?pinimg\.com[^"\s]*?\.m3u8', page.replace("\\u002F", "/"))]
    img = None
    for pat in (r'<meta[^>]+property="og:image"[^>]+content="([^"]+)"',
                r'<meta[^>]+content="([^"]+)"[^>]+property="og:image"'):
        m = re.search(pat, page)
        if m:
            img = jsunescape(m.group(1))
            break
    emit(e="info", title=title, thumb=img, count=1)
    max_bytes = job["max_mb"] * 1024 * 1024
    if mp4 and not job["audio"]:
        best = sorted(mp4, key=lambda s: (("720p" in s), ("1080p" in s)), reverse=True)[0]
        job["_meta"] = {"title": title}
        return direct_download([best], outdir, max_bytes, referer="https://www.pinterest.com/")
    if m3u8 and not job["audio"]:
        dest = outdir / "001_pin.mp4"
        emit(e="phase", p="processing")
        note("info", f"ffmpeg hls: {m3u8[0]}")
        p = subprocess.run(["ffmpeg", "-y", "-loglevel", "error", "-i", m3u8[0], "-c", "copy", str(dest)],
                           capture_output=True, text=True, timeout=240)
        if p.returncode == 0 and dest.exists():
            job["_meta"] = {"title": title}
            return [dest]
        note("error", f"ffmpeg: {p.stderr[-500:]}")
    if img:
        big = re.sub(r"/(?:\d+x(?:\d+)?|[a-z]+_\d+x\d*)/", "/originals/", img, count=1)
        job["_meta"] = {"title": title}
        for cand in (big, img):
            try:
                return direct_download([cand], outdir, max_bytes, referer="https://www.pinterest.com/")
            except Exception as e:  # originals sometimes 403/404 -> use og:image size
                note("warn", f"image candidate failed {cand}: {e}")
    raise RuntimeError("Pinterest fallback: no video or image found on the pin page")


def tiktok_fallback(job: dict, url: str, outdir: Path) -> list[Path]:
    """Used only when yt-dlp is blocked from the VM's datacenter IP. Set TIKTOK_FALLBACK=0 to disable."""
    note("info", "tiktok fallback via public resolver")
    body = urllib.parse.urlencode({"url": url, "hd": 1}).encode()
    with http_get("https://www.tikwm.com/api/", data=body, timeout=25,
                  headers={"Content-Type": "application/x-www-form-urlencoded"}) as r:
        j = json.loads(r.read(2_000_000).decode("utf-8", "replace"))
    note("info", f"resolver code={j.get('code')} msg={j.get('msg')}")
    d = j.get("data") or {}
    if j.get("code") != 0 or not d:
        raise RuntimeError(f"resolver failed: {j.get('msg')}")

    def absu(u: str) -> str:
        return urllib.parse.urljoin("https://www.tikwm.com/", u)

    emit(e="info", title=(d.get("title") or "").strip(), thumb=absu(d["cover"]) if d.get("cover") else None,
         duration=d.get("duration"), uploader=(d.get("author") or {}).get("nickname"), count=1)
    job["_meta"] = {"title": (d.get("title") or "").strip(), "duration": d.get("duration")}
    max_bytes = job["max_mb"] * 1024 * 1024
    imgs = d.get("images") or []
    if imgs and not d.get("play"):
        return direct_download([absu(x) for x in imgs[:10]], outdir, max_bytes)
    if job["audio"] and d.get("music"):
        return direct_download([absu(d["music"])], outdir, max_bytes)
    play = d.get("hdplay") or d.get("play")
    if not play:
        raise RuntimeError("resolver returned no video url")
    try:
        return direct_download([absu(play)], outdir, max_bytes)
    except RuntimeError:
        if d.get("play") and d.get("play") != play:  # hd too big -> sd
            return direct_download([absu(d["play"])], outdir, max_bytes)
        raise


# ---------------------------------------------------------------------------------------------
# Probe: detect every quality a link offers (with sizes) WITHOUT downloading
# ---------------------------------------------------------------------------------------------
def _fsize(f: dict, dur: float) -> tuple[float | None, bool]:
    """(bytes, is_estimate)"""
    if f.get("filesize"):
        return float(f["filesize"]), False
    if f.get("filesize_approx"):
        return float(f["filesize_approx"]), True
    if f.get("tbr") and dur:
        return float(f["tbr"]) * 125.0 * dur, True
    return None, True


def quality_options(info: dict) -> tuple[list[dict], dict | None]:
    dur = float(info.get("duration") or 0)
    fmts = info.get("formats") or []
    audios = [f for f in fmts if f.get("vcodec") in (None, "none") and f.get("acodec") not in (None, "none")]
    best_a = max(audios, key=lambda f: f.get("abr") or f.get("tbr") or 0, default=None)
    a_size = _fsize(best_a, dur)[0] if best_a else None
    by_h: dict[int, dict] = {}
    for f in fmts:
        h = f.get("height")
        if not h or f.get("vcodec") in (None, "none"):
            continue
        size, est = _fsize(f, dur)
        has_audio = f.get("acodec") not in (None, "none")
        if size and not has_audio and a_size:
            size += a_size
        w = f.get("width") or 0
        p = min(h, w) if w else h  # portrait videos are labelled by the short side
        cur = by_h.get(h)
        tbr = f.get("tbr") or 0
        if cur is None or tbr > cur["tbr"]:
            by_h[h] = {"h": int(h), "p": int(p), "size": size, "est": est, "tbr": tbr}
    opts = sorted(by_h.values(), key=lambda o: o["h"], reverse=True)
    if len(opts) > 8:  # keep the menu phone-sized: always keep best and worst
        step = (len(opts) - 1) / 7
        opts = [opts[round(i * step)] for i in range(8)]
    for o in opts:
        o.pop("tbr", None)
    audio = None
    if best_a or dur:
        audio = {"size": (a_size * 1.0 if a_size else (dur * 24000 if dur else None)), "est": True}
    return opts, audio


def pick_thumb(info: dict) -> str | None:
    """Telegram is happiest with JPEG: prefer the largest .jpg, else whatever yt-dlp calls the thumbnail."""
    ths = [t for t in (info.get("thumbnails") or []) if t.get("url")]
    jpgs = [t for t in ths if re.search(r"\.jpe?g(\?|$)", t["url"], re.I)]
    if jpgs:
        best = max(jpgs, key=lambda t: (t.get("width") or 0) * (t.get("height") or 0) or t.get("preference", 0) or 0)
        if (best.get("width") or 0) > 1280:  # huge maxres is overkill for a preview
            mid = [t for t in jpgs if 300 <= (t.get("width") or 0) <= 1280]
            best = max(mid, key=lambda t: t.get("width") or 0) if mid else best
        return best["url"]
    return info.get("thumbnail") or (ths[-1]["url"] if ths else None)


def probe(job: dict) -> None:
    import yt_dlp

    opts: dict = {
        "logger": YLog(), "quiet": True, "noprogress": True, "noplaylist": True, "skip_download": True,
        "socket_timeout": 20, "retries": 2, "extractor_retries": 1, "verbose": bool(job.get("verbose")),
    }
    ck = job.get("cookies")
    if ck and Path(ck).exists():
        opts["cookiefile"] = ck
    with yt_dlp.YoutubeDL(opts) as ydl:
        info = ydl.extract_info(job["url"], download=False)
    if not info:
        raise RuntimeError("yt-dlp returned no info")
    if info.get("_type") == "playlist":
        entries = [x for x in (info.get("entries") or []) if x]
        info = entries[0] if entries else {}
    options, audio = quality_options(info)
    thumb = pick_thumb(info)
    emit(e="formats", title=(info.get("title") or "").strip(), thumb=thumb, duration=info.get("duration"),
         uploader=info.get("uploader") or info.get("channel"), options=options, audio=audio)


# ---------------------------------------------------------------------------------------------
# Orchestration
# ---------------------------------------------------------------------------------------------
STOP_EARLY = re.compile(r"private|sign in|log ?in|unavailable|removed|does not exist|\b404\b|geo|age[- ]restrict|deleted", re.I)


def vk_alt(url: str) -> str | None:
    p = urllib.parse.urlparse(url)
    h = (p.hostname or "").lower()
    if h in ("vk.com", "m.vk.com", "vk.ru", "m.vk.ru"):
        return urllib.parse.urlunparse(p._replace(netloc="vkvideo.ru"))
    return None


def build_plan(job: dict) -> list[tuple[str, callable]]:
    src, url = job["source"], job["url"]
    outdir = Path(job["outdir"])
    plan: list[tuple[str, callable]] = []

    def y(name, u=url, small=False, imp=False):
        plan.append((name, lambda: ydl_attempt(job, u, outdir, small=small, impersonate=imp)))

    if src == "tiktok":
        y("yt-dlp+impersonate", imp=True)
        y("yt-dlp plain")
        if os.environ.get("TIKTOK_FALLBACK", "1") != "0":
            plan.append(("tiktok resolver", lambda: tiktok_fallback(job, url, outdir)))
    elif src == "pinterest":
        y("yt-dlp")
        plan.append(("pinterest page", lambda: pinterest_fallback(job, url, outdir)))
    elif src == "vk":
        y("yt-dlp")
        alt = vk_alt(url)
        if alt:
            y("yt-dlp vkvideo.ru", u=alt)
        y("yt-dlp smallest", small=True)
    else:
        y("yt-dlp")
        if not job["audio"]:
            y("yt-dlp smallest", small=True)
    return plan


def main() -> None:
    job = json.loads(sys.stdin.read())
    if job.get("mode") == "probe":
        try:
            probe(job)
        except Exception as e:  # noqa: BLE001
            emit(e="error", raw=f"[probe] {type(e).__name__}: {e}", log=LOG)
        return
    outdir = Path(job["outdir"])
    outdir.mkdir(parents=True, exist_ok=True)
    max_bytes = job["max_mb"] * 1024 * 1024
    last_err = "no attempt ran"
    for name, fn in build_plan(job):
        emit(e="attempt", name=name)
        try:
            files = fn()
        except Exception as e:  # noqa: BLE001  (every failure is data for the admin report)
            last_err = f"[{name}] {type(e).__name__}: {e}"
            note("error", last_err)
            for p in outdir.iterdir():
                if p.is_file():
                    p.unlink(missing_ok=True)
            if STOP_EARLY.search(str(e)) and job["source"] not in ("tiktok", "pinterest"):
                break
            continue
        fits = [p for p in files if p.stat().st_size <= max_bytes]
        if fits:
            meta = job.get("_meta") or {}
            out_files = []
            for i, p in enumerate(fits, 1):
                m = media_meta(p, outdir, i)
                out_files.append({"path": str(p), "size": p.stat().st_size, **m})
            emit(e="done", files=out_files,
                 title=meta.get("title") or "", duration=meta.get("duration"),
                 width=meta.get("width"), height=meta.get("height"), via=name)
            return
        last_err = f"[{name}] File is larger than {job['max_mb']}MB"
        note("warn", last_err)
        for p in outdir.iterdir():
            if p.is_file():
                p.unlink(missing_ok=True)
    emit(e="error", raw=last_err, log=LOG)


if __name__ == "__main__":
    try:
        main()
    except BaseException as e:  # noqa: BLE001
        import traceback

        emit(e="error", raw=f"worker crashed: {type(e).__name__}: {e}", log=LOG + traceback.format_exc().splitlines())
    finally:
        shutil.rmtree(Path.home() / ".cache" / "yt-dlp" / "tmp", ignore_errors=True)
