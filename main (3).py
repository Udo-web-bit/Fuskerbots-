"""Downloader bots — main.py runs every bot (worker.py does the yt-dlp work, one process per job).

    python main.py youtube | instagram | tiktok | facebook | twitter | pinterest | vk | redgifs | admin

Each bot is its own process / token (systemd instance dlbot@<name>). Config via env (.env).
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import parse_qsl, urlencode, urlparse
import asyncio
import contextlib
import hashlib
import html
import json
import logging
import os
import random
import re
import secrets
import shutil
import signal
import sys
import tempfile
import time
import traceback

import aiogram
from aiogram import Bot, Dispatcher, F, Router
from aiogram.client.default import DefaultBotProperties
from aiogram.client.session.aiohttp import AiohttpSession
from aiogram.client.telegram import TelegramAPIServer
from aiogram.enums import ParseMode
from aiogram.exceptions import TelegramBadRequest, TelegramForbiddenError, TelegramRetryAfter
from aiogram.filters import Command, CommandObject, CommandStart
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.fsm.storage.memory import MemoryStorage
from aiogram.types import (
    BotCommand,
    BotCommandScopeAllPrivateChats,
    BotCommandScopeChat,
    BotCommandScopeDefault,
    BufferedInputFile,
    CallbackQuery,
    ErrorEvent,
    FSInputFile,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    MenuButtonCommands,
    Message,
)
from aiogram.utils.keyboard import InlineKeyboardBuilder
from aiogram.utils.media_group import MediaGroupBuilder
from redis.asyncio import Redis

# ======================================================================
# CONFIG
# ======================================================================
# One entry per downloader bot. Token env var is BOT_TOKEN_<NAME>.
SOURCES: dict[str, dict] = {
    "youtube": {
        "title": "YouTube",
        "emoji": "▶️",
        "domains": ("youtube.com", "youtu.be"),
        "playlist": False,
        "probe": 'always',
    },
    "instagram": {
        "title": "Instagram",
        "emoji": "📸",
        "domains": ("instagram.com", "instagr.am"),
        "playlist": True,  # carousels
        "probe": None,
    },
    "tiktok": {
        "title": "TikTok",
        "emoji": "🎵",
        "domains": ("tiktok.com",),
        "playlist": False,
        "probe": None,
    },
    "pinterest": {
        "title": "Pinterest",
        "emoji": "📌",
        "domains": ("pinterest.com", "pin.it"),
        "playlist": True,
        "probe": None,
    },
    "twitter": {
        "title": "Twitter / X",
        "emoji": "🐦",
        "domains": ("twitter.com", "x.com", "t.co"),
        "playlist": True,  # multi-media tweets
        "probe": None,
    },
    "facebook": {
        "title": "Facebook",
        "emoji": "📘",
        "domains": ("facebook.com", "fb.watch", "fb.com", "fb.me"),
        "playlist": False,
        "probe": 'long',
    },
    "vk": {
        "title": "VK / RuTube / OK.ru",
        "emoji": "🟠",
        "domains": ("vk.com", "vk.ru", "vkvideo.ru", "rutube.ru", "ok.ru", "odnoklassniki.ru"),
        "playlist": False,
        "probe": 'long',
    },
    "redgifs": {
        "title": "RedGifs",
        "emoji": "🔥",
        "domains": ("redgifs.com",),
        "playlist": False,
        "probe": None,
    },
}


def _int(name: str, default: int) -> int:
    try:
        return int(os.environ.get(name, default))
    except ValueError:
        return default


# Leave the db path OUT of REDIS_URL — DL_REDIS_DB picks the db so we never
# share keys with chatwithrandoms. Keys are also prefixed "dl:".
REDIS_URL = os.environ.get("REDIS_URL", "redis://localhost:6379")
REDIS_DB = _int("DL_REDIS_DB", 5)

ADMIN_BOT_TOKEN = os.environ.get("ADMIN_BOT_TOKEN", "")
ADMIN_IDS = [
    int(x)
    for x in os.environ.get("ADMIN_IDS", "").replace(" ", "").split(",")
    if x.strip().lstrip("-").isdigit()
]

DOWNLOAD_DIR = Path(os.environ.get("DOWNLOAD_DIR", "/tmp/dlbots"))
COOKIES_DIR = Path(os.environ.get("COOKIES_DIR", "cookies"))  # cookies/<source>.txt

MAX_ACTIVE = _int("MAX_ACTIVE", _int("MAX_CONCURRENT", 3))  # workers running at once, per bot
MAX_QUEUE = _int("MAX_QUEUE", 200)  # jobs one bot accepts at a time (running + waiting)
USER_MAX_JOBS = _int("USER_MAX_JOBS", 5)  # simultaneous jobs per user
GLOBAL_SLOTS = _int("GLOBAL_SLOTS", 8)  # workers running at once across ALL bots (VM protection)
UPLOAD_CONC = _int("UPLOAD_CONC", 6)  # parallel uploads per bot
MAX_FILE_MB = _int("MAX_FILE_MB", 49)  # 49 for cloud Bot API, up to ~1900 with a local Bot API server
MAX_HEIGHT = _int("MAX_HEIGHT", 720)  # video quality cap
SOURCE_HEIGHT = {"vk": _int("VK_MAX_HEIGHT", 480)}  # per-source override (VK is slow from abroad)
EXTRACT_TIMEOUT = _int("EXTRACT_TIMEOUT", 120)  # seconds to read a link before giving up
STALL_TIMEOUT = _int("STALL_TIMEOUT", 90)  # seconds with ZERO bytes moving before a job is killed
PROCESS_TIMEOUT = _int("PROCESS_TIMEOUT", 300)  # ffmpeg merge/convert
JOB_TIMEOUT = _int("JOB_TIMEOUT", 1800)  # absolute cap per job
CACHE_TTL_DAYS = _int("CACHE_TTL_DAYS", 30)
DEFAULT_RATE = _int("DEFAULT_RATE", 20)  # new jobs per user per minute (admin can change live)

# Optional: self-hosted telegram-bot-api server, e.g. http://127.0.0.1:8081 (lifts the 50MB limit)
BOT_API_URL = os.environ.get("BOT_API_URL", "")
PROBE_CONC = _int("PROBE_CONC", 6)  # quality look-ups running at once, per bot
PROBE_TIMEOUT = _int("PROBE_TIMEOUT", 60)
MENU_MIN_SEC = _int("MENU_MIN_SEC", 120)  # "long" sources show the quality menu from this duration (or >30MB)
MIN_FREE_MB = _int("MIN_FREE_MB", 1500)  # refuse new downloads when the VM disk is nearly full
ALLOWED_USERS = {
    int(x) for x in os.environ.get("ALLOWED_USERS", "").replace(" ", "").split(",") if x.strip().lstrip("-").isdigit()
}  # empty = everyone may use the bots


def token_for(source: str) -> str:
    return os.environ.get(f"BOT_TOKEN_{source.upper()}", "").strip()


def url_source(url: str) -> str | None:
    """Which source does this URL belong to (or None)."""
    try:
        host = (urlparse(url).hostname or "").lower()
    except ValueError:
        return None
    if not host:
        return None
    for name, meta in SOURCES.items():
        for d in meta["domains"]:
            if host == d or host.endswith("." + d):
                return name
    if "pinterest" in host.split("."):  # regional: pinterest.co.uk etc.
        return "pinterest"
    return None


# ======================================================================
# STORE
# ======================================================================
P = "dl:"


def _today() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d")


class Store:
    def __init__(self) -> None:
        self.r = Redis.from_url(REDIS_URL, db=REDIS_DB, decode_responses=True)

    async def close(self) -> None:
        await self.r.aclose()

    # ---- users -------------------------------------------------------
    async def add_user(self, source: str, uid: int) -> None:
        await self.r.sadd(f"{P}users:{source}", uid)

    async def remove_user(self, source: str, uid: int) -> None:
        await self.r.srem(f"{P}users:{source}", uid)

    async def users(self, source: str) -> list[int]:
        return [int(x) for x in await self.r.smembers(f"{P}users:{source}")]

    async def user_count(self, source: str) -> int:
        return await self.r.scard(f"{P}users:{source}")

    async def unique_users(self) -> int:
        keys = [f"{P}users:{s}" for s in SOURCES]
        return len(await self.r.sunion(*keys))

    # ---- bans --------------------------------------------------------
    async def ban(self, uid: int) -> None:
        await self.r.sadd(f"{P}banned", uid)

    async def unban(self, uid: int) -> None:
        await self.r.srem(f"{P}banned", uid)

    async def is_banned(self, uid: int) -> bool:
        return bool(await self.r.sismember(f"{P}banned", uid))

    async def banned_count(self) -> int:
        return await self.r.scard(f"{P}banned")

    # ---- on/off switch per bot --------------------------------------
    async def is_enabled(self, source: str) -> bool:
        return not await self.r.sismember(f"{P}disabled", source)

    async def set_enabled(self, source: str, enabled: bool) -> None:
        if enabled:
            await self.r.srem(f"{P}disabled", source)
        else:
            await self.r.sadd(f"{P}disabled", source)

    # ---- rate limit (downloads per user per minute) ------------------
    async def get_rate(self) -> int:
        v = await self.r.get(f"{P}cfg:rate")
        return int(v) if v else DEFAULT_RATE

    async def set_rate(self, n: int) -> None:
        await self.r.set(f"{P}cfg:rate", n)

    async def hit(self, uid: int) -> bool:
        """Count one request; True if the user is still under the limit."""
        limit = await self.get_rate()
        key = f"{P}rl:{uid}"
        n = await self.r.incr(key)
        if n == 1:
            await self.r.expire(key, 60)
        return n <= limit

    # ---- stats -------------------------------------------------------
    async def record(self, source: str, ok: bool) -> None:
        field = "ok" if ok else "fail"
        day_key = f"{P}stats:{source}:{_today()}"
        pipe = self.r.pipeline()
        pipe.hincrby(f"{P}stats:{source}:total", field, 1)
        pipe.hincrby(day_key, field, 1)
        pipe.expire(day_key, 60 * 60 * 24 * 40)
        await pipe.execute()

    async def stats(self, source: str) -> dict:
        total = await self.r.hgetall(f"{P}stats:{source}:total")
        today = await self.r.hgetall(f"{P}stats:{source}:{_today()}")
        return {
            "users": await self.user_count(source),
            "ok": int(total.get("ok", 0)),
            "fail": int(total.get("fail", 0)),
            "today_ok": int(today.get("ok", 0)),
            "today_fail": int(today.get("fail", 0)),
        }

    # ---- bot usernames (so bots can point users at their siblings) ---
    async def set_username(self, source: str, username: str) -> None:
        await self.r.hset(f"{P}usernames", source, username)

    async def usernames(self) -> dict[str, str]:
        return await self.r.hgetall(f"{P}usernames")

    # ---- error reports (written by every bot, delivered by the admin bot) ----
    async def save_error(self, rep: dict) -> None:
        eid = rep["id"]
        day = _today()
        pipe = self.r.pipeline()
        pipe.setex(f"{P}err:{eid}", 60 * 60 * 24 * 14, json.dumps(rep))
        pipe.lpush(f"{P}errs", eid)
        pipe.ltrim(f"{P}errs", 0, 499)
        pipe.hincrby(f"{P}errstat:{day}", f"{rep['bot']}:{rep['category']}", 1)
        pipe.expire(f"{P}errstat:{day}", 60 * 60 * 24 * 40)
        pipe.rpush(f"{P}errq", eid)  # queue the admin bot drains
        pipe.ltrim(f"{P}errq", -1000, -1)
        await pipe.execute()

    async def get_error(self, eid: str) -> dict | None:
        raw = await self.r.get(f"{P}err:{eid}")
        return json.loads(raw) if raw else None

    async def recent_errors(self, n: int = 10, bot: str | None = None) -> list[dict]:
        ids = await self.r.lrange(f"{P}errs", 0, 499)
        if not ids:
            return []
        out: list[dict] = []
        for raw in await self.r.mget([f"{P}err:{i}" for i in ids]):
            if not raw:
                continue
            rep = json.loads(raw)
            if bot is None or rep["bot"] == bot:
                out.append(rep)
                if len(out) >= n:
                    break
        return out

    async def next_queued_error(self, timeout: int = 5) -> str | None:
        item = await self.r.blpop(f"{P}errq", timeout=timeout)
        return item[1] if item else None

    async def error_counts_today(self) -> dict[str, int]:
        out: dict[str, int] = {}
        for k, v in (await self.r.hgetall(f"{P}errstat:{_today()}")).items():
            bot = k.split(":", 1)[0]
            out[bot] = out.get(bot, 0) + int(v)
        return out

    async def alerts_on(self) -> bool:
        return (await self.r.get(f"{P}cfg:alerts")) != "0"

    async def set_alerts(self, on: bool) -> None:
        await self.r.set(f"{P}cfg:alerts", "1" if on else "0")

    # ---- job numbers, cache, history, machine-wide slots, live metrics -----
    async def next_job_no(self, source: str) -> int:
        return int(await self.r.incr(f"{P}jobseq:{source}"))

    async def cache_get(self, source: str, key: str) -> dict | None:
        raw = await self.r.get(f"{P}cache:{source}:{key}")
        return json.loads(raw) if raw else None

    async def cache_put(self, source: str, key: str, val: dict) -> None:
        await self.r.setex(f"{P}cache:{source}:{key}", CACHE_TTL_DAYS * 86400, json.dumps(val))

    async def cache_del(self, source: str, key: str) -> None:
        await self.r.delete(f"{P}cache:{source}:{key}")

    async def cache_clear(self, source: str | None = None) -> int:
        n = 0
        for pat in (f"{P}cache:{source or '*'}:*", f"{P}pinfo:{source or '*'}:*"):
            async for k in self.r.scan_iter(match=pat, count=500):
                await self.r.delete(k)
                n += 1
        return n

    async def get_quality(self, uid: int) -> str:
        return (await self.r.hget(f"{P}qpref", str(uid))) or "ask"

    async def set_quality(self, uid: int, q: str) -> None:
        await self.r.hset(f"{P}qpref", str(uid), q)

    async def probe_put(self, token: str, data: dict) -> None:
        await self.r.setex(f"{P}probe:{token}", 1800, json.dumps(data))

    async def probe_get(self, token: str) -> dict | None:
        raw = await self.r.get(f"{P}probe:{token}")
        return json.loads(raw) if raw else None

    async def pinfo_get(self, source: str, key: str) -> dict | None:
        raw = await self.r.get(f"{P}pinfo:{source}:{key}")
        return json.loads(raw) if raw else None

    async def pinfo_put(self, source: str, key: str, data: dict) -> None:
        await self.r.setex(f"{P}pinfo:{source}:{key}", 6 * 3600, json.dumps(data))

    async def hist_add(self, source: str, uid: int, rec: dict) -> None:
        k = f"{P}hist:{source}:{uid}"
        pipe = self.r.pipeline()
        pipe.lpush(k, json.dumps(rec))
        pipe.ltrim(k, 0, 999)
        await pipe.execute()

    async def hist_len(self, source: str, uid: int) -> int:
        return int(await self.r.llen(f"{P}hist:{source}:{uid}"))

    async def hist_page(self, source: str, uid: int, offset: int, n: int) -> list[dict]:
        rows = await self.r.lrange(f"{P}hist:{source}:{uid}", offset, offset + n - 1)
        return [json.loads(x) for x in rows]

    async def hist_find(self, source: str, uid: int, no: int) -> dict | None:
        for x in await self.r.lrange(f"{P}hist:{source}:{uid}", 0, 999):
            rec = json.loads(x)
            if rec.get("n") == no:
                return rec
        return None

    _SLOT_LUA = (
        "local now=tonumber(ARGV[1]) redis.call('ZREMRANGEBYSCORE',KEYS[1],'-inf',now) "
        "if redis.call('ZCARD',KEYS[1])<tonumber(ARGV[3]) then "
        "redis.call('ZADD',KEYS[1],now+tonumber(ARGV[2]),ARGV[4]) return 1 end return 0"
    )

    async def slot_acquire(self, member: str) -> bool:
        """Machine-wide download slot shared by ALL bots, so the VM is never overloaded."""
        return bool(await self.r.eval(self._SLOT_LUA, 1, f"{P}slots", time.time(), 120, GLOBAL_SLOTS, member))

    async def slot_renew(self, member: str) -> None:
        await self.r.zadd(f"{P}slots", {member: time.time() + 120}, xx=True)

    async def slot_release(self, member: str) -> None:
        await self.r.zrem(f"{P}slots", member)

    async def slots_in_use(self) -> int:
        await self.r.zremrangebyscore(f"{P}slots", "-inf", time.time())
        return int(await self.r.zcard(f"{P}slots"))

    async def live_set(self, source: str, data: dict) -> None:
        k = f"{P}live:{source}"
        pipe = self.r.pipeline()
        pipe.hset(k, mapping=data)
        pipe.expire(k, 20)
        await pipe.execute()

    async def live_get(self, source: str) -> dict:
        return await self.r.hgetall(f"{P}live:{source}")

    # ---- short-lived link store for inline buttons -------------------
    async def put_link(self, url: str) -> str:
        token = secrets.token_hex(4)
        await self.r.setex(f"{P}link:{token}", 600, url)
        return token

    async def get_link(self, token: str) -> str | None:
        return await self.r.get(f"{P}link:{token}")


# ======================================================================
# DOWNLOADER  (shared helpers; the actual yt-dlp work happens in worker.py)
# ======================================================================
log_dl = logging.getLogger("dl")

VIDEO_EXT = {".mp4", ".mkv", ".webm", ".mov", ".m4v"}
PHOTO_EXT = {".jpg", ".jpeg", ".png", ".webp"}
AUDIO_EXT = {".mp3", ".m4a", ".opus", ".ogg"}


class DownloadError(Exception):
    """str(e) is shown to the user; every other field feeds the admin error report."""

    def __init__(
        self,
        user_msg: str,
        *,
        category: str = "unknown",
        raw: str = "",
        log: list[str] | None = None,
        fmt: str = "",
        small: bool = False,
    ) -> None:
        super().__init__(user_msg)
        self.category = category
        self.raw = raw or user_msg
        self.log = log or []
        self.fmt = fmt
        self.small = small


@dataclass
class Media:
    path: Path
    kind: str  # video | photo | audio | document
    title: str
    duration: int | None = None
    width: int | None = None
    height: int | None = None


def _kind(p: Path) -> str:
    ext = p.suffix.lower()
    if ext in VIDEO_EXT:
        return "video"
    if ext in PHOTO_EXT:
        return "photo"
    if ext in AUDIO_EXT:
        return "audio"
    return "document"


# First match wins. Matched against the lowercased raw error.
_CATEGORY_PATTERNS = [
    ("login_required", r"\bsign in\b|\blog ?in\b|login required|cookies|private|confirm your age|age[- ]restrict|members[- ]only|authenticat|not a bot"),
    ("geo_blocked", r"geo[- ]?restrict|geo[- ]?block|not available in your (country|region)|your country|your location"),
    ("rate_limited", r"\b429\b|too many requests|rate[- ]?limit|try again later|temporarily blocked"),
    ("unsupported", r"unsupported url|no suitable extractor"),
    ("format_unavailable", r"requested format|no video formats|format.{0,20}not available"),
    ("too_big", r"larger than.{0,20}(max|\d)"),
    ("extractor_broken", r"unable to extract|unable to download webpage|json|parse|regex|extractorerror|nsig|signature|\b403\b|forbidden"),
    ("unavailable", r"unavailable|removed|not available|does not exist|\b404\b|deleted|no video|not found|no media"),
    ("network", r"timed out|timeout|connection|name or service|ssl|temporary failure|reset by peer|unreachable|incomplete read"),
]

_USER_MSG = {
    "login_required": "That content is private or needs a login. Try a public link.",
    "geo_blocked": "That content isn't available in our region.",
    "rate_limited": "The platform is rate-limiting us. Try again in a minute.",
    "unsupported": "That link isn't supported.",
    "format_unavailable": "Couldn't find a downloadable version at that link.",
    "too_big": "That file is too big for me to send.",
    "extractor_broken": "I couldn't read that link right now. The admin has been notified.",
    "unavailable": "That content is unavailable or was removed.",
    "network": "Network hiccup while downloading. Try again.",
    "timeout": "The source stopped responding. Try again later.",
}


def _classify(raw: str) -> str:
    low = raw.lower()
    for cat, pat in _CATEGORY_PATTERNS:
        if re.search(pat, low):
            return cat
    return "unknown"


_TRACK_PARAM = re.compile(
    r"^(utm_.*|igsh|igshid|si|fbclid|feature|share|share_id|share_app_id|share_item_id|s|t|ref|ref_src|ref_url|"
    r"_r|_t|is_from_webapp|sender_device|web_id|sec_user_id|u_code|timestamp|user_id|app|mibextid|rdid|"
    r"__cft__.*|__tn__|pp|ab_channel)$",
    re.I,
)


def canon_url(url: str) -> str:
    """Same content -> same string, whatever tracking junk the link carries."""
    try:
        p = urlparse(url.strip())
    except ValueError:
        return url.strip()
    host = (p.hostname or "").lower()
    for pre in ("www.", "m.", "mobile."):
        if host.startswith(pre):
            host = host[len(pre):]
    path = p.path.rstrip("/")
    q = [(k, v) for k, v in parse_qsl(p.query) if not _TRACK_PARAM.match(k)]
    if host == "youtu.be":
        host, q, path = "youtube.com", [("v", path.lstrip("/"))], "/watch"
    elif host == "twitter.com":
        host = "x.com"
    return f"{host}{path}" + ("?" + urlencode(sorted(q)) if q else "")


def cache_key(url: str, quality: str) -> str:
    """quality: 'auto' | 'a' (mp3) | '<height>'"""
    return hashlib.sha1(f"{canon_url(url)}|{quality}".encode()).hexdigest()[:20]


# ======================================================================
# ERROR REPORTING  (bots file reports into Redis; the admin bot delivers them)
# ======================================================================
CATEGORY_HINT = {
    "login_required": "Needs cookies for this platform: put Netscape cookies in ~/dlbots/cookies/<bot>.txt",
    "geo_blocked": "Region-locked content (VM is in us-central1).",
    "rate_limited": "Platform is throttling/blocking the VM IP. Add cookies, lower MAX_ACTIVE/GLOBAL_SLOTS, or wait.",
    "unsupported": "Link type this extractor doesn't handle (user sent the wrong kind of link).",
    "format_unavailable": "No downloadable format found. Try updating yt-dlp.",
    "extractor_broken": "yt-dlp can't parse the site. Update: ~/dlbots/venv/bin/pip install -U yt-dlp && sudo systemctl restart 'dlbot@*'",
    "unavailable": "Deleted/private/invalid link. Usually the user's link, not a bug.",
    "network": "Transient network/DNS/TLS problem on the VM or the platform.",
    "timeout": "Worker killed: no bytes moved for STALL_TIMEOUT (or link read took > EXTRACT_TIMEOUT). Source throttling the VM?",
    "shared_failure": "Rode along with another job for the same link that failed (that one has its own report).",
    "too_big": "File over MAX_FILE_MB. Lower MAX_HEIGHT or run a local Bot API server (BOT_API_URL).",
    "upload_failed": "Telegram rejected or failed the upload.",
    "disk_full": "VM disk nearly full. Clear /tmp/dlbots, lower GLOBAL_SLOTS, or grow the disk.",
    "crash": "Process crashed. systemd restarts it automatically; see traceback.",
    "unknown": "Unclassified: read the raw error and traceback.",
}


def _e(s: object) -> str:
    return html.escape("" if s is None else str(s))


def _norm_error(raw: str) -> str:
    raw = re.sub(r"https?://\S+", "<url>", raw.lower())
    raw = re.sub(r"\d+", "#", raw)
    return raw.strip()[:160]


def _env_info(source: str | None) -> dict:
    info: dict = {"python": sys.version.split()[0], "aiogram": getattr(aiogram, "__version__", "?")}
    try:
        from yt_dlp.version import __version__ as ytdlp_version

        info["yt_dlp"] = ytdlp_version
    except Exception:
        info["yt_dlp"] = "?"
    try:
        mem: dict[str, int] = {}
        with open("/proc/meminfo") as f:
            for line in f:
                k, _, rest = line.partition(":")
                mem[k] = int(rest.split()[0])
        info["mem_available_mb"] = mem.get("MemAvailable", 0) // 1024
        info["mem_total_mb"] = mem.get("MemTotal", 0) // 1024
        info["swap_free_mb"] = mem.get("SwapFree", 0) // 1024
    except Exception:
        pass
    try:
        info["load_avg"] = " ".join(f"{x:.2f}" for x in os.getloadavg())
    except Exception:
        pass
    try:
        d = DOWNLOAD_DIR if DOWNLOAD_DIR.exists() else Path("/")
        info["disk_free_gb"] = round(shutil.disk_usage(d).free / 1e9, 1)
    except Exception:
        pass
    if source in SOURCES:
        info["cookies_file"] = (COOKIES_DIR / f"{source}.txt").exists()
    info.update(
        max_file_mb=MAX_FILE_MB, max_height=MAX_HEIGHT, max_active=MAX_ACTIVE,
        global_slots=GLOBAL_SLOTS, stall_timeout=STALL_TIMEOUT, local_bot_api=bool(BOT_API_URL), pid=os.getpid(),
    )
    return info


def _user_info(u: object) -> dict | None:
    if u is None or getattr(u, "id", None) is None:
        return None
    return {
        "id": u.id,
        "username": getattr(u, "username", None),
        "name": getattr(u, "full_name", None),
        "lang": getattr(u, "language_code", None),
    }


async def report_error(
    store: "Store",
    *,
    source: str,
    kind: str,
    category: str = "unknown",
    user: object = None,
    chat_id: int | None = None,
    url: str | None = None,
    mode: str | None = None,
    exc: BaseException | None = None,
    raw: str | None = None,
    user_msg: str | None = None,
    fmt: str | None = None,
    attempt: int | None = None,
    elapsed: float | None = None,
    ytlog: list[str] | None = None,
    extra: dict | None = None,
) -> str:
    """File a complete error report. Never raises. Returns the short error id."""
    eid = secrets.token_hex(4)
    try:
        tb = ""
        if exc is not None:
            tb = "".join(traceback.format_exception(type(exc), exc, exc.__traceback__))
        raw_text = raw if raw is not None else (f"{type(exc).__name__}: {exc}" if exc else "")
        try:
            uname = (await store.usernames()).get(source)
        except Exception:
            uname = None
        rep = {
            "id": eid,
            "ts": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "bot": source,
            "bot_username": uname,
            "kind": kind,
            "category": category,
            "user": _user_info(user),
            "chat_id": chat_id,
            "url": url,
            "mode": mode,
            "format": fmt,
            "attempt": attempt,
            "elapsed": elapsed,
            "user_msg": user_msg,
            "raw": raw_text,
            "traceback": tb,
            "ytlog": ytlog or [],
            "extra": extra or {},
            "env": _env_info(source),
            "fp": hashlib.md5(f"{source}|{category}|{_norm_error(raw_text)}".encode()).hexdigest()[:10],
        }
        await store.save_error(rep)
    except Exception:
        log_dl.exception("could not file error report")
    return eid


def make_error_handler(store: "Store", source: str):
    """aiogram errors handler: any exception escaping a handler becomes a report."""

    async def on_error(event: ErrorEvent) -> bool:
        upd = event.update
        obj = upd.message or upd.callback_query or upd.edited_message
        user = getattr(obj, "from_user", None)
        chat = getattr(obj, "chat", None) or getattr(getattr(obj, "message", None), "chat", None)
        text = getattr(obj, "text", None) or getattr(obj, "data", None) or ""
        log_dl.error("handler error in %s", source, exc_info=event.exception)
        await report_error(
            store, source=source, kind="handler", category="unknown", user=user,
            chat_id=getattr(chat, "id", None), exc=event.exception,
            extra={"update_type": getattr(upd, "event_type", "?"), "update_text": text[:300]},
        )
        return True

    return on_error


# ---- rendering -------------------------------------------------------------
def _header_text(rep: dict) -> str:
    u = rep.get("user") or {}
    rows = [
        ("Error ID", rep["id"]),
        ("Time (UTC)", rep["ts"].replace("T", " ").replace("+00:00", "")),
        ("Bot", f"{rep['bot']}" + (f" (@{rep['bot_username']})" if rep.get("bot_username") else "")),
        ("Kind", rep["kind"]),
        ("Category", rep["category"]),
        ("Hint", CATEGORY_HINT.get(rep["category"], "")),
        ("User", f"{u.get('name') or ''} @{u.get('username') or '-'} id={u.get('id')} lang={u.get('lang')}" if u else ""),
        ("Chat ID", rep.get("chat_id")),
        ("URL", rep.get("url")),
        ("Mode", rep.get("mode")),
        ("Format", rep.get("format")),
        ("Attempt", rep.get("attempt")),
        ("Elapsed", f"{rep['elapsed']:.1f}s" if rep.get("elapsed") is not None else ""),
        ("User saw", rep.get("user_msg")),
    ]
    return "\n".join(f"{k}: {v}" for k, v in rows if v not in (None, ""))


def _details_text(rep: dict) -> str:
    parts = ["--- RAW ERROR ---\n" + (rep.get("raw") or "(none)")]
    yl = rep.get("ytlog") or []
    if yl:
        parts.append(f"--- YT-DLP LOG ({len(yl)} lines) ---\n" + "\n".join(yl))
    if rep.get("traceback"):
        parts.append("--- TRACEBACK ---\n" + rep["traceback"].rstrip())
    if rep.get("extra"):
        parts.append("--- EXTRA ---\n" + "\n".join(f"{k}: {v}" for k, v in rep["extra"].items()))
    parts.append("--- ENVIRONMENT ---\n" + "\n".join(f"{k}: {v}" for k, v in (rep.get("env") or {}).items()))
    return "\n\n".join(parts)


def full_text(rep: dict) -> str:
    return f"ERROR REPORT\n{'=' * 60}\n{_header_text(rep)}\n\n{_details_text(rep)}\n"


def summary_html(rep: dict, count: int = 1, raw_limit: int = 500) -> str:
    meta = SOURCES.get(rep["bot"], {})
    title = meta.get("title", rep["bot"].title())
    emoji = meta.get("emoji", "🤖")
    lines = [f"🚨 <b>ERROR</b> · <code>{_e(rep['id'])}</code>" + (f"  🔁 ×{count}" if count > 1 else "")]
    uname = rep.get("bot_username")
    lines.append(
        f"{emoji} <b>{_e(title)}</b> · <code>{_e(rep['bot'])}</code>" + (f" · @{_e(uname)}" if uname else "")
    )
    lines.append(f"🏷 <code>{_e(rep['category'])}</code> · {_e(rep['kind'])}")
    lines.append(f"🕒 {_e(rep['ts'].replace('T', ' ').replace('+00:00', ''))} UTC")
    u = rep.get("user")
    if u:
        handle = f" @{_e(u['username'])}" if u.get("username") else ""
        lines.append(f"👤 {_e(u.get('name') or '')}{handle} · <code>{u['id']}</code>")
    if rep.get("url"):
        lines.append(f"🔗 {_e(rep['url'][:200])}")
    bits = [
        x for x in (
            rep.get("mode"),
            f"attempt {rep['attempt']}" if rep.get("attempt") else None,
            f"{rep['elapsed']:.1f}s" if rep.get("elapsed") is not None else None,
        ) if x
    ]
    if bits:
        lines.append("⚙️ " + " · ".join(_e(b) for b in bits))
    if rep.get("user_msg"):
        lines.append(f"💬 user saw: {_e(rep['user_msg'])}")
    raw = (rep.get("raw") or "").strip()
    if raw and raw_limit > 0:
        lines.append(f"❗ <code>{_e(raw[:raw_limit])}{'…' if len(raw) > raw_limit else ''}</code>")
    hint = CATEGORY_HINT.get(rep["category"])
    if hint:
        lines.append(f"💡 {_e(hint)}")
    return "\n".join(lines)


def render(rep: dict, count: int = 1, as_doc: bool | None = None) -> tuple[str, bool]:
    """(text_or_caption, sent_as_document). Short reports are inline; long ones become a .txt file."""
    if as_doc is not True:
        s = summary_html(rep, count, 600)
        pre = f"<pre>{_e(_details_text(rep))}</pre>"
        if len(s) + len(pre) + 2 <= 3900:
            return s + "\n\n" + pre, False
        if as_doc is False:
            return s, False
    for lim in (400, 200, 80, 0):
        s = summary_html(rep, count, lim)
        if len(s) <= 1000:
            break
    return s[:1000], True


# ======================================================================
# BOTCORE  (job engine: queue, isolated workers, cache, progress, history)
# ======================================================================
log_bot = logging.getLogger("bot")
URL_RE = re.compile(r"https?://[^\s<>\"']+", re.I)
WORKER_PY = Path(__file__).resolve().with_name("worker.py")

# Every command the downloader bots understand. Re-registered with Telegram on EVERY start/deploy.
BOT_COMMANDS = [
    BotCommand(command="start", description="Start the bot"),
    BotCommand(command="help", description="How to use this bot"),
    BotCommand(command="history", description="Your download history"),
    BotCommand(command="jobs", description="Your running jobs"),
    BotCommand(command="quality", description="Set your default quality"),
]

_ADJ = ["Swift", "Brave", "Cosmic", "Neon", "Lucky", "Silent", "Turbo", "Mighty", "Sunny", "Wild",
        "Frosty", "Rapid", "Shiny", "Clever", "Atomic", "Jolly", "Lunar", "Pixel", "Savage", "Ultra"]
_ANI = ["Falcon", "Panda", "Tiger", "Otter", "Koala", "Cobra", "Raven", "Lynx", "Gecko", "Shark",
        "Bison", "Fox", "Wolf", "Hawk", "Moose", "Manta", "Yak", "Orca", "Viper", "Monkey"]


def job_name(n: int) -> str:
    return f"{_ADJ[n % len(_ADJ)]} {_ANI[(n * 7 + n // len(_ADJ)) % len(_ANI)]}"


def bar(pct: float, width: int = 10) -> str:
    n = max(0, min(width, int(round(pct / 100 * width))))
    return "▰" * n + "▱" * (width - n)


def quality_tag(p: int) -> str:
    return "Low" if p <= 240 else "SD" if p <= 480 else "HD" if p <= 720 else "Full HD" if p <= 1080 else "2K" if p <= 1440 else "4K"


def hsize(n: float | None) -> str:
    if not n:
        return "?"
    for unit in ("B", "KB", "MB", "GB"):
        if n < 1024 or unit == "GB":
            return f"{n:.0f} {unit}" if unit == "B" else f"{n:.1f} {unit}"
        n /= 1024
    return "?"


def heta(s: float | None) -> str:
    if s is None:
        return ""
    s = int(s)
    return f"{s // 60}m{s % 60:02d}s" if s >= 60 else f"{s}s"


def ago(ts: float) -> str:
    d = max(0, int(time.time() - ts))
    if d < 60:
        return "just now"
    if d < 3600:
        return f"{d // 60}m ago"
    if d < 86400:
        return f"{d // 3600}h ago"
    return f"{d // 86400}d ago"


def make_bot(token: str) -> Bot:
    kwargs = {}
    timeout = 900
    if BOT_API_URL:
        kwargs["api"] = TelegramAPIServer.from_base(BOT_API_URL, is_local=True)
        timeout = 3600  # 2 GB uploads take a while
    session = AiohttpSession(timeout=timeout, limit=300, **kwargs)
    return Bot(token, session=session, default=DefaultBotProperties(parse_mode=ParseMode.HTML))


async def register_commands(bot: Bot, commands: list[BotCommand], admin_ids: list[int] | None = None) -> None:
    """Push the command menu to Telegram. Called on every startup so it never goes stale."""
    try:
        await bot.set_my_commands(commands, scope=BotCommandScopeDefault())
        await bot.set_my_commands(commands, scope=BotCommandScopeAllPrivateChats())
        for cid in admin_ids or []:
            with contextlib.suppress(Exception):
                await bot.set_my_commands(commands, scope=BotCommandScopeChat(chat_id=cid))
        await bot.set_chat_menu_button(menu_button=MenuButtonCommands())
        live = await bot.get_my_commands(scope=BotCommandScopeDefault())
        log_bot.info("commands registered: %s", ", ".join("/" + c.command for c in live))
    except Exception:
        log_bot.exception("could not register commands")


class ProgressFile(FSInputFile):
    """FSInputFile that reports how many bytes aiogram has streamed to Telegram."""

    def __init__(self, path: Path, job: "Job", **kw) -> None:
        super().__init__(path, **kw)
        self._job = job

    async def read(self, bot: Bot):
        async for chunk in super().read(bot):
            self._job.up_done += len(chunk)
            self._job.touch()
            yield chunk


class JobCancelled(Exception):
    pass


class SharedFailure(Exception):
    """The job we were riding along with failed; the admin already got that report."""


FINAL = ("done", "failed", "cancelled")


class Job:
    def __init__(self, hub: "Hub", no: int, user, chat_id: int, url: str, quality: str) -> None:
        self.hub, self.no, self.user, self.uid = hub, no, user, user.id
        self.chat_id, self.url, self.quality = chat_id, url, quality
        self.audio = quality == "a"
        self.height = int(quality) if quality.isdigit() else None
        self.name = job_name(no)
        self.key = cache_key(url, quality)
        self.status = "queued"
        self.pct = 0.0
        self.done = self.total = 0
        self.speed: float | None = None
        self.eta: float | None = None
        self.title = ""
        self.attempt = ""
        self.msg_id: int | None = None
        self.is_photo = False
        self.last_text = ""
        self.last_edit = 0.0
        self.created = time.time()
        self.cancel = asyncio.Event()
        self.finished = asyncio.Event()
        self.ok = False
        self.err_msg = ""  # html-safe, shown on the card
        self.plain_err = ""
        self.proc: asyncio.subprocess.Process | None = None
        self.workdir: Path | None = None
        self.up_done = self.up_total = 0
        self.task: asyncio.Task | None = None
        self.leader: "Job | None" = None

    def touch(self) -> None:
        self.hub.dirty.add(self.no)

    def set(self, status: str) -> None:
        self.status = status
        self.touch()

    # ---- card ----
    def text(self) -> str:
        meta = SOURCES[self.hub.source]
        head = f"{meta['emoji']} <b>Job #{self.no} · {self.name}</b>"
        lines = [head]
        if self.title:
            lines.append(f"<i>{html.escape(self.title[:120])}</i>")
        if self.height or self.audio:
            lines.append("🎵 MP3 audio" if self.audio else f"🎞 {self.height}p")
        s = self.status
        if s == "queued":
            lines.append("⏳ Waiting for a free slot…")
        elif s == "starting":
            lines.append("🔎 Reading the link…")
        elif s == "downloading":
            lines.append("⬇️ Downloading")
            lines.append(f"{bar(self.pct)} {self.pct:.0f}%")
            bits = []
            if self.total:
                bits.append(f"{hsize(self.done)} / {hsize(self.total)}")
            if self.speed:
                bits.append(f"{hsize(self.speed)}/s")
            if self.eta is not None:
                bits.append(f"ETA {heta(self.eta)}")
            if bits:
                lines.append(" · ".join(bits))
        elif s == "processing":
            lines.append("⚙️ Processing…")
            lines.append(f"{bar(max(self.pct, 95))}")
        elif s == "uploading":
            p = (self.up_done / self.up_total * 100) if self.up_total else 0
            if self.up_total:
                lines.append("📤 Uploading")
                lines.append(f"{bar(p)} {p:.0f}%")
                lines.append(f"{hsize(self.up_done)} / {hsize(self.up_total)}")
            else:
                lines.append("⚡ Sending…")
        elif s == "failed":
            lines.append(f"❌ {self.err_msg}")
        elif s == "cancelled":
            lines.append("🛑 Cancelled")
        return "\n".join(lines)

    def kb(self):
        if self.status in FINAL:
            return None
        b = InlineKeyboardBuilder()
        b.button(text="✖️ Cancel", callback_data=f"j:c:{self.no}")
        return b.as_markup()


class Hub:
    """Everything one bot process needs to run hundreds of jobs without ever blocking."""

    def __init__(self, source: str, store: Store, bot: Bot) -> None:
        self.source, self.store, self.bot = source, store, bot
        self.username = ""
        self.jobs: dict[int, Job] = {}  # unfinished jobs
        self.by_user: dict[int, set[int]] = {}
        self.flights: dict[str, Job] = {}  # key -> job currently downloading it (single-flight)
        self.sem = asyncio.Semaphore(MAX_ACTIVE)
        self.up_sem = asyncio.Semaphore(UPLOAD_CONC)
        self.dirty: set[int] = set()
        self.probe_sem = asyncio.Semaphore(PROBE_CONC)
        self.probing: dict[int, int] = {}
        self.pause_until = 0.0
        self.http = None
        self.active = 0  # workers running right now
        self._fallback_no = int(time.time()) % 1_000_000

    # ---------------- link entry point: probe -> menu / auto ----------------
    @staticmethod
    def _simple_q(pref: str) -> str:
        return "a" if pref == "a" else pref if pref.isdigit() else "auto"

    async def handle_link(self, user, chat_id: int, url: str) -> None:
        uid = user.id
        mode = SOURCES[self.source].get("probe")
        try:
            pref = await self.store.get_quality(uid)
        except Exception:
            pref = "ask"
        if not mode:
            await self.submit(user, chat_id, url, self._simple_q(pref))
            return
        if len(self.by_user.get(uid, ())) + self.probing.get(uid, 0) >= USER_MAX_JOBS:
            await self._say(chat_id, f"⏳ You already have {USER_MAX_JOBS} jobs running. Wait for one to finish (/jobs).")
            return
        if len(self.jobs) >= MAX_QUEUE:
            await self._say(chat_id, "🔥 I'm at full capacity right now. Try again in a minute.")
            return
        try:
            ok = await self.store.hit(uid)
        except Exception:
            ok = True
        if not ok:
            await self._say(chat_id, "⏳ Slow down a bit — too many requests.")
            return
        # already downloaded before at the default quality -> instant, no menu
        if pref == "ask" and await self._cache_get(cache_key(url, "auto")):
            await self.submit(user, chat_id, url, "auto", count=False)
            return
        self.probing[uid] = self.probing.get(uid, 0) + 1
        status = None
        try:
            with contextlib.suppress(Exception):
                status = await self.bot.send_message(chat_id, "🔎 Detecting qualities…")
            info = await self._probe(url)
        finally:
            self.probing[uid] -= 1
            if self.probing[uid] <= 0:
                self.probing.pop(uid, None)
        if status is not None:
            with contextlib.suppress(Exception):
                await self.bot.delete_message(chat_id, status.message_id)
        q = self._decide(info, pref, mode) if info else "auto"  # probe failed -> just try the download
        if q is None:
            await self._send_menu(user, chat_id, url, info)
        else:
            await self.submit(user, chat_id, url, q, count=False)

    async def _probe(self, url: str) -> dict | None:
        pk = hashlib.sha1(canon_url(url).encode()).hexdigest()[:20]
        try:
            cached = await self.store.pinfo_get(self.source, pk)
        except Exception:
            cached = None
        if cached:
            return cached
        spec = {"mode": "probe", "url": url, "source": self.source,
                "cookies": str(COOKIES_DIR / f"{self.source}.txt"), "verbose": False}
        out = b""
        async with self.probe_sem:
            proc = await asyncio.create_subprocess_exec(
                sys.executable, str(WORKER_PY), stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE, start_new_session=True, limit=16 * 1024 * 1024,
            )
            try:
                out, _ = await asyncio.wait_for(proc.communicate(json.dumps(spec).encode()), PROBE_TIMEOUT)
            except Exception:
                out = b""
            finally:
                self._kill(proc)
        info = None
        for line in out.decode("utf-8", "replace").splitlines():
            try:
                ev = json.loads(line)
            except ValueError:
                continue
            if ev.get("e") == "formats":
                info = ev
        if info:
            with contextlib.suppress(Exception):
                await self.store.pinfo_put(self.source, pk, info)
        return info

    @staticmethod
    def _decide(info: dict, pref: str, mode: str) -> str | None:
        """None = show the quality menu; otherwise the quality to download right away."""
        opts = info.get("options") or []  # sorted best -> worst
        limit = MAX_FILE_MB * 1024 * 1024
        fits = [o for o in opts if not o.get("size") or o["size"] <= limit]
        if pref == "a":
            return "a"
        if pref == "max":
            return str(fits[0]["h"]) if fits else "auto"
        if pref.isdigit():
            ok = [o for o in fits if o["p"] <= int(pref)]
            if ok:
                return str(ok[0]["h"])
            return str(fits[-1]["h"]) if fits else "auto"
        if not opts:
            return "auto"
        dur = info.get("duration") or 0
        biggest = max((o.get("size") or 0 for o in opts), default=0)
        if len(opts) >= 2 and (mode == "always" or dur >= MENU_MIN_SEC or biggest > 30 * 1024 * 1024):
            return None
        return "auto"

    async def _send_menu(self, user, chat_id: int, url: str, info: dict) -> None:
        token = secrets.token_hex(4)
        opts = info.get("options") or []
        audio = info.get("audio")
        await self.store.probe_put(token, {"uid": user.id, "url": url, "opts": opts, "audio": audio})
        limit = MAX_FILE_MB * 1024 * 1024
        b = InlineKeyboardBuilder()
        any_big = False
        for i, o in enumerate(opts):
            big = bool(o.get("size") and o["size"] > limit)
            any_big = any_big or big
            size = (("~" if o.get("est") else "") + hsize(o["size"])) if o.get("size") else "size n/a"
            b.button(text=f"{'🚫' if big else '🎞'} {o['p']}p {quality_tag(o['p'])} · {size}", callback_data=f"q:{token}:{i}")
        if audio:
            asz = f"~{hsize(audio['size'])}" if audio.get("size") else "size n/a"
            b.button(text=f"🎵 MP3 audio · {asz}", callback_data=f"q:{token}:a")
        b.button(text="✖️ Close", callback_data=f"q:{token}:x")
        b.adjust(1)
        dur = int(info.get("duration") or 0)
        cap = f"🎬 <b>{html.escape((info.get('title') or 'Video')[:150])}</b>\n"
        if dur:
            cap += f"⏱ {dur // 3600:02d}:{dur % 3600 // 60:02d}:{dur % 60:02d}\n"
        cap += f"🔗 {html.escape(url[:200])}\n\n"
        if any_big:
            cap += f"🚫 = over the {MAX_FILE_MB} MB Telegram limit\n"
        cap += "Pick a quality 👇"
        thumb = await self._fetch_thumb(info["thumb"]) if info.get("thumb") else None
        try:
            if thumb:
                await self.bot.send_photo(chat_id, BufferedInputFile(thumb, "preview.jpg"), caption=cap, reply_markup=b.as_markup())
                return
        except Exception:
            log_bot.debug("menu photo failed", exc_info=True)
        await self.bot.send_message(chat_id, cap, reply_markup=b.as_markup())

    # ---------------- submit ----------------
    async def submit(self, user, chat_id: int, url: str, quality: str = "auto", *, count: bool = True) -> Job | None:
        uid = user.id
        if len(self.by_user.get(uid, ())) >= USER_MAX_JOBS:
            await self._say(chat_id, f"⏳ You already have {USER_MAX_JOBS} jobs running. Wait for one to finish (/jobs).")
            return None
        if len(self.jobs) >= MAX_QUEUE:
            await self._say(chat_id, "🔥 I'm at full capacity right now. Try again in a minute.")
            return None
        try:
            ok = await self.store.hit(uid) if count else True
        except Exception:
            ok = True  # Redis hiccup must never block users
        if not ok:
            await self._say(chat_id, "⏳ Slow down a bit — too many requests.")
            return None
        try:
            no = await self.store.next_job_no(self.source)
        except Exception:
            self._fallback_no += 1
            no = self._fallback_no
        job = Job(self, no, user, chat_id, url, quality)
        self.jobs[no] = job
        self.by_user.setdefault(uid, set()).add(no)
        leader = self.flights.get(job.key)  # sync get+set: no race between jobs
        if leader is None:
            self.flights[job.key] = job
        else:
            job.leader = leader
        job.task = asyncio.create_task(self._guard(job))
        return job

    async def _say(self, chat_id: int, text: str) -> None:
        with contextlib.suppress(Exception):
            await self.bot.send_message(chat_id, text)

    # ---------------- lifecycle of one job ----------------
    async def _guard(self, job: Job) -> None:
        t0 = time.monotonic()
        try:
            await self._send_card(job)
            await self._drive(job)
        except (JobCancelled, asyncio.CancelledError):
            job.err_msg = "Cancelled"
            await self._finish(job, "cancelled")
        except SharedFailure as e:
            job.plain_err = str(e)
            job.err_msg = html.escape(str(e))
            await self.store.record(self.source, False)
            await self._finish(job, "failed")
        except DownloadError as e:
            job.plain_err = str(e)
            await self.store.record(self.source, False)
            eid = await report_error(
                self.store, source=self.source, kind="download", category=e.category, user=job.user,
                chat_id=job.chat_id, url=job.url, mode="audio" if job.audio else f"video {job.quality}", exc=e, raw=e.raw,
                user_msg=str(e), fmt=e.fmt, attempt=None, elapsed=time.monotonic() - t0, ytlog=e.log,
                extra={"job": f"#{job.no} {job.name}", "attempt_chain": job.attempt},
            )
            job.err_msg = f"{html.escape(str(e))}\nref <code>{eid}</code>"
            await self._finish(job, "failed")
        except Exception as e:  # never let one job take the bot down
            log_bot.exception("job #%s crashed", job.no)
            await self.store.record(self.source, False)
            eid = await report_error(
                self.store, source=self.source, kind="job", category="unknown", user=job.user,
                chat_id=job.chat_id, url=job.url, exc=e, user_msg="Something went wrong. Try again later.",
                elapsed=time.monotonic() - t0, extra={"job": f"#{job.no} {job.name}", "status": job.status},
            )
            job.plain_err = "Something went wrong. Try again later."
            job.err_msg = f"Something went wrong. Try again later.\nref <code>{eid}</code>"
            await self._finish(job, "failed")
        finally:
            if self.flights.get(job.key) is job:
                self.flights.pop(job.key, None)
            job.finished.set()
            await self._cleanup(job)

    async def _drive(self, job: Job) -> None:
        # 1) instant path: someone already downloaded this exact content
        while True:
            cached = await self._cache_get(job.key)
            if cached:
                await self._deliver_cached(job, cached)
                return
            leader = job.leader
            if leader is None:
                break
            # 2) same link is downloading right now -> ride along, no second download
            while not leader.finished.is_set():
                if job.cancel.is_set():
                    raise JobCancelled()
                job.status, job.pct, job.title = leader.status, leader.pct, leader.title or job.title
                job.done, job.total, job.speed, job.eta = leader.done, leader.total, leader.speed, leader.eta
                job.up_done, job.up_total = leader.up_done, leader.up_total
                job.touch()
                with contextlib.suppress(asyncio.TimeoutError):
                    await asyncio.wait_for(leader.finished.wait(), 1.5)
            if leader.status == "failed":
                raise SharedFailure(leader.plain_err or "Couldn't download that link.")
            # leader finished OK (cache hit on the next loop) or was cancelled (someone must take over)
            job.leader = None
            cur = self.flights.get(job.key)
            if cur is None:
                self.flights[job.key] = job
            elif cur is not job:
                job.leader = cur
        # 3) we are the downloader
        res = await self._download(job)
        await self._upload(job, res)

    # ---------------- download in an isolated process ----------------
    async def _slot(self, job: Job) -> str:
        member = f"{self.source}:{os.getpid()}:{job.no}"
        while True:
            if job.cancel.is_set():
                raise JobCancelled()
            try:
                ok = await self.store.slot_acquire(member)
            except Exception:
                ok = True  # Redis down: per-bot cap still protects the VM
            if ok:
                return member
            await asyncio.sleep(0.5 + random.random() * 0.7)

    async def _download(self, job: Job) -> dict:
        async with self.sem:
            member = await self._slot(job)
            renew = asyncio.create_task(self._renew(member))
            self.active += 1
            try:
                return await self._run_worker(job)
            finally:
                self.active -= 1
                renew.cancel()
                with contextlib.suppress(Exception):
                    await self.store.slot_release(member)

    async def _renew(self, member: str) -> None:
        while True:
            await asyncio.sleep(30)
            with contextlib.suppress(Exception):
                await self.store.slot_renew(member)

    @staticmethod
    def _kill(proc: asyncio.subprocess.Process | None) -> None:
        if proc and proc.returncode is None:
            with contextlib.suppress(Exception):
                os.killpg(proc.pid, signal.SIGKILL)
            with contextlib.suppress(Exception):
                proc.kill()

    async def _run_worker(self, job: Job) -> dict:
        DOWNLOAD_DIR.mkdir(parents=True, exist_ok=True)
        try:
            free = shutil.disk_usage(DOWNLOAD_DIR).free
        except Exception:
            free = None
        if free is not None and free < MIN_FREE_MB * 1024 * 1024:
            raise DownloadError(
                "The server is low on storage right now. Try again in a few minutes.", category="disk_full",
                raw=f"free disk {free // 1048576}MB < MIN_FREE_MB={MIN_FREE_MB}",
            )
        job.workdir = Path(tempfile.mkdtemp(prefix=f"{self.source}_{job.no}_", dir=DOWNLOAD_DIR))
        spec = {
            "url": job.url, "source": self.source, "outdir": str(job.workdir), "audio": job.audio,
            "height": job.height, "mode": "download",
            "playlist": SOURCES[self.source]["playlist"], "max_mb": MAX_FILE_MB,
            "max_h": SOURCE_HEIGHT.get(self.source, MAX_HEIGHT),
            "cookies": str(COOKIES_DIR / f"{self.source}.txt"), "verbose": bool(_int("YTDLP_VERBOSE", 0)),
        }
        job.set("starting")
        proc = await asyncio.create_subprocess_exec(
            sys.executable, str(WORKER_PY),
            stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
            start_new_session=True, limit=16 * 1024 * 1024,
        )
        job.proc = proc
        stderr_tail: list[str] = []

        async def drain_err() -> None:
            while True:
                line = await proc.stderr.readline()
                if not line:
                    return
                stderr_tail.append(line.decode("utf-8", "replace").rstrip()[:500])
                del stderr_tail[:-120]

        err_task = asyncio.create_task(drain_err())
        proc.stdin.write(json.dumps(spec).encode())
        await proc.stdin.drain()
        proc.stdin.close()

        t0 = last = time.monotonic()
        got_info = False
        result: dict | None = None
        failure: dict | None = None
        info_title = ""
        try:
            while True:
                now = time.monotonic()
                if job.cancel.is_set():
                    raise JobCancelled()
                limit = (
                    PROCESS_TIMEOUT if job.status == "processing"
                    else STALL_TIMEOUT if got_info else EXTRACT_TIMEOUT
                )
                if now - last > limit or now - t0 > JOB_TIMEOUT:
                    why = "no data for %ds (%s)" % (now - last, "processing" if job.status == "processing"
                                                     else "downloading" if got_info else "reading link")
                    raise DownloadError(
                        _USER_MSG["timeout"], category="timeout", raw=f"Worker killed: {why}",
                        log=[f"[attempt] {job.attempt}", *stderr_tail[-40:]],
                    )
                try:
                    line = await asyncio.wait_for(proc.stdout.readline(), timeout=1.0)
                except asyncio.TimeoutError:
                    continue
                if not line:
                    break
                try:
                    ev = json.loads(line)
                except ValueError:
                    continue
                last = time.monotonic()
                kind = ev.get("e")
                if kind == "info":
                    got_info = True
                    job.title = (ev.get("title") or "")[:200]
                    info_title = job.title
                    job.touch()
                    if ev.get("thumb"):
                        asyncio.create_task(self._attach_preview(job, ev["thumb"]))
                elif kind == "progress":
                    job.status = "downloading" if job.status in ("starting", "downloading") else job.status
                    job.pct = float(ev.get("pct") or job.pct)
                    job.done = ev.get("done") or job.done
                    job.total = ev.get("total") or job.total
                    job.speed, job.eta = ev.get("speed"), ev.get("eta")
                    job.touch()
                elif kind == "phase":
                    job.set("processing")
                elif kind == "attempt":
                    job.attempt = (job.attempt + " > " if job.attempt else "") + str(ev.get("name"))
                    got_info, job.pct, job.status = False, 0.0, "starting"
                    job.touch()
                elif kind == "done":
                    result = ev
                elif kind == "error":
                    failure = ev
            await proc.wait()
        except BaseException:
            self._kill(proc)
            raise
        finally:
            self._kill(proc)
            with contextlib.suppress(Exception):
                await asyncio.wait_for(err_task, 2)
            err_task.cancel()

        if result is not None:
            result.setdefault("title", info_title)
            return result
        raw = (failure or {}).get("raw") or f"worker exited with code {proc.returncode} without a result"
        cat = _classify(raw)
        log = list((failure or {}).get("log") or []) + (["--- worker stderr ---", *stderr_tail] if stderr_tail else [])
        raise DownloadError(
            _USER_MSG.get(cat, "Couldn't download that link."), category=cat, raw=raw,
            log=log, fmt=f"attempts: {job.attempt}",
        )

    # ---------------- preview ----------------
    async def _fetch_thumb(self, url: str) -> bytes | None:
        import aiohttp

        if self.http is None:
            self.http = aiohttp.ClientSession(
                timeout=aiohttp.ClientTimeout(total=8), headers={"User-Agent": "Mozilla/5.0"}
            )
        try:
            async with self.http.get(url) as r:
                if r.status != 200 or not r.headers.get("Content-Type", "").startswith("image/"):
                    return None
                data = await r.content.read(3_000_000)
                return data if 500 < len(data) < 3_000_000 else None
        except Exception:
            return None

    async def _attach_preview(self, job: Job, url: str) -> None:
        """Swap the text card for a photo card showing a snapshot of the media."""
        data = await self._fetch_thumb(url)
        if not data or job.status in FINAL or job.msg_id is None or job.is_photo:
            return
        try:
            old = job.msg_id
            text = job.text()
            m = await self.bot.send_photo(
                job.chat_id, BufferedInputFile(data, "preview.jpg"), caption=text, reply_markup=job.kb()
            )
            job.msg_id, job.is_photo, job.last_text = m.message_id, True, text
            with contextlib.suppress(Exception):
                await self.bot.delete_message(job.chat_id, old)
        except TelegramRetryAfter as e:
            self.pause_until = time.monotonic() + e.retry_after
        except Exception:
            log_bot.debug("preview failed for job %s", job.no, exc_info=True)

    # ---------------- upload + cache ----------------
    async def _upload(self, job: Job, res: dict) -> None:
        title = (res.get("title") or job.title or "").strip()
        files = [Path(f["path"]) for f in res["files"]]
        single = len(files) == 1
        media = [
            Media(p, _kind(p), title, int(res["duration"]) if single and res.get("duration") else None,
                  res.get("width") if single else None, res.get("height") if single else None)
            for p in files
        ]
        job.up_total = sum(f["size"] for f in res["files"])
        job.up_done = 0
        job.set("uploading")
        async with self.up_sem:
            items = await self._send_files(job, media)
        job.ok = True
        await self._cache_put(job, title, items)
        await self.store.record(self.source, True)
        await self._finish(job, "done", title=title, size=job.up_total)

    def _caption(self, job: Job, title: str) -> str:
        t = html.escape(title[:180]) if title else ""
        tag = f"#{job.no} · {job.name}" + (" · MP3" if job.audio else f" · {job.height}p" if job.height else "")
        via = f" · @{self.username}" if self.username else ""
        return (f"{t}\n\n" if t else "") + f"<i>{tag}{via}</i>"

    async def _send_files(self, job: Job, media: list[Media]) -> list[dict]:
        cap = self._caption(job, media[0].title)
        sent: list[tuple[Media, Message]] = []
        if 1 < len(media) <= 10 and all(x.kind in ("photo", "video") for x in media):
            try:
                b = MediaGroupBuilder()
                for i, x in enumerate(media):
                    c = cap if i == 0 else None
                    if x.kind == "photo":
                        b.add_photo(media=ProgressFile(x.path, job), caption=c)
                    else:
                        b.add_video(media=ProgressFile(x.path, job), caption=c, width=x.width,
                                    height=x.height, duration=x.duration, supports_streaming=True)
                msgs = await self._retry(lambda: self.bot.send_media_group(job.chat_id, b.build()))
                return [self._item(x, m) for x, m in zip(media, msgs)]
            except TelegramBadRequest as e:
                log_bot.warning("media group failed (%s), sending one by one", e)
                job.up_done = 0
        for i, x in enumerate(media):
            m = await self._send_one(job, x, cap if i == 0 else None)
            sent.append((x, m))
        return [self._item(x, m) for x, m in sent]

    async def _retry(self, fn):
        for attempt in range(3):
            try:
                return await fn()
            except TelegramRetryAfter as e:
                if attempt == 2:
                    raise
                await asyncio.sleep(e.retry_after + 0.5)

    async def _send_one(self, job: Job, x: Media, caption: str | None) -> Message:
        cid = job.chat_id
        try:
            if x.kind == "video":
                return await self._retry(lambda: self.bot.send_video(
                    cid, ProgressFile(x.path, job), caption=caption, duration=x.duration, width=x.width,
                    height=x.height, supports_streaming=True))
            if x.kind == "photo":
                return await self._retry(lambda: self.bot.send_photo(cid, ProgressFile(x.path, job), caption=caption))
            if x.kind == "audio":
                return await self._retry(lambda: self.bot.send_audio(
                    cid, ProgressFile(x.path, job), caption=caption, duration=x.duration, title=(x.title[:64] or None)))
            return await self._retry(lambda: self.bot.send_document(cid, ProgressFile(x.path, job), caption=caption))
        except TelegramBadRequest as e:
            log_bot.warning("send as %s failed (%s), falling back to document", x.kind, e)
            job.up_done = 0
            return await self._retry(lambda: self.bot.send_document(cid, ProgressFile(x.path, job), caption=caption))

    @staticmethod
    def _item(x: Media, m: Message) -> dict:
        if m.video:
            k, fid = "video", m.video.file_id
        elif m.photo:
            k, fid = "photo", m.photo[-1].file_id
        elif m.audio:
            k, fid = "audio", m.audio.file_id
        elif m.animation:
            k, fid = "video", m.animation.file_id
        else:
            k, fid = "document", m.document.file_id
        return {"k": k, "f": fid, "d": x.duration, "w": x.width, "h": x.height, "t": x.title}

    async def _cache_get(self, key: str) -> dict | None:
        try:
            return await self.store.cache_get(self.source, key)
        except Exception:
            return None

    async def _cache_put(self, job: Job, title: str, items: list[dict]) -> None:
        with contextlib.suppress(Exception):
            await self.store.cache_put(self.source, job.key, {"title": title, "items": items, "url": job.url})

    async def _deliver_cached(self, job: Job, cached: dict) -> None:
        items = cached["items"]
        title = cached.get("title") or ""
        job.title = title
        job.set("uploading")
        cap = self._caption(job, title)
        cid = job.chat_id
        try:
            if 1 < len(items) <= 10 and all(i["k"] in ("photo", "video") for i in items):
                b = MediaGroupBuilder()
                for n, i in enumerate(items):
                    c = cap if n == 0 else None
                    if i["k"] == "photo":
                        b.add_photo(media=i["f"], caption=c)
                    else:
                        b.add_video(media=i["f"], caption=c, width=i.get("w"), height=i.get("h"),
                                    duration=i.get("d"), supports_streaming=True)
                await self._retry(lambda: self.bot.send_media_group(cid, b.build()))
            else:
                for n, i in enumerate(items):
                    c = cap if n == 0 else None
                    if i["k"] == "video":
                        await self._retry(lambda: self.bot.send_video(
                            cid, i["f"], caption=c, duration=i.get("d"), width=i.get("w"), height=i.get("h"),
                            supports_streaming=True))
                    elif i["k"] == "photo":
                        await self._retry(lambda: self.bot.send_photo(cid, i["f"], caption=c))
                    elif i["k"] == "audio":
                        await self._retry(lambda: self.bot.send_audio(cid, i["f"], caption=c, duration=i.get("d")))
                    else:
                        await self._retry(lambda: self.bot.send_document(cid, i["f"], caption=c))
        except TelegramBadRequest as e:
            # stale/invalid file_id -> forget it and download for real
            log_bot.warning("cached file_id rejected (%s); purging", e)
            with contextlib.suppress(Exception):
                await self.store.cache_del(self.source, job.key)
            job.status = "queued"
            res = await self._download(job)
            await self._upload(job, res)
            return
        job.ok = True
        await self.store.record(self.source, True)
        await self._finish(job, "done", title=title, size=0, cached=True)

    # ---------------- finishing / cleanup ----------------
    async def _finish(self, job: Job, status: str, *, title: str = "", size: int = 0, cached: bool = False) -> None:
        job.status = status
        with contextlib.suppress(Exception):
            await self.store.hist_add(self.source, job.uid, {
                "n": job.no, "name": job.name, "title": (title or job.title)[:120], "url": job.url,
                "audio": job.audio, "q": job.quality, "ok": status == "done", "st": status, "ts": time.time(),
                "size": size, "cached": cached, "err": html.unescape(job.err_msg.split("\n")[0])[:120] if status != "done" else "",
            })
        if status == "done":
            if job.msg_id:
                with contextlib.suppress(Exception):
                    await self.bot.delete_message(job.chat_id, job.msg_id)
        else:
            await self._edit(job, force=True)

    async def _cleanup(self, job: Job) -> None:
        self._kill(job.proc)
        if job.workdir:
            shutil.rmtree(job.workdir, ignore_errors=True)
        self.jobs.pop(job.no, None)
        self.dirty.discard(job.no)
        s = self.by_user.get(job.uid)
        if s:
            s.discard(job.no)
            if not s:
                self.by_user.pop(job.uid, None)

    # ---------------- cards (live UI) ----------------
    async def _send_card(self, job: Job) -> None:
        text = job.text()
        try:
            m = await self.bot.send_message(job.chat_id, text, reply_markup=job.kb())
        except TelegramRetryAfter as e:
            await asyncio.sleep(e.retry_after + 0.2)
            m = await self.bot.send_message(job.chat_id, text, reply_markup=job.kb())
        job.msg_id, job.last_text, job.last_edit = m.message_id, text, time.monotonic()

    async def _edit(self, job: Job, force: bool = False) -> None:
        if job.msg_id is None:
            return
        text = job.text()
        if text == job.last_text and not force:
            return
        job.last_edit = time.monotonic()
        try:
            if job.is_photo:
                await self.bot.edit_message_caption(chat_id=job.chat_id, message_id=job.msg_id,
                                                    caption=text, reply_markup=job.kb())
            else:
                await self.bot.edit_message_text(text, chat_id=job.chat_id, message_id=job.msg_id,
                                                 reply_markup=job.kb())
            job.last_text = text
        except TelegramRetryAfter as e:
            self.pause_until = time.monotonic() + e.retry_after
            job.touch()
        except TelegramBadRequest as e:
            if "not modified" in str(e):
                job.last_text = text
        except Exception:
            log_bot.debug("card edit failed for job %s", job.no, exc_info=True)

    async def ui_loop(self) -> None:
        """Batches card edits so hundreds of jobs never trip Telegram's flood limits."""
        while True:
            await asyncio.sleep(0.7)
            now = time.monotonic()
            if now < self.pause_until or not self.dirty:
                continue
            gap = max(2.0, len(self.jobs) / 10)  # more jobs -> each card refreshes a little less often
            due: list[Job] = []
            for n in list(self.dirty):
                j = self.jobs.get(n)
                if j is None or j.status in FINAL:
                    self.dirty.discard(n)
                elif now - j.last_edit >= gap:
                    due.append(j)
            due.sort(key=lambda j: j.last_edit)
            batch = due[:12]
            for j in batch:
                self.dirty.discard(j.no)
            if batch:
                await asyncio.gather(*(self._edit(j) for j in batch), return_exceptions=True)

    async def live_loop(self) -> None:
        while True:
            with contextlib.suppress(Exception):
                await self.store.live_set(self.source, {
                    "active": self.active, "waiting": max(0, len(self.jobs) - self.active),
                    "pid": os.getpid(), "ts": int(time.time()),
                })
            await asyncio.sleep(5)

    def user_jobs(self, uid: int) -> list[Job]:
        return sorted((self.jobs[n] for n in self.by_user.get(uid, ()) if n in self.jobs), key=lambda j: j.no)

    async def shutdown(self) -> None:
        for j in list(self.jobs.values()):
            self._kill(j.proc)
            if j.workdir:
                shutil.rmtree(j.workdir, ignore_errors=True)
        if self.http is not None:
            await self.http.close()


# ---------------- history view ----------------
HIST_PAGE = 5


async def history_view(store: Store, source: str, uid: int, page: int):
    total = await store.hist_len(source, uid)
    if not total:
        return "📭 No downloads yet. Send me a link!", None
    pages = (total + HIST_PAGE - 1) // HIST_PAGE
    page = max(0, min(page, pages - 1))
    recs = await store.hist_page(source, uid, page * HIST_PAGE, HIST_PAGE)
    lines = [f"<b>📜 Your history</b> · {total} total · page {page + 1}/{pages}", ""]
    row: list[InlineKeyboardButton] = []
    for rec in recs:
        icon = "✅" if rec.get("ok") else ("🛑" if rec.get("st") == "cancelled" else "❌")
        t = html.escape((rec.get("title") or rec.get("url") or "")[:70])
        extra = " ⚡" if rec.get("cached") else ""
        lines.append(f"{icon} <b>#{rec['n']}</b> · {html.escape(rec['name'])}{extra}\n   {t}\n   🕒 {ago(rec['ts'])}"
                     + (f" · {html.escape(rec['err'])}" if rec.get("err") else ""))
        row.append(InlineKeyboardButton(text=f"📥 #{rec['n']}", callback_data=f"h:r:{rec['n']}"))
    rows = [row]
    nav = []
    if page > 0:
        nav.append(InlineKeyboardButton(text="⬅️ Newer", callback_data=f"h:p:{page - 1}"))
    if page < pages - 1:
        nav.append(InlineKeyboardButton(text="Older ➡️", callback_data=f"h:p:{page + 1}"))
    if nav:
        rows.append(nav)
    return "\n".join(lines), InlineKeyboardMarkup(inline_keyboard=rows)


def build_router(source: str, store: Store, hub: Hub) -> Router:
    meta = SOURCES[source]
    r = Router()  # works in private chats AND groups

    async def gate(uid: int) -> str | None:
        if ALLOWED_USERS and uid not in ALLOWED_USERS and uid not in ADMIN_IDS:
            return "🔒 This bot is private."
        try:
            if await store.is_banned(uid):
                return "🚫 You're banned from this bot."
            if not await store.is_enabled(source):
                return "🛠 Down for maintenance. Back soon."
        except Exception:
            return None  # fail open
        return None

    async def touch_user(uid: int) -> None:
        with contextlib.suppress(Exception):
            await store.add_user(source, uid)

    @r.message(CommandStart())
    async def on_start(m: Message) -> None:
        await touch_user(m.from_user.id)
        await m.answer(
            f"{meta['emoji']} <b>{meta['title']} Downloader</b>\n\n"
            f"Send me one or more {meta['title']} links and I'll download them — "
            "you can run several jobs at once.\n\n"
            "/history — everything you've downloaded\n/jobs — your running jobs\n/help — details"
        )

    @r.message(Command("help"))
    async def on_help(m: Message) -> None:
        await touch_user(m.from_user.id)
        await m.answer(
            f"{meta['emoji']} <b>{meta['title']} Downloader</b>\n\n"
            f"1. Copy a link from {meta['title']}\n"
            "2. Send it here (several links at once is fine)\n"
            "3. Watch the live progress, get your file\n\n"
            "Every job gets a number and a name. Use /jobs to see or cancel them and /history to get "
            "anything you downloaded before.\n\n"
            f"Max file size: {MAX_FILE_MB} MB · quality up to {SOURCE_HEIGHT.get(source, MAX_HEIGHT)}p\n"
            "If a download fails you get a ref code, and the admin automatically receives the full error log."
        )

    @r.message(Command("history"))
    async def on_history(m: Message) -> None:
        await touch_user(m.from_user.id)
        text, kb = await history_view(store, source, m.from_user.id, 0)
        await m.answer(text, reply_markup=kb)

    @r.message(Command("jobs"))
    async def on_jobs(m: Message) -> None:
        jobs = hub.user_jobs(m.from_user.id)
        if not jobs:
            await m.answer("😴 No running jobs. Send me a link!")
            return
        lines = [f"<b>🧾 Your jobs ({len(jobs)})</b>", ""]
        b = InlineKeyboardBuilder()
        for j in jobs:
            st = {"queued": "⏳ waiting", "starting": "🔎 reading", "downloading": f"⬇️ {j.pct:.0f}%",
                  "processing": "⚙️ processing", "uploading": "📤 uploading"}.get(j.status, j.status)
            lines.append(f"<b>#{j.no}</b> · {html.escape(j.name)} · {st}\n   {html.escape((j.title or j.url)[:60])}")
            b.button(text=f"✖️ Cancel #{j.no}", callback_data=f"j:c:{j.no}")
        b.adjust(2)
        await m.answer("\n".join(lines), reply_markup=b.as_markup())

    QOPTS = [("ask", "❓ Ask me every time"), ("max", "⭐ Best available"), ("1080", "1080p"),
             ("720", "720p"), ("480", "480p"), ("360", "360p"), ("a", "🎵 Audio only (MP3)")]

    async def quality_kb(uid: int):
        cur = await store.get_quality(uid)
        b = InlineKeyboardBuilder()
        for v, t in QOPTS:
            b.button(text=("✅ " if v == cur else "") + t, callback_data=f"pq:{v}")
        b.adjust(1)
        return b.as_markup()

    QTEXT = ("🎚 <b>Default quality</b>\n\nChoose \"Ask me\" to get a quality menu for long videos, "
             "or pick one to skip the menu and always download that quality (or the closest below it).")

    @r.message(Command("quality"))
    async def on_quality_cmd(m: Message) -> None:
        await touch_user(m.from_user.id)
        await m.answer(QTEXT, reply_markup=await quality_kb(m.from_user.id))

    @r.callback_query(F.data.startswith("pq:"))
    async def on_pref(cb: CallbackQuery) -> None:
        v = cb.data.split(":", 1)[1]
        if v not in {x for x, _ in QOPTS}:
            await cb.answer()
            return
        await store.set_quality(cb.from_user.id, v)
        with contextlib.suppress(TelegramBadRequest):
            await cb.message.edit_text(QTEXT, reply_markup=await quality_kb(cb.from_user.id))
        await cb.answer("Saved ✅")

    @r.message(F.text)
    async def on_text(m: Message) -> None:
        uid = m.from_user.id
        private = m.chat.type == "private"
        urls = list(dict.fromkeys(u.rstrip(").,;!") for u in URL_RE.findall(m.text)))
        mine = [u for u in urls if url_source(u) == source]
        if not private and not mine:
            return  # in groups stay silent unless it's one of our links
        await touch_user(uid)
        if not urls:
            await m.answer(f"Send me a {meta['title']} link.")
            return
        if not mine:
            other = next((url_source(u) for u in urls if url_source(u)), None)
            names = await store.usernames()
            if other and names.get(other):
                await m.answer(f"That's a {SOURCES[other]['title']} link — use @{names[other]} for it.")
            else:
                await m.answer(f"I only handle {meta['title']} links.")
            return

        blocked = await gate(uid)
        if blocked:
            await m.answer(blocked)
            return

        for u in mine[:USER_MAX_JOBS]:
            await hub.handle_link(m.from_user, m.chat.id, u)

    @r.callback_query(F.data.startswith("q:"))
    async def on_quality(cb: CallbackQuery) -> None:
        _, token, i = cb.data.split(":", 2)
        pr = await store.probe_get(token)
        if not pr:
            await cb.answer("Menu expired — send the link again.", show_alert=True)
            return
        if pr["uid"] != cb.from_user.id:
            await cb.answer("This menu isn't yours.", show_alert=True)
            return
        if i == "x":
            with contextlib.suppress(Exception):
                await cb.message.delete()
            await cb.answer()
            return
        blocked = await gate(cb.from_user.id)
        if blocked:
            await cb.answer(blocked, show_alert=True)
            return
        limit = MAX_FILE_MB * 1024 * 1024
        if i == "a":
            q, size = "a", None
        else:
            try:
                o = pr["opts"][int(i)]
            except (ValueError, IndexError):
                await cb.answer("Menu expired — send the link again.", show_alert=True)
                return
            q, size = str(o["h"]), o.get("size")
        if size and size > limit:
            await cb.answer(f"That's over the {MAX_FILE_MB} MB Telegram limit. Pick a lower quality.", show_alert=True)
            return
        await cb.answer()
        with contextlib.suppress(Exception):
            await cb.message.delete()
        await hub.submit(cb.from_user, cb.message.chat.id, pr["url"], q, count=False)

    @r.callback_query(F.data.startswith("j:c:"))
    async def on_cancel(cb: CallbackQuery) -> None:
        no = int(cb.data.split(":")[2])
        job = hub.jobs.get(no)
        if not job or job.uid != cb.from_user.id:
            await cb.answer("That job is already finished.", show_alert=True)
            return
        job.cancel.set()
        await cb.answer("Cancelling…")

    @r.callback_query(F.data.startswith("h:"))
    async def on_hist(cb: CallbackQuery) -> None:
        parts = cb.data.split(":")
        uid = cb.from_user.id
        if parts[1] == "p":
            text, kb = await history_view(store, source, uid, int(parts[2]))
            with contextlib.suppress(TelegramBadRequest):
                await cb.message.edit_text(text, reply_markup=kb)
            await cb.answer()
            return
        blocked = await gate(uid)
        if blocked:
            await cb.answer(blocked, show_alert=True)
            return
        rec = await store.hist_find(source, uid, int(parts[2]))
        if not rec:
            await cb.answer("Couldn't find that entry.", show_alert=True)
            return
        await cb.answer("Sending…")
        await hub.submit(cb.from_user, cb.message.chat.id, rec["url"], rec.get("q") or ("a" if rec.get("audio") else "auto"))

    return r


async def migrate_to_local(source: str, token: str, store: Store) -> None:
    """A bot token lives on ONE Bot API server. First run with a local server: log the bot out of Telegram's cloud once."""
    flag = f"{P}localapi:{source}:{hashlib.sha1(token.encode()).hexdigest()[:8]}"
    if await store.r.get(flag):
        return
    cloud = Bot(token)
    try:
        await cloud.log_out()
        log_bot.info("%s: moved from cloud Bot API to local server", source)
    except TelegramRetryAfter as e:
        log_bot.warning("%s: logOut rate limited (%ss)", source, e.retry_after)
        await asyncio.sleep(min(e.retry_after, 30))
    except Exception as e:  # already logged out / already on the local server
        log_bot.info("%s: logOut skipped (%s)", source, e)
    finally:
        with contextlib.suppress(Exception):
            await cloud.session.close()
    await store.r.set(flag, "1")


def _sweep_stale(source: str) -> None:
    """Remove leftovers of jobs that were running when this process last died."""
    if not DOWNLOAD_DIR.exists():
        return
    cutoff = time.time() - 1800
    for d in DOWNLOAD_DIR.glob(f"{source}_*"):
        with contextlib.suppress(Exception):
            if d.stat().st_mtime < cutoff:
                shutil.rmtree(d, ignore_errors=True)


async def run_bot(source: str) -> None:
    token = token_for(source)
    if not token:
        raise SystemExit(f"BOT_TOKEN_{source.upper()} is not set")
    if not WORKER_PY.exists():
        raise SystemExit(f"worker.py not found next to main.py ({WORKER_PY})")

    _sweep_stale(source)
    store = Store()
    if BOT_API_URL:
        await migrate_to_local(source, token, store)
    bot = make_bot(token)
    hub = Hub(source, store, bot)
    dp = Dispatcher()
    dp.include_router(build_router(source, store, hub))
    dp.errors.register(make_error_handler(store, source))

    me = await bot.get_me()
    hub.username = me.username or ""
    await store.set_username(source, me.username)
    await register_commands(bot, BOT_COMMANDS)
    log_bot.info("%s bot @%s started (active<=%d, queue<=%d, global slots=%d)",
                 source, me.username, MAX_ACTIVE, MAX_QUEUE, GLOBAL_SLOTS)
    bg = [asyncio.create_task(hub.ui_loop()), asyncio.create_task(hub.live_loop())]
    try:
        await dp.start_polling(bot, allowed_updates=["message", "callback_query"], handle_as_tasks=True)
    finally:
        for t in bg:
            t.cancel()
        await hub.shutdown()
        await store.close()


# ======================================================================
# ADMINPANELBOT
# ======================================================================
log_admin = logging.getLogger("admin")
store = Store()
router = Router()
router.message.filter(F.from_user.id.in_(ADMIN_IDS), F.chat.type == "private")
router.callback_query.filter(F.from_user.id.in_(ADMIN_IDS))

_tasks: set[asyncio.Task] = set()

# Every admin command. Re-registered with Telegram on EVERY start/deploy.
ADMIN_COMMANDS = [
    BotCommand(command="start", description="Open the admin panel"),
    BotCommand(command="panel", description="Open the admin panel"),
    BotCommand(command="errors", description="Recent errors (optionally: /errors tiktok)"),
    BotCommand(command="err", description="Full report for an error id: /err abc12345"),
    BotCommand(command="alerts", description="Error alerts on/off: /alerts on|off"),
    BotCommand(command="ban", description="Ban a user on all bots: /ban <id>"),
    BotCommand(command="unban", description="Unban a user: /unban <id>"),
    BotCommand(command="setlimit", description="Downloads per minute per user: /setlimit 5"),
    BotCommand(command="clearcache", description="Clear cached downloads: /clearcache or /clearcache tiktok"),
    BotCommand(command="cancel", description="Cancel the current action"),
]


class Broadcast(StatesGroup):
    text = State()
    confirm = State()


# ---------- keyboards / text ------------------------------------------------
async def menu_kb():
    b = InlineKeyboardBuilder()
    b.button(text="📊 Stats", callback_data="a:stats")
    b.button(text="🔌 Bots on/off", callback_data="a:bots")
    b.button(text="📢 Broadcast", callback_data="a:bc")
    b.button(text="🚨 Errors", callback_data="a:errs")
    on = await store.alerts_on()
    b.button(text=f"🔔 Alerts: {'ON' if on else 'OFF'}", callback_data="a:alerts")
    b.adjust(2, 2, 1)
    return b.as_markup()


def back_kb(extra=None):
    b = InlineKeyboardBuilder()
    for text, data in extra or []:
        b.button(text=text, callback_data=data)
    b.button(text="⬅️ Menu", callback_data="a:menu")
    b.adjust(1)
    return b.as_markup()


async def stats_text() -> str:
    names = await store.usernames()
    errs = await store.error_counts_today()
    lines = [f"<b>📊 Stats</b>  ·  👥 {await store.unique_users()} unique users", ""]
    for s, meta in SOURCES.items():
        st = await store.stats(s)
        off = "" if await store.is_enabled(s) else " ⛔"
        tag = f" @{names[s]}" if names.get(s) else ""
        live = await store.live_get(s)
        if live:
            run = f"🟢 {live.get('active', 0)} running · {live.get('waiting', 0)} waiting"
        else:
            run = "🔴 offline"
        lines.append(
            f"{meta['emoji']} <b>{meta['title']}</b>{tag}{off}\n"
            f"   {run}\n"
            f"   👥 {st['users']} · today ✅{st['today_ok']} ❌{st['today_fail']}"
            f" · all ✅{st['ok']} ❌{st['fail']} · 🚨{errs.get(s, 0)}"
        )
    lines += [
        "",
        f"⚙️ VM download slots: {await store.slots_in_use()}/{GLOBAL_SLOTS}",
        f"🚫 banned: {await store.banned_count()}  ·  ⏱ limit: {await store.get_rate()}/min"
        f"  ·  🚨 today: {sum(errs.values())}",
    ]
    return "\n".join(lines)


async def bots_kb():
    b = InlineKeyboardBuilder()
    for s, meta in SOURCES.items():
        mark = "✅" if await store.is_enabled(s) else "⛔"
        b.button(text=f"{mark} {meta['title']}", callback_data=f"tg:{s}")
    b.button(text="⬅️ Menu", callback_data="a:menu")
    b.adjust(2)
    return b.as_markup()


async def show(cb: CallbackQuery, text: str, kb) -> None:
    with contextlib.suppress(TelegramBadRequest):  # "message is not modified"
        await cb.message.edit_text(text, reply_markup=kb)
    await cb.answer()


# ---------- menu ------------------------------------------------------------
@router.message(CommandStart())
@router.message(Command("panel"))
async def on_start(m: Message, state: FSMContext) -> None:
    await state.clear()
    await m.answer("🛠 <b>Admin panel</b>", reply_markup=await menu_kb())


@router.message(Command("cancel"))
async def on_cancel(m: Message, state: FSMContext) -> None:
    await state.clear()
    await m.answer("Cancelled.", reply_markup=await menu_kb())


@router.callback_query(F.data == "a:menu")
async def cb_menu(cb: CallbackQuery, state: FSMContext) -> None:
    await state.clear()
    await show(cb, "🛠 <b>Admin panel</b>", await menu_kb())


@router.callback_query(F.data == "a:stats")
async def cb_stats(cb: CallbackQuery) -> None:
    await show(cb, await stats_text(), back_kb([("🔄 Refresh", "a:stats")]))


@router.callback_query(F.data == "a:bots")
async def cb_bots(cb: CallbackQuery) -> None:
    await show(cb, "🔌 Tap a bot to turn it on/off.\n(Off = users see a maintenance message.)", await bots_kb())


@router.callback_query(F.data.startswith("tg:"))
async def cb_toggle(cb: CallbackQuery) -> None:
    s = cb.data[3:]
    if s not in SOURCES:
        await cb.answer()
        return
    await store.set_enabled(s, not await store.is_enabled(s))
    await show(cb, "🔌 Tap a bot to turn it on/off.\n(Off = users see a maintenance message.)", await bots_kb())


# ---------- ban / limit -----------------------------------------------------
def _uid(cmd: CommandObject) -> int | None:
    try:
        return int((cmd.args or "").strip())
    except ValueError:
        return None


@router.message(Command("ban"))
async def on_ban(m: Message, command: CommandObject) -> None:
    uid = _uid(command)
    if uid is None:
        await m.answer("Usage: /ban <user_id>")
        return
    await store.ban(uid)
    await m.answer(f"🚫 Banned <code>{uid}</code> on all bots.")


@router.message(Command("unban"))
async def on_unban(m: Message, command: CommandObject) -> None:
    uid = _uid(command)
    if uid is None:
        await m.answer("Usage: /unban <user_id>")
        return
    await store.unban(uid)
    await m.answer(f"✅ Unbanned <code>{uid}</code>.")


@router.message(Command("setlimit"))
async def on_setlimit(m: Message, command: CommandObject) -> None:
    n = _uid(command)
    if n is None or n < 1:
        await m.answer("Usage: /setlimit <downloads per minute per user>")
        return
    await store.set_rate(n)
    await m.answer(f"⏱ Limit set to {n}/min per user.")


@router.message(Command("clearcache"))
async def on_clearcache(m: Message, command: CommandObject) -> None:
    arg = (command.args or "").strip().lower() or None
    if arg and arg not in SOURCES:
        await m.answer("Usage: /clearcache  or  /clearcache <" + "|".join(SOURCES) + ">")
        return
    n = await store.cache_clear(arg)
    await m.answer(f"🧹 Cleared {n} cached entries" + (f" for {arg}." if arg else "."))


# ---------- broadcast -------------------------------------------------------
@router.callback_query(F.data == "a:bc")
async def cb_bc(cb: CallbackQuery) -> None:
    b = InlineKeyboardBuilder()
    b.button(text="📣 All bots", callback_data="bc:all")
    for s, meta in SOURCES.items():
        b.button(text=f"{meta['emoji']} {meta['title']}", callback_data=f"bc:{s}")
    b.button(text="⬅️ Menu", callback_data="a:menu")
    b.adjust(1, 2)
    await show(cb, "📢 Who gets the broadcast?", b.as_markup())


@router.callback_query(F.data.startswith("bc:"))
async def cb_bc_target(cb: CallbackQuery, state: FSMContext) -> None:
    target = cb.data[3:]
    if target != "all" and target not in SOURCES:
        await cb.answer()
        return
    await state.set_state(Broadcast.text)
    await state.update_data(target=target)
    await show(
        cb,
        "✍️ Send the broadcast text now. Telegram formatting works.\n"
        "(Text only — files can't be shared across different bots.)\n\n/cancel to abort.",
        None,
    )


@router.message(Broadcast.text, F.text, ~F.text.startswith("/"))
async def on_bc_text(m: Message, state: FSMContext) -> None:
    data = await state.get_data()
    await state.update_data(text=m.html_text)
    await state.set_state(Broadcast.confirm)
    b = InlineKeyboardBuilder()
    b.button(text="✅ Send", callback_data="bcgo")
    b.button(text="✖️ Cancel", callback_data="a:menu")
    await m.answer(f"<b>Preview</b> → <code>{data['target']}</code>\n\n{m.html_text}", reply_markup=b.as_markup())


async def run_broadcast(admin_bot: Bot, chat_id: int, targets: list[str], text: str) -> None:
    sent = blocked = failed = 0
    for s in targets:
        token = token_for(s)
        if not token:
            continue
        bot = Bot(token, default=DefaultBotProperties(parse_mode=ParseMode.HTML))
        try:
            for uid in await store.users(s):
                if await store.is_banned(uid):
                    continue
                for _ in range(2):
                    try:
                        await bot.send_message(uid, text)
                        sent += 1
                        break
                    except TelegramRetryAfter as e:
                        await asyncio.sleep(e.retry_after + 1)
                    except TelegramForbiddenError:
                        blocked += 1
                        await store.remove_user(s, uid)
                        break
                    except Exception:
                        failed += 1
                        break
                else:
                    failed += 1
                await asyncio.sleep(0.05)  # stay under ~20 msg/s
        finally:
            await bot.session.close()
    await admin_bot.send_message(
        chat_id, f"📢 <b>Broadcast done</b>\n✅ sent {sent}\n🚫 blocked/removed {blocked}\n❌ failed {failed}"
    )


@router.callback_query(Broadcast.confirm, F.data == "bcgo")
async def cb_bc_go(cb: CallbackQuery, state: FSMContext) -> None:
    data = await state.get_data()
    await state.clear()
    targets = list(SOURCES) if data["target"] == "all" else [data["target"]]
    task = asyncio.create_task(run_broadcast(cb.bot, cb.message.chat.id, targets, data["text"]))
    _tasks.add(task)
    task.add_done_callback(_tasks.discard)
    await show(cb, "📤 Broadcast started — I'll message you when it's done.", back_kb())


# ---------- errors: delivery + viewing -------------------------------------
def error_kb(rep: dict):
    b = InlineKeyboardBuilder()
    b.button(text="📜 Full log", callback_data=f"er:log:{rep['id']}")
    b.button(text="🧵 Traceback", callback_data=f"er:tb:{rep['id']}")
    b.button(text=f"🔎 {rep['bot']} errors", callback_data=f"er:bot:{rep['bot']}")
    u = rep.get("user")
    if u:
        b.button(text="🚫 Ban user", callback_data=f"er:ban:{u['id']}")
    b.button(text="🗑 Dismiss", callback_data="er:del")
    b.adjust(2)
    return b.as_markup()


def _pre(text: str, limit: int = 3800) -> str:
    """HTML <pre> block that always fits in one Telegram message (keeps the END of the text)."""
    text = text or "(none)"
    esc = _e(text)
    while len(esc) > limit:
        text = text[len(text) // 8 + 1:]
        esc = _e(text)
    return f"<pre>{esc}</pre>"


async def send_report(bot: Bot, rep: dict, chat_ids: list[int] | None = None, count: int = 1) -> dict:
    """Send one report. Returns {chat_id: (message_id, is_document)}."""
    text, as_doc = render(rep, count)
    kb = error_kb(rep)
    sent: dict[int, tuple[int, bool]] = {}
    for cid in chat_ids or ADMIN_IDS:
        for _ in range(2):
            try:
                if as_doc:
                    doc = BufferedInputFile(
                        full_text(rep).encode("utf-8", "replace"),
                        filename=f"error_{rep['bot']}_{rep['id']}.txt",
                    )
                    m = await bot.send_document(cid, doc, caption=text, reply_markup=kb)
                else:
                    m = await bot.send_message(cid, text, reply_markup=kb)
                sent[cid] = (m.message_id, as_doc)
                break
            except TelegramRetryAfter as e:
                await asyncio.sleep(e.retry_after + 1)
            except Exception:
                log_admin.exception("could not deliver error %s to %s", rep["id"], cid)
                break
        await asyncio.sleep(0.3)
    return sent


async def update_repeat(bot: Bot, hit: dict) -> None:
    """Identical error inside 60s: bump the ×N counter on the original message instead of spamming."""
    kb = error_kb(hit["rep"])
    for cid, (mid, is_doc) in hit["msgs"].items():
        text, _ = render(hit["rep"], hit["count"], as_doc=is_doc)
        with contextlib.suppress(Exception):
            if is_doc:
                await bot.edit_message_caption(chat_id=cid, message_id=mid, caption=text, reply_markup=kb)
            else:
                await bot.edit_message_text(text, chat_id=cid, message_id=mid, reply_markup=kb)


_recent: dict[str, dict] = {}  # fingerprint -> {"ts", "count", "msgs", "rep"}


async def error_pump(bot: Bot) -> None:
    """Drains the Redis error queue and pushes every report to the admins."""
    while True:
        try:
            eid = await store.next_queued_error(timeout=5)
            if not eid:
                continue
            rep = await store.get_error(eid)
            if not rep or not await store.alerts_on():
                continue
            now = time.monotonic()
            for k in [k for k, v in _recent.items() if now - v["ts"] > 120]:
                del _recent[k]
            hit = _recent.get(rep.get("fp", ""))
            if hit and now - hit["ts"] < 60:
                hit["count"] += 1
                await update_repeat(bot, hit)
                continue
            msgs = await send_report(bot, rep)
            _recent[rep.get("fp", eid)] = {"ts": now, "count": 1, "msgs": msgs, "rep": rep}
        except asyncio.CancelledError:
            raise
        except Exception:
            log_admin.exception("error pump failed")
            await asyncio.sleep(2)


async def errors_view(bot_filter: str | None = None):
    reps = await store.recent_errors(10, bot_filter)
    title = "🚨 <b>Recent errors</b>" + (f" · <code>{_e(bot_filter)}</code>" if bot_filter else "")
    b = InlineKeyboardBuilder()
    if not reps:
        text = f"{title}\n\nNone 🎉"
    else:
        lines = [title, ""]
        for r in reps:
            when = r["ts"][5:16].replace("T", " ")
            lines.append(f"<code>{r['id']}</code> · {_e(r['bot'])} · {_e(r['category'])} · {when}")
            b.button(text=f"{r['id']} · {r['bot']} · {r['category']}", callback_data=f"er:view:{r['id']}")
        text = "\n".join(lines)
    for s, meta in SOURCES.items():
        b.button(text=meta["emoji"], callback_data=f"er:bot:{s}")
    b.button(text="⬅️ Menu", callback_data="a:menu")
    b.adjust(*([1] * len(reps)), 4, 4, 1)
    return text, b.as_markup()


@router.message(Command("errors"))
async def on_errors(m: Message, command: CommandObject) -> None:
    arg = (command.args or "").strip().lower() or None
    if arg and arg not in SOURCES and arg != "admin":
        await m.answer("Usage: /errors [" + "|".join(SOURCES) + "]")
        return
    text, kb = await errors_view(arg)
    await m.answer(text, reply_markup=kb)


@router.message(Command("err"))
async def on_err(m: Message, command: CommandObject) -> None:
    eid = (command.args or "").strip()
    rep = await store.get_error(eid) if eid else None
    if not rep:
        await m.answer("Usage: /err <id>  (reports are kept for 14 days)")
        return
    await send_report(m.bot, rep, chat_ids=[m.chat.id])


@router.message(Command("alerts"))
async def on_alerts(m: Message, command: CommandObject) -> None:
    arg = (command.args or "").strip().lower()
    if arg in ("on", "off"):
        await store.set_alerts(arg == "on")
    on = await store.alerts_on()
    await m.answer(f"🔔 Error alerts are <b>{'ON' if on else 'OFF'}</b> (reports are always stored).")


@router.callback_query(F.data == "a:errs")
async def cb_errs(cb: CallbackQuery) -> None:
    text, kb = await errors_view()
    await show(cb, text, kb)


@router.callback_query(F.data == "a:alerts")
async def cb_alerts(cb: CallbackQuery) -> None:
    await store.set_alerts(not await store.alerts_on())
    await show(cb, "🛠 <b>Admin panel</b>", await menu_kb())


@router.callback_query(F.data.startswith("er:"))
async def cb_error(cb: CallbackQuery) -> None:
    _, act, *rest = cb.data.split(":", 2)
    arg = rest[0] if rest else ""
    chat_id = cb.message.chat.id
    if act == "del":
        with contextlib.suppress(Exception):
            await cb.message.delete()
        await cb.answer()
    elif act == "ban":
        await store.ban(int(arg))
        await cb.answer(f"Banned {arg} on all bots", show_alert=True)
    elif act == "bot":
        text, kb = await errors_view(arg)
        await cb.message.answer(text, reply_markup=kb)
        await cb.answer()
    elif act in ("view", "log", "tb"):
        rep = await store.get_error(arg)
        if not rep:
            await cb.answer("Report expired (kept 14 days).", show_alert=True)
            return
        if act == "view":
            await send_report(cb.bot, rep, chat_ids=[chat_id])
        elif act == "log":
            doc = BufferedInputFile(
                full_text(rep).encode("utf-8", "replace"),
                filename=f"error_{rep['bot']}_{rep['id']}.txt",
            )
            await cb.message.answer_document(doc, caption=f"📜 <code>{rep['id']}</code> · {_e(rep['bot'])}")
        else:
            body = rep.get("traceback") or rep.get("raw") or ""
            await cb.message.answer(f"🧵 <b>{_e(rep['bot'])}</b> · <code>{rep['id']}</code>\n{_pre(body)}")
        await cb.answer()
    else:
        await cb.answer()


# ---------- entry -----------------------------------------------------------
async def run_admin() -> None:
    if not ADMIN_BOT_TOKEN:
        raise SystemExit("ADMIN_BOT_TOKEN is not set")
    if not ADMIN_IDS:
        raise SystemExit("ADMIN_IDS is empty")
    bot = Bot(ADMIN_BOT_TOKEN, default=DefaultBotProperties(parse_mode=ParseMode.HTML))
    dp = Dispatcher(storage=MemoryStorage())
    dp.include_router(router)
    dp.errors.register(make_error_handler(store, "admin"))

    me = await bot.get_me()
    await store.set_username("admin", me.username)
    await register_commands(bot, ADMIN_COMMANDS, ADMIN_IDS)
    pump = asyncio.create_task(error_pump(bot))
    log_admin.info("admin bot @%s started", me.username)
    try:
        await dp.start_polling(bot, allowed_updates=["message", "callback_query"])
    finally:
        pump.cancel()
        with contextlib.suppress(asyncio.CancelledError, Exception):
            await pump
        await store.close()


# ======================================================================
# ENTRY
# ======================================================================
async def _report_crash(name: str, exc: BaseException) -> None:
    """Best effort: a crashing process files its own report before systemd restarts it."""
    try:
        st = Store()
        await report_error(
            st, source=name, kind="crash", category="crash", exc=exc,
            user_msg="process crashed; systemd restarts it automatically",
        )
        await st.close()
    except Exception:
        pass


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    choices = ", ".join([*SOURCES, "admin"])
    name = sys.argv[1].lower() if len(sys.argv) == 2 else ""
    if name != "admin" and name not in SOURCES:
        raise SystemExit(f"usage: python main.py <{choices}>")
    try:
        asyncio.run(run_admin() if name == "admin" else run_bot(name))
    except (KeyboardInterrupt, SystemExit):
        raise
    except Exception as e:
        asyncio.run(_report_crash(name, e))
        raise


if __name__ == "__main__":
    main()
