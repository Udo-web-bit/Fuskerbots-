"""Downloader bots — ONE file runs every bot.

    python main.py youtube | instagram | tiktok | facebook | twitter | pinterest | vk | redgifs | admin

Each bot is its own process / token (systemd instance dlbot@<name>). Config via env (.env).
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlparse
import asyncio
import contextlib
import html
import logging
import os
import re
import sys
import secrets
import shutil
import tempfile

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
from aiogram.types import CallbackQuery, FSInputFile, Message
from aiogram.utils.keyboard import InlineKeyboardBuilder
from aiogram.utils.media_group import MediaGroupBuilder
from redis.asyncio import Redis
import yt_dlp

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
        "ask_format": True,  # shows Video / Audio buttons
    },
    "instagram": {
        "title": "Instagram",
        "emoji": "📸",
        "domains": ("instagram.com", "instagr.am"),
        "playlist": True,  # carousels
        "ask_format": False,
    },
    "tiktok": {
        "title": "TikTok",
        "emoji": "🎵",
        "domains": ("tiktok.com",),
        "playlist": False,
        "ask_format": False,
    },
    "pinterest": {
        "title": "Pinterest",
        "emoji": "📌",
        "domains": ("pinterest.com", "pin.it"),
        "playlist": True,
        "ask_format": False,
    },
    "twitter": {
        "title": "Twitter / X",
        "emoji": "🐦",
        "domains": ("twitter.com", "x.com", "t.co"),
        "playlist": True,  # multi-media tweets
        "ask_format": False,
    },
    "facebook": {
        "title": "Facebook",
        "emoji": "📘",
        "domains": ("facebook.com", "fb.watch", "fb.com", "fb.me"),
        "playlist": False,
        "ask_format": False,
    },
    "vk": {
        "title": "VK / RuTube / OK.ru",
        "emoji": "🟠",
        "domains": ("vk.com", "vk.ru", "vkvideo.ru", "rutube.ru", "ok.ru", "odnoklassniki.ru"),
        "playlist": False,
        "ask_format": False,
    },
    "redgifs": {
        "title": "RedGifs",
        "emoji": "🔥",
        "domains": ("redgifs.com",),
        "playlist": False,
        "ask_format": False,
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

MAX_CONCURRENT = _int("MAX_CONCURRENT", 2)  # parallel downloads per bot process
MAX_FILE_MB = _int("MAX_FILE_MB", 49)  # 49 for cloud Bot API, up to ~1900 with a local Bot API server
MAX_HEIGHT = _int("MAX_HEIGHT", 720)  # video quality cap
DL_TIMEOUT = _int("DL_TIMEOUT", 300)  # seconds per attempt
DEFAULT_RATE = _int("DEFAULT_RATE", 5)  # downloads per user per minute (admin can change live)

# Optional: self-hosted telegram-bot-api server, e.g. http://127.0.0.1:8081 (lifts the 50MB limit)
BOT_API_URL = os.environ.get("BOT_API_URL", "")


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

    # ---- short-lived link store for inline buttons -------------------
    async def put_link(self, url: str) -> str:
        token = secrets.token_hex(4)
        await self.r.setex(f"{P}link:{token}", 600, url)
        return token

    async def get_link(self, token: str) -> str | None:
        return await self.r.get(f"{P}link:{token}")


# ======================================================================
# DOWNLOADER
# ======================================================================
log_dl = logging.getLogger("dl")

VIDEO_EXT = {".mp4", ".mkv", ".webm", ".mov", ".m4v"}
PHOTO_EXT = {".jpg", ".jpeg", ".png", ".webp"}
AUDIO_EXT = {".mp3", ".m4a", ".opus", ".ogg"}
SKIP_EXT = {".part", ".ytdl", ".json", ".vtt", ".srt", ".description", ".temp"}


class DownloadError(Exception):
    """Message is safe to show to the user."""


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


def _friendly(msg: str) -> str:
    low = msg.lower()
    if any(k in low for k in ("sign in", "log_dl in", "login", "cookies", "private", "confirm your age")):
        return "That content is private or needs a login. Try a public link."
    if "unsupported url" in low:
        return "That link isn't supported."
    if any(k in low for k in ("unavailable", "removed", "not available", "does not exist", "404")):
        return "That content is unavailable or was removed."
    if "429" in low or "too many requests" in low or "rate" in low:
        return "The platform is rate-limiting us. Try again in a minute."
    return "Couldn't download that link."


def _format(audio: bool, small: bool) -> str:
    if audio:
        return "ba/b"
    if small:
        return "wv*+wa/w"
    m = MAX_FILE_MB * 1024 * 1024
    h = MAX_HEIGHT
    return f"bv*[height<=?{h}][filesize<?{m}]+ba/b[height<=?{h}][filesize<?{m}]/b"


def _run(url: str, source: str, outdir: Path, audio: bool, small: bool) -> list[Media]:
    meta = SOURCES[source]
    opts: dict = {
        "outtmpl": str(outdir / "%(autonumber)03d_%(id).50s.%(ext)s"),
        "quiet": True,
        "no_warnings": True,
        "noprogress": True,
        "format": _format(audio, small),
        "format_sort": ["res", "ext:mp4:m4a"],
        "merge_output_format": "mp4",
        "noplaylist": not meta["playlist"],
        "playlistend": 10,
        "socket_timeout": 30,
        "retries": 3,
        "fragment_retries": 3,
        "concurrent_fragment_downloads": 4,
        "restrictfilenames": True,
        "max_filesize": MAX_FILE_MB * 1024 * 1024,
    }
    cookies = COOKIES_DIR / f"{source}.txt"
    if cookies.exists():
        opts["cookiefile"] = str(cookies)
    if audio:
        opts["postprocessors"] = [
            {"key": "FFmpegExtractAudio", "preferredcodec": "mp3", "preferredquality": "192"}
        ]

    try:
        with yt_dlp.YoutubeDL(opts) as ydl:
            info = ydl.extract_info(url, download=True)
    except yt_dlp.utils.DownloadError as e:
        log_dl.warning("yt-dlp failed (%s): %s", source, e)
        raise DownloadError(_friendly(str(e))) from e

    if not info:
        raise DownloadError("Nothing found at that link.")

    entry = info
    if info.get("_type") == "playlist":
        entries = [e for e in (info.get("entries") or []) if e]
        entry = entries[0] if entries else {}

    title = (entry.get("title") or info.get("title") or "").strip()
    files = sorted(
        p for p in outdir.iterdir() if p.is_file() and p.suffix.lower() not in SKIP_EXT
    )
    single = len(files) == 1
    return [
        Media(
            path=p,
            kind=_kind(p),
            title=title,
            duration=int(entry["duration"]) if single and entry.get("duration") else None,
            width=entry.get("width") if single else None,
            height=entry.get("height") if single else None,
        )
        for p in files
    ]


def _wipe(workdir: Path) -> None:
    for p in workdir.iterdir():
        if p.is_file():
            p.unlink(missing_ok=True)


async def download(url: str, source: str, workdir: Path, audio: bool = False) -> list[Media]:
    max_bytes = MAX_FILE_MB * 1024 * 1024
    attempts = (False,) if audio else (False, True)  # second try = smallest quality
    for small in attempts:
        try:
            media = await asyncio.wait_for(
                asyncio.to_thread(_run, url, source, workdir, audio, small),
                timeout=DL_TIMEOUT,
            )
        except asyncio.TimeoutError:
            raise DownloadError("Timed out. Try again later.") from None
        fits = [m for m in media if m.path.stat().st_size <= max_bytes]
        if fits:
            return fits
        _wipe(workdir)
    raise DownloadError(f"Nothing to send — the file is probably over {MAX_FILE_MB}MB.")


# ======================================================================
# BOTCORE
# ======================================================================
log_bot = logging.getLogger("bot")
URL_RE = re.compile(r"https?://[^\s<>\"']+", re.I)


def make_bot(token: str) -> Bot:
    kwargs = {}
    if BOT_API_URL:
        kwargs["api"] = TelegramAPIServer.from_base(BOT_API_URL)
    session = AiohttpSession(timeout=900, **kwargs)  # big uploads need a long timeout
    return Bot(token, session=session, default=DefaultBotProperties(parse_mode=ParseMode.HTML))


async def send_one(msg: Message, x: Media, caption: str | None) -> None:
    f = FSInputFile(x.path)
    try:
        if x.kind == "video":
            await msg.answer_video(
                f, caption=caption, duration=x.duration, width=x.width,
                height=x.height, supports_streaming=True,
            )
        elif x.kind == "photo":
            await msg.answer_photo(f, caption=caption)
        elif x.kind == "audio":
            await msg.answer_audio(f, caption=caption, duration=x.duration, title=x.title[:64] or None)
        else:
            await msg.answer_document(f, caption=caption)
    except TelegramBadRequest as e:
        log_bot.warning("send as %s failed (%s), falling back to document", x.kind, e)
        await msg.answer_document(FSInputFile(x.path), caption=caption)


async def send_media(msg: Message, media: list[Media]) -> None:
    title = html.escape(media[0].title)[:200] or None
    if 1 < len(media) <= 10 and all(x.kind in ("photo", "video") for x in media):
        try:
            b = MediaGroupBuilder()
            for i, x in enumerate(media):
                cap = title if i == 0 else None
                if x.kind == "photo":
                    b.add_photo(media=FSInputFile(x.path), caption=cap)
                else:
                    b.add_video(
                        media=FSInputFile(x.path), caption=cap, width=x.width,
                        height=x.height, duration=x.duration, supports_streaming=True,
                    )
            await msg.answer_media_group(b.build())
            return
        except TelegramBadRequest as e:
            log_bot.warning("media group failed (%s), sending one by one", e)
    for i, x in enumerate(media):
        await send_one(msg, x, title if i == 0 else None)


def build_router(source: str, store: Store, sem: asyncio.Semaphore) -> Router:
    meta = SOURCES[source]
    r = Router()
    r.message.filter(F.chat.type == "private")

    async def gate(uid: int) -> str | None:
        if await store.is_banned(uid):
            return "🚫 You're banned from this bot."
        if not await store.is_enabled(source):
            return "🛠 Down for maintenance. Back soon."
        return None

    async def process(msg: Message, uid: int, url: str, audio: bool) -> None:
        if not await store.hit(uid):
            await msg.answer("⏳ Slow down a bit — too many requests.")
            return
        status = await msg.answer("⏳ Downloading…")
        DOWNLOAD_DIR.mkdir(parents=True, exist_ok=True)
        workdir = Path(tempfile.mkdtemp(prefix=f"{source}_", dir=DOWNLOAD_DIR))
        try:
            async with sem:
                media = await download(url, source, workdir, audio)
            with contextlib.suppress(Exception):
                await status.edit_text("📤 Uploading…")
            await send_media(msg, media)
            await store.record(source, True)
            with contextlib.suppress(Exception):
                await status.delete()
        except DownloadError as e:
            await store.record(source, False)
            with contextlib.suppress(Exception):
                await status.edit_text(f"❌ {html.escape(str(e))}")
        except Exception:
            log_bot.exception("unexpected failure for %s", url)
            await store.record(source, False)
            with contextlib.suppress(Exception):
                await status.edit_text("❌ Something went wrong. Try again later.")
        finally:
            shutil.rmtree(workdir, ignore_errors=True)

    @r.message(CommandStart())
    async def on_start(m: Message) -> None:
        await store.add_user(source, m.from_user.id)
        await m.answer(
            f"{meta['emoji']} <b>{meta['title']} Downloader</b>\n\n"
            f"Send me a {meta['title']} link and I'll download it for you."
        )

    @r.message(F.text)
    async def on_text(m: Message) -> None:
        uid = m.from_user.id
        await store.add_user(source, uid)
        urls = [u.rstrip(").,;!") for u in URL_RE.findall(m.text)]
        if not urls:
            await m.answer(f"Send me a {meta['title']} link.")
            return

        mine = next((u for u in urls if url_source(u) == source), None)
        if not mine:
            other = next((url_source(u) for u in urls if url_source(u)), None)
            names = await store.usernames()
            if other and names.get(other):
                await m.answer(
                    f"That's a {SOURCES[other]['title']} link — use @{names[other]} for it."
                )
            else:
                await m.answer(f"I only handle {meta['title']} links.")
            return

        blocked = await gate(uid)
        if blocked:
            await m.answer(blocked)
            return

        if meta["ask_format"]:
            token = await store.put_link(mine)
            kb = InlineKeyboardBuilder()
            kb.button(text="🎬 Video", callback_data=f"dl:v:{token}")
            kb.button(text="🎵 Audio (MP3)", callback_data=f"dl:a:{token}")
            await m.answer("What do you want?", reply_markup=kb.as_markup())
            return

        await process(m, uid, mine, audio=False)

    @r.callback_query(F.data.startswith("dl:"))
    async def on_choice(cb: CallbackQuery) -> None:
        _, mode, token = cb.data.split(":", 2)
        uid = cb.from_user.id
        blocked = await gate(uid)
        if blocked:
            await cb.answer(blocked, show_alert=True)
            return
        url = await store.get_link(token)
        if not url:
            await cb.answer("Link expired — send it again.", show_alert=True)
            return
        await cb.answer()
        msg = cb.message
        with contextlib.suppress(Exception):
            await msg.delete()
        await process(msg, uid, url, audio=(mode == "a"))

    return r


async def run_bot(source: str) -> None:
    token = token_for(source)
    if not token:
        raise SystemExit(f"BOT_TOKEN_{source.upper()} is not set")

    store = Store()
    bot = make_bot(token)
    sem = asyncio.Semaphore(MAX_CONCURRENT)
    dp = Dispatcher()
    dp.include_router(build_router(source, store, sem))

    me = await bot.get_me()
    await store.set_username(source, me.username)
    log_bot.info("%s bot @%s started", source, me.username)
    try:
        await dp.start_polling(bot, allowed_updates=["message", "callback_query"])
    finally:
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


class Broadcast(StatesGroup):
    text = State()
    confirm = State()


# ---------- keyboards / text ------------------------------------------------
def menu_kb():
    b = InlineKeyboardBuilder()
    b.button(text="📊 Stats", callback_data="a:stats")
    b.button(text="🔌 Bots on/off", callback_data="a:bots")
    b.button(text="📢 Broadcast", callback_data="a:bc")
    b.adjust(2, 1)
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
    lines = [f"<b>📊 Stats</b>  ·  👥 {await store.unique_users()} unique users", ""]
    for s, meta in SOURCES.items():
        st = await store.stats(s)
        off = "" if await store.is_enabled(s) else " ⛔"
        tag = f" @{names[s]}" if names.get(s) else ""
        lines.append(
            f"{meta['emoji']} <b>{meta['title']}</b>{tag}{off}\n"
            f"   👥 {st['users']} · today ✅{st['today_ok']} ❌{st['today_fail']}"
            f" · all ✅{st['ok']} ❌{st['fail']}"
        )
    lines += ["", f"🚫 banned: {await store.banned_count()}  ·  ⏱ limit: {await store.get_rate()}/min"]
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
    await m.answer("🛠 <b>Admin panel</b>", reply_markup=menu_kb())


@router.message(Command("cancel"))
async def on_cancel(m: Message, state: FSMContext) -> None:
    await state.clear()
    await m.answer("Cancelled.", reply_markup=menu_kb())


@router.callback_query(F.data == "a:menu")
async def cb_menu(cb: CallbackQuery, state: FSMContext) -> None:
    await state.clear()
    await show(cb, "🛠 <b>Admin panel</b>", menu_kb())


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


# ---------- entry -----------------------------------------------------------
async def run_admin() -> None:
    if not ADMIN_BOT_TOKEN:
        raise SystemExit("ADMIN_BOT_TOKEN is not set")
    if not ADMIN_IDS:
        raise SystemExit("ADMIN_IDS is empty")
    bot = Bot(ADMIN_BOT_TOKEN, default=DefaultBotProperties(parse_mode=ParseMode.HTML))
    dp = Dispatcher(storage=MemoryStorage())
    dp.include_router(router)
    log_admin.info("admin bot started")
    try:
        await dp.start_polling(bot, allowed_updates=["message", "callback_query"])
    finally:
        await store.close()

# ======================================================================
# ENTRY
# ======================================================================
def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    choices = ", ".join([*SOURCES, "admin"])
    name = sys.argv[1].lower() if len(sys.argv) == 2 else ""
    if name == "admin":
        asyncio.run(run_admin())
    elif name in SOURCES:
        asyncio.run(run_bot(name))
    else:
        raise SystemExit(f"usage: python main.py <{choices}>")


if __name__ == "__main__":
    main()
