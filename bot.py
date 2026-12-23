import asyncio
import hashlib
import json
import logging
import os
import re
import secrets
import sqlite3
import string
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import urlparse

import aiohttp
from aiogram import Bot, Dispatcher, F, Router
from aiogram.exceptions import TelegramBadRequest
from aiogram.filters import Command, CommandStart
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.types import (
    CallbackQuery,
    CopyTextButton,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    Message,
)
from aiogram.utils.keyboard import InlineKeyboardBuilder

# FadeHost ENV: BOT_TOKEN, OWNER_ID. Optional: DATABASE_PATH
TOKEN = os.getenv("BOT_TOKEN", "").strip()
OWNER_RAW = os.getenv("OWNER_ID", "").strip()
DB_PATH = os.getenv("DATABASE_PATH", "data/zindadil_otp.sqlite3")
COMMUNITY = "https://t.me/Zindadilcore"
SMS_GROUP_LINK = "https://t.me/otpzindadil"
SMS_GROUP_ID = -1004401975042

if not TOKEN:
    raise RuntimeError("BOT_TOKEN environment variable is missing.")
if not OWNER_RAW.isdigit():
    raise RuntimeError("OWNER_ID must be your numeric Telegram user ID.")

OWNER = int(OWNER_RAW)
Path(DB_PATH).parent.mkdir(parents=True, exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
log = logging.getLogger("zindadil")

bot = Bot(token=TOKEN)
dp = Dispatcher()
rt = Router()
dp.include_router(rt)


class Redeem(StatesGroup):
    key = State()


class OwnerInput(StatesGroup):
    firebase = State()
    rmfirebase = State()
    checkfirebase = State()
    force = State()
    log = State()
    ref_count = State()
    ref_minutes = State()
    broadcast = State()


async def safe_answer(c: CallbackQuery, text: str | None = None, show_alert: bool = False) -> None:
    try:
        await c.answer(text=text, show_alert=show_alert)
    except TelegramBadRequest:
        pass


async def safe_edit_text(
    msg: Message,
    text: str,
    reply_markup: InlineKeyboardMarkup | None = None,
    parse_mode: str | None = None,
) -> None:
    try:
        await msg.edit_text(text, parse_mode=parse_mode, reply_markup=reply_markup)
    except TelegramBadRequest:
        pass


async def play_animation(msg: Message, frames: list[str], delay: float = 0.45) -> None:
    for frame in frames:
        await safe_edit_text(msg, frame)
        await asyncio.sleep(delay)


def db() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, timeout=30)
    conn.row_factory = sqlite3.Row
    return conn


def now() -> datetime:
    return datetime.now(timezone.utc)


def stamp() -> str:
    return now().isoformat()


def _table_columns(conn: sqlite3.Connection, table: str) -> set[str]:
    rows = conn.execute(f"PRAGMA table_info({table})").fetchall()
    return {row["name"] for row in rows}


def _migrate_users_table(conn: sqlite3.Connection) -> None:
    cols = _table_columns(conn, "users")
    if not cols:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS users (
                uid INTEGER PRIMARY KEY,
                name TEXT DEFAULT '',
                username TEXT DEFAULT '',
                joined TEXT DEFAULT '',
                banned INTEGER DEFAULT 0,
                referred_by INTEGER
            )
            """
        )
        return

    if "uid" not in cols:
        log.warning("Migrating legacy `users` table (columns: %s) to include `uid`.", cols)
        uid_src = (
            "user_id"
            if "user_id" in cols
            else "id"
            if "id" in cols
            else "telegram_id"
            if "telegram_id" in cols
            else "rowid"
        )
        name_src = (
            "name"
            if "name" in cols
            else "full_name"
            if "full_name" in cols
            else "''"
        )
        username_src = "username" if "username" in cols else "''"
        joined_src = (
            "joined"
            if "joined" in cols
            else "joined_at"
            if "joined_at" in cols
            else "created_at"
            if "created_at" in cols
            else f"'{stamp()}'"
        )
        banned_src = (
            "banned"
            if "banned" in cols
            else "is_banned"
            if "is_banned" in cols
            else "0"
        )
        ref_src = (
            "referred_by"
            if "referred_by" in cols
            else "referrer"
            if "referrer" in cols
            else "NULL"
        )

        conn.execute("DROP TABLE IF EXISTS users_new")
        conn.execute(
            """
            CREATE TABLE users_new (
                uid INTEGER PRIMARY KEY,
                name TEXT DEFAULT '',
                username TEXT DEFAULT '',
                joined TEXT DEFAULT '',
                banned INTEGER DEFAULT 0,
                referred_by INTEGER
            )
            """
        )
        conn.execute(
            f"""
            INSERT OR REPLACE INTO users_new (uid, name, username, joined, banned, referred_by)
            SELECT {uid_src}, COALESCE({name_src}, ''), COALESCE({username_src}, ''),
                   COALESCE({joined_src}, ''), COALESCE({banned_src}, 0), {ref_src}
            FROM users
            """
        )
        conn.execute("DROP TABLE users")
        conn.execute("ALTER TABLE users_new RENAME TO users")
        cols = _table_columns(conn, "users")

    expected = {
        "name": "TEXT DEFAULT ''",
        "username": "TEXT DEFAULT ''",
        "joined": "TEXT DEFAULT ''",
        "banned": "INTEGER DEFAULT 0",
        "referred_by": "INTEGER",
    }
    for col, col_def in expected.items():
        if col not in cols:
            conn.execute(f"ALTER TABLE users ADD COLUMN {col} {col_def}")


def _migrate_keys_table(conn: sqlite3.Connection) -> None:
    cols = _table_columns(conn, "keys")
    if not cols:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS keys (
                key TEXT PRIMARY KEY,
                hours INTEGER NOT NULL,
                created TEXT DEFAULT '',
                used_by INTEGER,
                used_at TEXT
            )
            """
        )
        return

    expected = {
        "hours": "INTEGER DEFAULT 1",
        "created": "TEXT DEFAULT ''",
        "used_by": "INTEGER",
        "used_at": "TEXT",
    }
    for col, col_def in expected.items():
        if col not in cols:
            conn.execute(f"ALTER TABLE keys ADD COLUMN {col} {col_def}")


def _migrate_settings_table(conn: sqlite3.Connection) -> None:
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS settings (
            name TEXT PRIMARY KEY,
            value TEXT
        )
        """
    )


def _migrate_referrals_table(conn: sqlite3.Connection) -> None:
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS referrals (
            referrer INTEGER,
            referred INTEGER UNIQUE,
            created TEXT
        )
        """
    )


def _migrate_posted_table(conn: sqlite3.Connection) -> None:
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS posted (
            hash TEXT PRIMARY KEY
        )
        """
    )


def _migrate_firebases_table(conn: sqlite3.Connection) -> None:
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS firebases (
            code TEXT PRIMARY KEY,
            url TEXT NOT NULL,
            added_at TEXT DEFAULT ''
        )
        """
    )


def init_db() -> None:
    with db() as conn:
        _migrate_users_table(conn)
        _migrate_keys_table(conn)
        _migrate_settings_table(conn)
        _migrate_referrals_table(conn)
        _migrate_posted_table(conn)
        _migrate_firebases_table(conn)

        # Migrate legacy single firebase_url setting if present
        legacy = conn.execute(
            "SELECT value FROM settings WHERE name='firebase_url'"
        ).fetchone()
        if legacy and legacy["value"]:
            val = str(legacy["value"]).strip()
            existing = conn.execute(
                "SELECT code FROM firebases WHERE url=?", (val,)
            ).fetchone()
            if not existing:
                code_str = _next_zd_code(conn)
                conn.execute(
                    "INSERT INTO firebases (code, url, added_at) VALUES (?, ?, ?)",
                    (code_str, val, stamp()),
                )
        conn.commit()


def _next_zd_code(conn: sqlite3.Connection) -> str:
    rows = conn.execute("SELECT code FROM firebases").fetchall()
    max_num = 0
    for r in rows:
        m = re.fullmatch(r"#?ZD(\d+)", str(r["code"] or "").strip(), re.IGNORECASE)
        if m:
            max_num = max(max_num, int(m.group(1)))
    return f"#ZD{max_num + 1:02d}"


def getset(k: str, default: str = "") -> str:
    with db() as conn:
        r = conn.execute("SELECT value FROM settings WHERE name=?", (k,)).fetchone()
    return r["value"] if r and r["value"] is not None else default


def setset(k: str, v: object) -> None:
    with db() as conn:
        conn.execute(
            """
            INSERT INTO settings (name, value)
            VALUES (?, ?)
            ON CONFLICT(name) DO UPDATE SET value=excluded.value
            """,
            (k, str(v)),
        )
        conn.commit()


def banned(uid: int) -> bool:
    with db() as conn:
        r = conn.execute("SELECT banned FROM users WHERE uid=?", (uid,)).fetchone()
    return bool(r and r["banned"])


def access(uid: int) -> bool:
    raw = getset(f"access_{uid}")
    if not raw:
        return False
    try:
        return datetime.fromisoformat(raw) > now()
    except Exception:
        return False


def grant(uid: int, minutes: int) -> datetime:
    exp = now() + timedelta(minutes=minutes)
    setset(f"access_{uid}", exp.isoformat())
    return exp


def register(m: Message, ref: int | None = None) -> None:
    u = m.from_user
    if not u:
        return
    reward_ref: int | None = None
    reward_mins = 0
    with db() as conn:
        old = conn.execute("SELECT uid FROM users WHERE uid=?", (u.id,)).fetchone()
        if not old:
            ref = ref if ref and ref != u.id else None
            conn.execute(
                """
                INSERT INTO users (uid, name, username, joined, banned, referred_by)
                VALUES (?, ?, ?, ?, 0, ?)
                """,
                (u.id, u.full_name, u.username or "", stamp(), ref),
            )
            if ref:
                conn.execute(
                    """
                    INSERT OR IGNORE INTO referrals (referrer, referred, created)
                    VALUES (?, ?, ?)
                    """,
                    (ref, u.id, stamp()),
                )
                n = conn.execute(
                    "SELECT COUNT(*) AS n FROM referrals WHERE referrer=?", (ref,)
                ).fetchone()["n"]
                need_row = conn.execute(
                    "SELECT value FROM settings WHERE name='ref_count'"
                ).fetchone()
                mins_row = conn.execute(
                    "SELECT value FROM settings WHERE name='ref_minutes'"
                ).fetchone()
                need = int(need_row["value"] or 0) if need_row else 0
                mins = int(mins_row["value"] or 0) if mins_row else 0
                if need and mins and n % need == 0:
                    reward_ref = ref
                    reward_mins = mins
        else:
            conn.execute(
                "UPDATE users SET name=?, username=? WHERE uid=?",
                (u.full_name, u.username or "", u.id),
            )
        conn.commit()
    if reward_ref is not None and reward_mins > 0:
        grant(reward_ref, reward_mins)


def makekey(hours: int) -> str:
    k = "ZINDADIL-" + "".join(
        secrets.choice(string.ascii_uppercase + string.digits) for _ in range(16)
    )
    with db() as conn:
        conn.execute(
            """
            INSERT INTO keys (key, hours, created, used_by, used_at)
            VALUES (?, ?, ?, NULL, NULL)
            """,
            (k, hours, stamp()),
        )
        conn.commit()
    return k


def redeem(uid: int, k: str) -> tuple[bool, str]:
    clean_key = k.strip()
    with db() as conn:
        r = conn.execute("SELECT * FROM keys WHERE key=?", (clean_key,)).fetchone()
        if not r:
            return False, "Invalid key."
        if r["used_by"] is not None:
            return False, "Key already used."
        hours = int(r["hours"])
        conn.execute(
            "UPDATE keys SET used_by=?, used_at=? WHERE key=?",
            (uid, stamp(), clean_key),
        )
        conn.commit()
    exp = grant(uid, hours * 60)
    return True, "Access active until " + exp.strftime("%d %b %Y %H:%M UTC")


def firebase_url(value: str) -> str:
    value = re.sub(r"\s+", "", value).rstrip("/")
    p = urlparse(value)
    if (
        p.scheme != "https"
        or not p.netloc
        or not ("firebaseio.com" in p.netloc or "firebasedatabase.app" in p.netloc)
    ):
        raise ValueError("Enter a valid HTTPS Firebase Realtime Database URL.")
    if p.path in ("", "/"):
        return f"{p.scheme}://{p.netloc}/.json"
    return value if value.endswith(".json") else value + ".json"


def add_firebases_bulk(raw_text: str) -> list[tuple[str, str]]:
    tokens = [t for t in re.split(r"[\s,]+", raw_text.strip()) if t]
    if not tokens:
        raise ValueError("Enter at least one valid HTTPS Firebase URL.")
    added: list[tuple[str, str]] = []
    with db() as conn:
        for tok in tokens:
            norm = firebase_url(tok)
            row = conn.execute("SELECT code FROM firebases WHERE url=?", (norm,)).fetchone()
            if row:
                added.append((row["code"], norm))
                continue
            code_str = _next_zd_code(conn)
            conn.execute(
                "INSERT INTO firebases (code, url, added_at) VALUES (?, ?, ?)",
                (code_str, norm, stamp()),
            )
            added.append((code_str, norm))
        conn.commit()
    return added


def list_firebases() -> list[dict]:
    with db() as conn:
        rows = conn.execute(
            "SELECT code, url, added_at FROM firebases ORDER BY rowid ASC"
        ).fetchall()
    return [{"code": r["code"], "url": r["url"], "added_at": r["added_at"]} for r in rows]


def remove_firebase_by_code(code_input: str) -> bool:
    cleaned = code_input.strip().upper()
    if not cleaned:
        return False
    if not cleaned.startswith("#"):
        cleaned = "#" + cleaned
    with db() as conn:
        cur = conn.execute(
            "DELETE FROM firebases WHERE UPPER(code)=?", (cleaned,)
        )
        conn.commit()
    return cur.rowcount > 0


async def fetch_url_json(url: str):
    timeout = aiohttp.ClientTimeout(total=15)
    async with aiohttp.ClientSession(timeout=timeout) as session:
        async with session.get(url) as resp:
            if resp.status != 200:
                raise RuntimeError(f"Firebase HTTP {resp.status}; check URL/read rules.")
            return await resp.json(content_type=None)


async def fetch_tree():
    fbs = list_firebases()
    if not fbs:
        raise RuntimeError("Owner has not added Firebase URL.")
    combined: dict[str, object] = {}
    last_err: Exception | None = None
    for idx, fb in enumerate(fbs):
        try:
            combined[f"fb_{idx}"] = await fetch_url_json(fb["url"])
        except Exception as e:
            last_err = e
    if not combined and last_err is not None:
        raise last_err
    return combined


def ts(v: object) -> float:
    try:
        n = float(v or 0)
        return n / 1000 if n > 10_000_000_000 else n
    except Exception:
        try:
            return datetime.fromisoformat(str(v).replace("Z", "+00:00")).timestamp()
        except Exception:
            return 0.0


def _is_valid_phone_number(val: object) -> str | None:
    if not isinstance(val, (str, int)):
        return None
    s = str(val).strip()
    if not s:
        return None
    # Reject handles/tags/placeholder labels like @demo, @ALLOPERAN, demo, fake, etc.
    if s.startswith("@") or re.search(r"[a-zA-Z]", s):
        return None
    # Keep only strings with enough digits to be a real phone/mobile number
    digits = re.sub(r"\D", "", s)
    if len(digits) < 7 or len(digits) > 15:
        return None
    # Ensure it looks like a phone number (digits, +, spaces, dashes, parentheses)
    if not re.fullmatch(r"[+\d\s\-().]{7,25}", s):
        return None
    return s


def extract(tree) -> list[dict]:
    out: list[dict] = []

    def walk(node, path: str = "") -> None:
        if isinstance(node, dict):
            raw_num = node.get("number") or node.get("phone") or node.get("mobile")
            number = _is_valid_phone_number(raw_num)
            if number:
                raw = node.get(
                    "messages",
                    node.get(
                        "sms",
                        node.get("latest_sms", node.get("synthetic_messages", [])),
                    ),
                )
                if isinstance(raw, dict):
                    raw = list(raw.values())
                msgs = []
                if isinstance(raw, list):
                    for x in raw:
                        text = (
                            x
                            if isinstance(x, str)
                            else (
                                x.get("text")
                                or x.get("message")
                                or x.get("body")
                                or ""
                            )
                            if isinstance(x, dict)
                            else ""
                        )
                        if text:
                            t = (
                                x.get("timestamp", x.get("time", x.get("created_at", 0)))
                                if isinstance(x, dict)
                                else 0
                            )
                            otp = x.get("otp", "") if isinstance(x, dict) else ""
                            msgs.append(
                                {"text": str(text), "otp": str(otp or ""), "ts": ts(t)}
                            )
                msgs.sort(key=lambda x: x["ts"], reverse=True)
                out.append({"number": str(number), "messages": msgs[:7], "path": path})
            for k, v in node.items():
                if isinstance(v, (dict, list)):
                    walk(v, f"{path}/{k}")
        elif isinstance(node, list):
            for i, v in enumerate(node):
                walk(v, f"{path}/{i}")

    walk(tree)
    unique: dict[str, dict] = {}
    for r in out:
        unique[r["number"]] = r
    return list(unique.values())


def count_devices(tree) -> tuple[int, int, int]:
    """Return (online_count, offline_count, total_count) from a Firebase JSON tree."""
    online = 0
    offline = 0

    def walk(node) -> None:
        nonlocal online, offline
        if isinstance(node, dict):
            has_device_marker = any(
                k in node
                for k in (
                    "online",
                    "is_online",
                    "status",
                    "state",
                    "number",
                    "phone",
                    "mobile",
                    "device_id",
                    "deviceId",
                    "last_seen",
                    "lastSeen",
                )
            )
            if has_device_marker and (
                "online" in node
                or "is_online" in node
                or "status" in node
                or "state" in node
            ):
                val = node.get("online", node.get("is_online"))
                if isinstance(val, bool):
                    if val:
                        online += 1
                    else:
                        offline += 1
                    return
                status_str = str(
                    val if val is not None else node.get("status") or node.get("state") or ""
                ).strip().lower()
                if status_str in ("1", "true", "online", "active", "connected"):
                    online += 1
                    return
                if status_str in ("0", "false", "offline", "inactive", "disconnected"):
                    offline += 1
                    return

            for v in node.values():
                if isinstance(v, (dict, list)):
                    walk(v)
        elif isinstance(node, list):
            for item in node:
                if isinstance(item, (dict, list)):
                    walk(item)

    walk(tree)
    if online == 0 and offline == 0:
        extracted = extract(tree)
        online = len(extracted)
    total = online + offline
    return online, offline, total


async def check_single_firebase(raw_url: str) -> str:
    norm = firebase_url(raw_url)
    try:
        data = await fetch_url_json(norm)
        online, offline, total = count_devices(data)
        return (
            f"{norm} {online} ONLINE\n\n"
            f"{offline}OFFLINE\n\n"
            f"TOTAL {total}"
        )
    except Exception as e:
        return (
            f"{norm} 0 ONLINE\n\n"
            f"0OFFLINE\n\n"
            f"TOTAL 0 ({e})"
        )


async def records() -> list[dict]:
    return extract(await fetch_tree())


def homekb(uid: int) -> InlineKeyboardMarkup:
    b = InlineKeyboardBuilder()
    b.button(text="🔑 Key Section", callback_data="redeem")
    b.button(text="📱 Numbers", callback_data="numbers")
    b.button(text="👤 My Account", callback_data="account")
    b.button(text="👥 Referral", callback_data="referral")
    b.button(text="🌐 Join Community", url=COMMUNITY)
    b.button(text="📩 SMS Group", url=SMS_GROUP_LINK)
    if uid == OWNER:
        b.button(text="⚙️ Owner Panel", callback_data="admin")
        b.adjust(2, 2, 2, 1)
    else:
        b.adjust(2, 2, 2)
    return b.as_markup()


def adminkb() -> InlineKeyboardMarkup:
    b = InlineKeyboardBuilder()
    for label, data in [
        ("🔥 Firebase URL", "firebase"),
        ("👁 View Firebase", "viewfirebase"),
        ("🔍 Check Firebase", "checkfirebase"),
        ("🗑 Remove Firebase", "rmfirebase"),
        ("📌 Force Join", "force"),
        ("🧾 Log Channel", "log"),
        ("📊 Statistics", "stats"),
        ("👥 View Users", "users"),
        ("🔐 View Keys", "keys"),
        ("📣 Broadcast", "broadcast"),
        ("⬅️ Main Menu", "home"),
    ]:
        b.button(text=label, callback_data=data)
    b.adjust(2, 2, 2, 2, 2, 1)
    return b.as_markup()


def communitykb() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(text="🌐 Join Community", url=COMMUNITY),
                InlineKeyboardButton(text="📩 SMS Group", url=SMS_GROUP_LINK),
            ]
        ]
    )


def numberkb(number: str, idx: int) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="📋 Copy Number",
                    copy_text=CopyTextButton(text=number),
                ),
                InlineKeyboardButton(
                    text="🔄 Change Number",
                    callback_data=f"change:{idx}",
                ),
            ],
            [
                InlineKeyboardButton(
                    text="🔄 Refresh OTP",
                    callback_data=f"refresh:{idx}",
                ),
                InlineKeyboardButton(
                    text="🌐 Join Community",
                    url=COMMUNITY,
                ),
            ],
            [
                InlineKeyboardButton(
                    text="📩 SMS Group",
                    url=SMS_GROUP_LINK,
                )
            ],
        ]
    )


def format_record_text(rec: dict) -> str:
    lines = [f"`{rec['number']}`", "", "📨 *7 Latest OTP / SMS*"]
    latest_7 = (rec.get("messages") or [])[:7]
    if not latest_7:
        lines.append("No SMS / OTP found for this number.")
    for i, m in enumerate(latest_7, start=1):
        quoted_text = "> " + str(m["text"]).replace("\n", "\n> ")
        lines.append(f"{i}. {quoted_text}")
        if m.get("otp"):
            lines.append(f"OTP: `{m['otp']}`")
        lines.append("")
    return "\n".join(lines).strip()


async def owner_only(m: Message) -> bool:
    if not m.from_user or m.from_user.id != OWNER:
        await m.answer("⛔ Owner only.")
        return False
    return True


async def log_event(s: str) -> None:
    ch = getset("log_channel")
    if ch:
        try:
            await bot.send_message(ch, s)
        except Exception:
            log.exception("Log channel error")


async def joined(uid: int) -> bool:
    ch = getset("force_join")
    if not ch:
        return True
    try:
        member = await bot.get_chat_member(ch, uid)
        return member.status not in ("left", "kicked")
    except Exception:
        return False


async def show_single_number(
    target: Message | CallbackQuery,
    idx: int = 0,
    edit_existing: bool = False,
    mode: str = "number",
) -> None:
    status_msg: Message | None = None
    if isinstance(target, CallbackQuery) and target.message:
        if mode == "refresh" and edit_existing:
            status_msg = target.message
            await play_animation(
                status_msg,
                [
                    "🔄 Fetching SMS...",
                    "⏳ Loading...",
                    "🕒 Waiting...",
                    "🔄 Fetching SMS...",
                ],
                delay=0.35,
            )
        else:
            if edit_existing:
                status_msg = target.message
                await play_animation(
                    status_msg,
                    [
                        "⏳ Loading number...",
                        "🔄 Fetching number...",
                        "📱 Loading number...",
                    ],
                    delay=0.3,
                )
            else:
                status_msg = await target.message.answer("⏳ Loading number...")
                await play_animation(
                    status_msg,
                    [
                        "🔄 Fetching number...",
                        "📱 Loading number...",
                    ],
                    delay=0.3,
                )
    elif isinstance(target, Message):
        status_msg = await target.answer("⏳ Loading number...")
        await play_animation(
            status_msg,
            [
                "🔄 Fetching number...",
                "📱 Loading number...",
            ],
            delay=0.3,
        )

    try:
        data = await records()
    except Exception:
        err_text = "Unable to load numbers right now."
        if status_msg:
            await safe_edit_text(status_msg, err_text)
        elif isinstance(target, Message):
            await target.answer(err_text)
        if isinstance(target, CallbackQuery):
            await safe_answer(target, err_text, show_alert=True)
        return

    if not data:
        empty_text = "No numbers available."
        if status_msg:
            await safe_edit_text(status_msg, empty_text)
        elif isinstance(target, Message):
            await target.answer(empty_text)
        if isinstance(target, CallbackQuery):
            await safe_answer(target)
        return

    safe_idx = idx % len(data)
    rec = data[safe_idx]
    if target.from_user:
        setset("snapshot_" + str(target.from_user.id), json.dumps(data))
    text = format_record_text(rec)
    markup = numberkb(rec["number"], safe_idx)

    if status_msg:
        await safe_edit_text(status_msg, text, reply_markup=markup, parse_mode="Markdown")
    elif isinstance(target, Message):
        await target.answer(text, parse_mode="Markdown", reply_markup=markup)

    if isinstance(target, CallbackQuery):
        await safe_answer(target)


async def post_new_sms(data: list[dict]) -> None:
    for rec in data:
        for m in (rec.get("messages") or [])[:7]:
            fp = hashlib.sha256(
                (rec["number"] + m["text"] + str(m["ts"])).encode()
            ).hexdigest()
            with db() as conn:
                if conn.execute(
                    "SELECT 1 FROM posted WHERE hash=?", (fp,)
                ).fetchone():
                    continue
                conn.execute("INSERT INTO posted (hash) VALUES (?)", (fp,))
                conn.commit()
            quoted_sms = "> " + str(m["text"]).replace("\n", "\n> ")
            otp_line = f"\nOTP: `{m['otp']}`" if m.get("otp") else ""

            group_msg = (
                f"📩 *ZINDADIL OTP • NEW SMS*\n"
                f"`{rec['number']}`\n\n"
                f"{quoted_sms}{otp_line}"
            )
            try:
                await bot.send_message(
                    SMS_GROUP_ID,
                    group_msg,
                    parse_mode="Markdown",
                    reply_markup=communitykb(),
                )
            except Exception:
                log.exception("Could not post to SMS group")

            bot_alert_msg = (
                f"🔔 *NEW SMS RECEIVED*\n"
                f"`{rec['number']}`\n"
                f"Group: {SMS_GROUP_LINK}\n\n"
                f"{quoted_sms}{otp_line}"
            )
            try:
                await bot.send_message(
                    OWNER,
                    bot_alert_msg,
                    parse_mode="Markdown",
                    reply_markup=communitykb(),
                )
            except Exception:
                log.exception("Could not send SMS alert to bot owner")

            await asyncio.sleep(0.05)


async def watcher() -> None:
    while True:
        try:
            if list_firebases():
                await post_new_sms(await records())
        except Exception:
            log.exception("Firebase polling failed")
        await asyncio.sleep(20)


@rt.message(CommandStart())
async def start(m: Message, state: FSMContext) -> None:
    await state.clear()
    if not m.from_user:
        return
    p = (m.text or "").split(maxsplit=1)
    ref = (
        int(p[1][4:])
        if len(p) == 2 and p[1].startswith("ref_") and p[1][4:].isdigit()
        else None
    )
    register(m, ref)
    if banned(m.from_user.id):
        await m.answer("Access disabled.")
        return
    if not await joined(m.from_user.id):
        ch = getset("force_join")
        await m.answer(
            "Please join " + ch + " first.",
            reply_markup=InlineKeyboardMarkup(
                inline_keyboard=[
                    [
                        InlineKeyboardButton(
                            text="Join Channel",
                            url="https://t.me/" + ch.lstrip("@"),
                        )
                    ],
                    [InlineKeyboardButton(text="🌐 Join Community", url=COMMUNITY)],
                    [InlineKeyboardButton(text="📩 SMS Group", url=SMS_GROUP_LINK)],
                ]
            ),
        )
        return
    await m.answer(
        "👋 *Welcome to ZINDADIL OTP*",
        parse_mode="Markdown",
        reply_markup=homekb(m.from_user.id),
    )
    await log_event(
        f"New user: {m.from_user.id} | {m.from_user.full_name} | @{m.from_user.username or '-'}"
    )


@rt.message(Command("help"))
async def helpcmd(m: Message) -> None:
    await m.answer(
        "/start /help /admin /07 /setrefer /stats /users /keys /ban ID /unban ID /broadcast"
    )


@rt.callback_query(F.data == "home")
async def home(c: CallbackQuery, state: FSMContext) -> None:
    await state.clear()
    if c.message:
        await c.message.answer("Main menu", reply_markup=homekb(c.from_user.id))
    await safe_answer(c)


@rt.callback_query(F.data == "redeem")
async def redeemstart(c: CallbackQuery, state: FSMContext) -> None:
    await state.set_state(Redeem.key)
    if c.message:
        await c.message.answer("Send your one-use key:")
    await safe_answer(c)


@rt.message(Redeem.key)
async def redeemfinish(m: Message, state: FSMContext) -> None:
    await state.clear()
    if not m.from_user:
        return
    ok, msg = redeem(m.from_user.id, m.text or "")
    await m.answer(("✅ " if ok else "❌ ") + msg)
    if ok:
        await log_event(f"Key redeemed by {m.from_user.id} | {m.from_user.full_name}")


@rt.callback_query(F.data == "numbers")
async def numbers(c: CallbackQuery) -> None:
    if banned(c.from_user.id):
        await safe_answer(c, "Access disabled", show_alert=True)
        return
    if c.from_user.id != OWNER and not access(c.from_user.id):
        await safe_answer(c, "Redeem a key first.", show_alert=True)
        return
    await show_single_number(c, idx=0, edit_existing=False, mode="number")


@rt.callback_query(F.data.startswith("num:"))
async def num(c: CallbackQuery) -> None:
    if c.from_user.id != OWNER and not access(c.from_user.id):
        await safe_answer(c, "Redeem a key first.", show_alert=True)
        return
    try:
        idx = int((c.data or "").split(":")[1])
    except Exception:
        idx = 0
    await show_single_number(c, idx=idx, edit_existing=False, mode="number")


@rt.callback_query(F.data.startswith("change"))
async def change(c: CallbackQuery) -> None:
    if banned(c.from_user.id):
        await safe_answer(c, "Access disabled", show_alert=True)
        return
    if c.from_user.id != OWNER and not access(c.from_user.id):
        await safe_answer(c, "Redeem a key first.", show_alert=True)
        return
    parts = (c.data or "").split(":")
    cur_idx = int(parts[1]) if len(parts) > 1 and parts[1].isdigit() else 0
    await show_single_number(c, idx=cur_idx + 1, edit_existing=True, mode="number")


@rt.callback_query(F.data.startswith("refresh:"))
async def refresh(c: CallbackQuery) -> None:
    if banned(c.from_user.id):
        await safe_answer(c, "Access disabled", show_alert=True)
        return
    if c.from_user.id != OWNER and not access(c.from_user.id):
        await safe_answer(c, "Access expired.", show_alert=True)
        return
    try:
        idx = int((c.data or "").split(":")[1])
    except Exception:
        idx = 0
    await show_single_number(c, idx=idx, edit_existing=True, mode="refresh")


@rt.callback_query(F.data == "account")
async def account(c: CallbackQuery) -> None:
    if c.message:
        await c.message.answer(
            f"ID: {c.from_user.id}\n"
            f"Name: {c.from_user.full_name}\n"
            f"Username: @{c.from_user.username or '-'}\n"
            f"Access active: {access(c.from_user.id)}",
            reply_markup=communitykb(),
        )
    await safe_answer(c)


@rt.callback_query(F.data == "referral")
async def referral(c: CallbackQuery) -> None:
    with db() as conn:
        n = conn.execute(
            "SELECT COUNT(*) AS n FROM referrals WHERE referrer=?", (c.from_user.id,)
        ).fetchone()["n"]
    me = await bot.get_me()
    if c.message:
        await c.message.answer(
            f"Referrals: {n}\nLink: https://t.me/{me.username}?start=ref_{c.from_user.id}",
            reply_markup=communitykb(),
        )
    await safe_answer(c)


@rt.message(Command("admin"))
async def admincmd(m: Message) -> None:
    if await owner_only(m):
        await m.answer("⚙️ Owner Panel", reply_markup=adminkb())


@rt.callback_query(F.data == "admin")
async def admincb(c: CallbackQuery) -> None:
    if c.from_user.id != OWNER:
        await safe_answer(c, "Owner only", show_alert=True)
        return
    if c.message:
        await c.message.answer("⚙️ Owner Panel", reply_markup=adminkb())
    await safe_answer(c)


@rt.callback_query(F.data == "firebase")
async def firebaseask(c: CallbackQuery, state: FSMContext) -> None:
    if c.from_user.id != OWNER:
        await safe_answer(c, "Owner only", show_alert=True)
        return
    await state.set_state(OwnerInput.firebase)
    if c.message:
        await c.message.answer("Send Firebase Realtime Database root URL:")
    await safe_answer(c)


@rt.message(OwnerInput.firebase)
async def firebase_save(m: Message, state: FSMContext) -> None:
    if m.from_user and m.from_user.id == OWNER:
        try:
            added = add_firebases_bulk(m.text or "")
            summary = "\n".join(f"{code} {url}" for code, url in added)
            await m.answer(f"Firebase saved:\n{summary}")
        except ValueError as e:
            await m.answer(str(e))
    await state.clear()


@rt.callback_query(F.data == "viewfirebase")
async def viewfirebase(c: CallbackQuery) -> None:
    if c.from_user.id != OWNER:
        await safe_answer(c, "Owner only", show_alert=True)
        return
    fbs = list_firebases()
    if not fbs:
        msg = "No Firebase URL set."
    else:
        msg = "\n".join(f"{fb['url']} {fb['code']}" for fb in fbs)
    if c.message:
        await c.message.answer(msg)
    await safe_answer(c)


@rt.message(Command("viewfirebase"))
async def viewfirebase_cmd(m: Message) -> None:
    if not await owner_only(m):
        return
    fbs = list_firebases()
    if not fbs:
        await m.answer("No Firebase URL set.")
        return
    await m.answer("\n".join(f"{fb['url']} {fb['code']}" for fb in fbs))


@rt.callback_query(F.data == "checkfirebase")
async def checkfirebase_ask(c: CallbackQuery, state: FSMContext) -> None:
    if c.from_user.id != OWNER:
        await safe_answer(c, "Owner only", show_alert=True)
        return
    await state.set_state(OwnerInput.checkfirebase)
    if c.message:
        await c.message.answer("Send Firebase URL(s) in bulk to check:")
    await safe_answer(c)


@rt.message(OwnerInput.checkfirebase)
async def checkfirebase_run(m: Message, state: FSMContext) -> None:
    if not m.from_user or m.from_user.id != OWNER:
        await state.clear()
        return
    await state.clear()
    tokens = [t for t in re.split(r"[\s,]+", (m.text or "").strip()) if t]
    if not tokens:
        await m.answer("Enter at least one Firebase URL.")
        return
    results: list[str] = []
    for tok in tokens:
        results.append(await check_single_firebase(tok))
    await m.answer("\n\n".join(results))


@rt.callback_query(F.data == "rmfirebase")
async def rmfirebase(c: CallbackQuery, state: FSMContext) -> None:
    if c.from_user.id != OWNER:
        await safe_answer(c, "Owner only", show_alert=True)
        return
    fbs = list_firebases()
    if not fbs:
        await safe_answer(c, "No Firebase URL set.", show_alert=True)
        return
    await state.set_state(OwnerInput.rmfirebase)
    listing = "\n".join(f"{fb['url']} {fb['code']}" for fb in fbs)
    if c.message:
        await c.message.answer(
            f"Send code to remove (example: #ZD01):\n{listing}"
        )
    await safe_answer(c)


@rt.message(OwnerInput.rmfirebase)
async def rmfirebase_confirm(m: Message, state: FSMContext) -> None:
    if not m.from_user or m.from_user.id != OWNER:
        await state.clear()
        return
    await state.clear()
    code_arg = (m.text or "").strip()
    if remove_firebase_by_code(code_arg):
        tag = code_arg if code_arg.startswith("#") else "#" + code_arg
        await m.answer(f"Removed Firebase {tag.upper()}.")
    else:
        await m.answer("Firebase code not found.")


@rt.callback_query(F.data == "force")
async def forceask(c: CallbackQuery, state: FSMContext) -> None:
    if c.from_user.id != OWNER:
        await safe_answer(c, "Owner only", show_alert=True)
        return
    await state.set_state(OwnerInput.force)
    if c.message:
        await c.message.answer("Send required channel @username, or NONE to disable.")
    await safe_answer(c)


@rt.message(OwnerInput.force)
async def forcesave(m: Message, state: FSMContext) -> None:
    if m.from_user and m.from_user.id == OWNER:
        val = (m.text or "").strip()
        setset("force_join", "" if val.upper() == "NONE" else val)
        await m.answer("Force join saved.")
    await state.clear()


@rt.callback_query(F.data == "log")
async def logask(c: CallbackQuery, state: FSMContext) -> None:
    if c.from_user.id != OWNER:
        await safe_answer(c, "Owner only", show_alert=True)
        return
    await state.set_state(OwnerInput.log)
    if c.message:
        await c.message.answer("Send log channel ID or @username:")
    await safe_answer(c)


@rt.message(OwnerInput.log)
async def logsave(m: Message, state: FSMContext) -> None:
    if m.from_user and m.from_user.id == OWNER:
        setset("log_channel", (m.text or "").strip())
        await m.answer("Log channel saved.")
    await state.clear()


@rt.message(Command("07"))
async def keygen(m: Message) -> None:
    if not await owner_only(m):
        return
    p = (m.text or "").split()
    if len(p) == 2 and p[1].isdigit() and 1 <= int(p[1]) <= 8760:
        k = makekey(int(p[1]))
        await m.answer(
            f"One-use key ({p[1]} hours):\n`{k}`",
            parse_mode="Markdown",
        )
    else:
        await m.answer("Usage: /07 HOURS (example: /07 24)")


@rt.message(Command("setrefer"))
async def refstart(m: Message, state: FSMContext) -> None:
    if await owner_only(m):
        await state.set_state(OwnerInput.ref_count)
        await m.answer("How many referrals are required for reward?")


@rt.message(OwnerInput.ref_count)
async def refcount(m: Message, state: FSMContext) -> None:
    if not m.from_user or m.from_user.id != OWNER:
        await state.clear()
        return
    if not (m.text or "").isdigit() or int(m.text or 0) < 1:
        await m.answer("Enter a positive number.")
        return
    await state.update_data(ref_count=int(m.text))
    await state.set_state(OwnerInput.ref_minutes)
    await m.answer("How many access minutes per reward?")


@rt.message(OwnerInput.ref_minutes)
async def refminutes(m: Message, state: FSMContext) -> None:
    if not m.from_user or m.from_user.id != OWNER:
        await state.clear()
        return
    if not (m.text or "").isdigit() or int(m.text or 0) < 1:
        await m.answer("Enter positive minutes.")
        return
    d = await state.get_data()
    setset("ref_count", d["ref_count"])
    setset("ref_minutes", int(m.text))
    await state.clear()
    await m.answer(f"Saved: every {d['ref_count']} referrals = {m.text} minutes.")


@rt.message(Command("stats"))
async def stats(m: Message) -> None:
    if not await owner_only(m):
        return
    with db() as conn:
        u = conn.execute("SELECT COUNT(*) AS n FROM users").fetchone()["n"]
        b = conn.execute("SELECT COUNT(*) AS n FROM users WHERE banned=1").fetchone()["n"]
        k = conn.execute("SELECT COUNT(*) AS n FROM keys").fetchone()["n"]
        used = conn.execute(
            "SELECT COUNT(*) AS n FROM keys WHERE used_by IS NOT NULL"
        ).fetchone()["n"]
    await m.answer(f"Users: {u}\nBanned: {b}\nKeys: {k}\nUsed keys: {used}")


@rt.callback_query(F.data == "stats")
async def statscb(c: CallbackQuery) -> None:
    if c.from_user.id == OWNER and c.message:
        await c.message.answer("Use /stats for statistics.")
    await safe_answer(c)


@rt.message(Command("users"))
async def users(m: Message) -> None:
    if not await owner_only(m):
        return
    with db() as conn:
        rows = conn.execute(
            "SELECT uid, name, username, banned FROM users ORDER BY joined DESC LIMIT 50"
        ).fetchall()
    text = "\n".join(
        f"{r['uid']} | {r['name']} | @{r['username']} | {'BANNED' if r['banned'] else 'active'}"
        for r in rows
    )
    await m.answer(text or "No users.")


@rt.callback_query(F.data == "users")
async def userscb(c: CallbackQuery) -> None:
    if c.from_user.id == OWNER and c.message:
        await c.message.answer("Use /users for user list.")
    await safe_answer(c)


@rt.message(Command("keys"))
async def keys(m: Message) -> None:
    if not await owner_only(m):
        return
    with db() as conn:
        rows = conn.execute(
            "SELECT key, hours, used_by FROM keys ORDER BY created DESC LIMIT 50"
        ).fetchall()
    text = "\n".join(
        f"{r['key']} | {r['hours']}h | {'used by ' + str(r['used_by']) if r['used_by'] else 'unused'}"
        for r in rows
    )
    await m.answer(text or "No keys.")


@rt.callback_query(F.data == "keys")
async def keyscb(c: CallbackQuery) -> None:
    if c.from_user.id == OWNER and c.message:
        await c.message.answer("Use /keys for key list.")
    await safe_answer(c)


@rt.message(Command("ban"))
async def ban_cmd(m: Message) -> None:
    if not await owner_only(m):
        return
    p = (m.text or "").split()
    if len(p) != 2 or not p[1].isdigit():
        await m.answer("Usage: /ban USER_ID")
        return
    with db() as conn:
        cur = conn.execute("UPDATE users SET banned=1 WHERE uid=?", (int(p[1]),))
        conn.commit()
    await m.answer("Banned." if cur.rowcount else "User not found.")


@rt.message(Command("unban"))
async def unban_cmd(m: Message) -> None:
    if not await owner_only(m):
        return
    p = (m.text or "").split()
    if len(p) != 2 or not p[1].isdigit():
        await m.answer("Usage: /unban USER_ID")
        return
    with db() as conn:
        cur = conn.execute("UPDATE users SET banned=0 WHERE uid=?", (int(p[1]),))
        conn.commit()
    await m.answer("Unbanned." if cur.rowcount else "User not found.")


@rt.message(Command("broadcast"))
async def broadstart(m: Message, state: FSMContext) -> None:
    if await owner_only(m):
        await state.set_state(OwnerInput.broadcast)
        await m.answer("Send broadcast text, or /cancel.")


@rt.callback_query(F.data == "broadcast")
async def broadcb(c: CallbackQuery, state: FSMContext) -> None:
    if c.from_user.id != OWNER:
        await safe_answer(c, "Owner only", show_alert=True)
        return
    await state.set_state(OwnerInput.broadcast)
    if c.message:
        await c.message.answer("Send broadcast text, or /cancel.")
    await safe_answer(c)


@rt.message(Command("cancel"))
async def cancel(m: Message, state: FSMContext) -> None:
    await state.clear()
    await m.answer("Cancelled.")


@rt.message(OwnerInput.broadcast)
async def broadcast(m: Message, state: FSMContext) -> None:
    if not m.from_user or m.from_user.id != OWNER:
        await state.clear()
        return
    await state.clear()
    with db() as conn:
        rows = conn.execute("SELECT uid FROM users WHERE banned=0").fetchall()
    sent = failed = 0
    for r in rows:
        try:
            await bot.send_message(r["uid"], m.text or "")
            sent += 1
            await asyncio.sleep(0.04)
        except Exception:
            failed += 1
    await m.answer(f"Broadcast complete. Sent: {sent}, failed: {failed}")


@rt.message()
async def fallback(m: Message) -> None:
    if m.from_user and banned(m.from_user.id):
        await m.answer("Access disabled.")
        return
    await m.answer("Use /start.", reply_markup=homekb(m.from_user.id if m.from_user else 0))


async def main() -> None:
    init_db()
    watcher_task = asyncio.create_task(watcher())
    log.info("ZINDADIL OTP starting")
    try:
        await dp.start_polling(bot)
    finally:
        watcher_task.cancel()
        await bot.session.close()


if __name__ == "__main__":
    asyncio.run(main())
