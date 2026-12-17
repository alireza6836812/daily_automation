#!/usr/bin/env python3
"""Telegram music scheduler and daily channel maintenance for GitHub Actions.
Daily tasks (once per Tehran calendar day, including the first execution):
  1. Publish a full-day Tehran weather report to @souvenirs_daily.
  2. Backfill the source channel's history on the first scan, then scan only
     messages posted since the previous successful scan; append a clickable
     𓆩 ♬ 𓆪 link where the caption has no link.
  3. Discover every artist name posted in the source channel, resolve each
     one on Spotify, and post a two-part release report to @souvenirs_daily:
     the latest known album/song for every artist, and whichever of those
     are new since the previous day's check.
Music forwarding:
  quarter_hour -> 15-min destinations only
  hourly       -> all destinations
  all          -> all destinations (manual testing)
GitHub Actions handles scheduling. Persistent state is stored in
recent_sent.json, daily_state.json and artist_release_state.json in the
repository root.

Dependencies: telethon, python-dotenv, and (for the artist release report)
spotapi — install with `pip install spotapi`. If spotapi isn't installed,
the artist release report is skipped automatically and everything else
keeps working.
"""
import asyncio
import json
import os
import random
import re
import unicodedata
from datetime import datetime
from pathlib import Path
from urllib.error import URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen
from zoneinfo import ZoneInfo
from dotenv import load_dotenv
from telethon import TelegramClient, functions, types
from telethon.errors import (
    AuthKeyUnregisteredError,
    ChatForbiddenError,
    ChatSendMediaForbiddenError,
    ChatSendVideosForbiddenError,
    ChatWriteForbiddenError,
    FloodWaitError,
    InviteHashExpiredError,
    InviteHashInvalidError,
    InviteRequestSentError,
    UserAlreadyParticipantError,
    UsernameInvalidError,
    UsernameNotOccupiedError,
)
from telethon.sessions import StringSession
try:
    from spotapi import Catalogue
except ImportError:
    Catalogue = None
# ============================================================================
# CONFIGURATION
# ============================================================================
BASE_DIR = Path(__file__).resolve().parent
load_dotenv(BASE_DIR / ".env")
API_ID_RAW = os.getenv("TELEGRAM_API_ID")
API_HASH = os.getenv("TELEGRAM_API_HASH")
if not API_ID_RAW or not API_HASH:
    raise RuntimeError(
        "TELEGRAM_API_ID and TELEGRAM_API_HASH must be set in .env "
        "or the environment. No API hash is hardcoded in this script."
    )
API_ID = int(API_ID_RAW)
SOURCE_CHANNEL = "@souvenirs_playlist"
SOURCE_CHANNEL_LINK = "https://t.me/souvenirs_playlist"
DAILY_CHANNEL = "@souvenirs_daily"
TEHRAN_TZ = ZoneInfo("Asia/Tehran")
FETCH_LIMIT = 500
# 0 means scan all available history on the initial run. Subsequent runs use
# a persistent message-ID cursor and inspect only newly posted messages.
CAPTION_SCAN_LIMIT = int(os.getenv("CAPTION_SCAN_LIMIT", "0"))
# Parallel Telegram edits speed up large backfills without creating an
# unbounded number of concurrent RPC requests.
CAPTION_EDIT_CONCURRENCY = max(1, min(10, int(os.getenv("CAPTION_EDIT_CONCURRENCY", "5"))))
CAPTION_EDIT_BATCH_SIZE = max(10, int(os.getenv("CAPTION_EDIT_BATCH_SIZE", "50")))
RUN_MODE = os.getenv("RUN_MODE", "all").strip().lower()
RECENT_SENT_PATH = BASE_DIR / "recent_sent.json"
DAILY_STATE_PATH = BASE_DIR / "daily_state.json"
# Tehran coordinates (Open-Meteo does not require an API key for this use).
TEHRAN_LATITUDE = 35.6892
TEHRAN_LONGITUDE = 51.3890
OPEN_METEO_URL = "https://api.open-meteo.com/v1/forecast"
CAPTION_LINK_LABEL = "𓆩 ♬ 𓆪"
DESTINATIONS_CFG = [
    {
        "label": "Orphic Musics",
        "kind": "invite",
        "value": "juC9hZhNIaRlODA1",
        "interval_min": 15,
    },
    {
        "label": "Matin Playlist",
        "kind": "username",
        "value": "@GHplayli3t",
        "interval_min": 15,
        # This destination rejects posts whose caption contains a link, so the
        # source caption's link is stripped before forwarding and restored after.
        "strip_link_before_forward": True,
    },
    {
        "label": "Amis Music",
        "kind": "invite",
        "value": "i2qSKLMDDKYyMjM0",
        "interval_min": 15,
        # Same restriction as Matin Playlist — see note above.
        "strip_link_before_forward": True,
    },
    {
        "label": "ÃAKLAB Music",
        "kind": "invite",
        "value": "QEzlm4vGeCd7UKmm",
        "interval_min": 60,
    },
    {
        "label": "27.Club.Rock",
        "kind": "username",
        "value": "@club27rockforever",
        "interval_min": 60,
    },
]
# ============================================================================
# SPOTIFY ARTIST RELEASE REPORT (daily)
# ============================================================================
ARTIST_STATE_PATH = BASE_DIR / "artist_release_state.json"
ARTIST_REPORT_ENABLED = os.getenv("ARTIST_REPORT_ENABLED", "true").strip().lower() not in (
    "0", "false", "no", "off",
)
# 0 means scan the whole channel's history for artist names on the first run,
# exactly like CAPTION_SCAN_LIMIT. Later runs only look at new messages.
ARTIST_SCAN_LIMIT = int(os.getenv("ARTIST_SCAN_LIMIT", "0"))
# How many not-yet-resolved artist names to look up on Spotify in one run.
# 0 means unlimited; set this if a very large first-run backlog risks timing
# out a single GitHub Actions job — the backlog shrinks over following runs.
ARTIST_RESOLVE_PER_RUN = int(os.getenv("ARTIST_RESOLVE_PER_RUN", "0"))
ARTIST_SEARCH_CONCURRENCY = max(1, min(10, int(os.getenv("ARTIST_SEARCH_CONCURRENCY", "5"))))
ARTIST_RELEASE_FETCH_CONCURRENCY = max(1, min(10, int(os.getenv("ARTIST_RELEASE_FETCH_CONCURRENCY", "5"))))
# How many pages of get_artist_releases() to read per artist before picking
# the newest item. Spotify returns releases newest-first, so 1 page is
# normally enough and keeps hundreds of artists fast to process.
ARTIST_RELEASES_PAGE_LIMIT = max(1, int(os.getenv("ARTIST_RELEASES_PAGE_LIMIT", "1")))
SPOTIFY_API_TIMEOUT = int(os.getenv("SPOTIFY_API_TIMEOUT", "120"))
TELEGRAM_MESSAGE_LIMIT = 4096
TELEGRAM_CHUNK_SOFT_LIMIT = 3800  # headroom under Telegram's hard 4096 cap
# Splits a performer tag like "A feat. B & C" into individual artist names.
_ARTIST_NAME_SPLIT_PATTERN = re.compile(
    r"\s*(?:,|/|&|;|\bfeat\.?\b|\bft\.?\b|\bfeaturing\b|\bx\b|\band\b|\bvs\.?\b)\s*",
    re.IGNORECASE,
)
# ============================================================================
# PERSIAN ARTIST FILTER (preserved from the original script)
# ============================================================================
PERSIAN_ARTISTS = [
    "Afsoos", "Ahood", "Alireza AG", "Ali Azimi", "Amir Khalvat",
    "Amir Ribar", "Amirreza Kheiri", "Arshia GRM", "Arta", "Atour",
    "Beraar", "Bomrani", "Bozorg", "Canis", "Chvrsi", "Dara B",
    "Dariush", "Dash Amir", "Dayan", "Eshghe Khis", "Farhad Mehrad",
    "Farshad", "Farzad Ghadimi", "Gdaal", "Hadi Hadadi", "Hadi Pakzad",
    "Hazion", "Heliyom", "HeroSina", "Hiphopologist", "Homayoun Shajarian",
    "Hooda", "Hoomaan", "Isam", "Kaboos", "Kasi Nemifahmeh", "Kaveh Afagh",
    "Kaviano", "Kourosh Yaghmaei", "Maslak", "Masoud Fayyazi",
    "Mehrad Hidden", "Mehyad", "Mersad", "Milad Derakhshani",
    "Mojtaba Soltani", "Navid", "O-Hum", "Parsa Salimi", "Poobon", "REZ",
    "Rokh", "Saaren", "Sadegh", "Saeed Dehghan", "Saman Wils",
    "Sepehr Khalse", "Shahin Najafi", "Sharv", "Shervin Hajipour",
    "Sijal", "Sina Mafee", "Sogand", "Sohrab Pournazeri", "Taham",
    "The Don", "TheShia", "To Mitooni", "XwhiskY",
]
_PERSIAN_PATTERN = re.compile(
    r"(?<![A-Za-z])(" + "|".join(re.escape(n) for n in PERSIAN_ARTISTS)
    + r")(?![A-Za-z])",
    re.IGNORECASE,
)
_URL_PATTERN = re.compile(
    r"(?:https?://|www\.|t\.me/|telegram\.me/|tg://)", re.IGNORECASE
)
# ============================================================================
# SESSION AND PERSISTENT STATE
# ============================================================================
def load_session_string() -> str:
    env_session = os.getenv("TELEGRAM_SESSION")
    if env_session and env_session.strip():
        return env_session.strip()
    session_file = BASE_DIR / "tg_session.txt"
    if not session_file.exists():
        raise FileNotFoundError(
            "No Telegram session found. Set TELEGRAM_SESSION or create "
            "tg_session.txt next to scheduler.py."
        )
    session = session_file.read_text(encoding="utf-8").strip()
    if not session:
        raise ValueError("Telegram session is empty.")
    return session
def load_json(path: Path, default):
    if not path.exists():
        return default
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, OSError) as exc:
        raise RuntimeError(f"Could not read valid JSON from {path.name}: {exc}")
def save_json(path: Path, value) -> None:
    temp_path = path.with_suffix(path.suffix + ".tmp")
    temp_path.write_text(
        json.dumps(value, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )
    temp_path.replace(path)
def load_recent_sent() -> list[int]:
    data = load_json(RECENT_SENT_PATH, [])
    if not isinstance(data, list):
        raise ValueError("recent_sent.json must contain a JSON list.")
    result = []
    for item in data[-100:]:
        try:
            result.append(int(item))
        except (TypeError, ValueError):
            continue
    return result
def load_daily_state() -> dict:
    data = load_json(DAILY_STATE_PATH, {})
    if not isinstance(data, dict):
        raise ValueError("daily_state.json must contain a JSON object.")
    return data
def load_artist_state() -> dict:
    data = load_json(ARTIST_STATE_PATH, {})
    if not isinstance(data, dict):
        raise ValueError("artist_release_state.json must contain a JSON object.")
    data.setdefault("artist_scan_last_id", 0)
    data.setdefault("known_artists", {})   # norm(name) -> display name
    data.setdefault("spotify_uri", {})     # norm(name) -> "spotify:artist:ID" or None
    data.setdefault("last_release", {})    # norm(name) -> {"uri","name","date"}
    return data
def tehran_now() -> datetime:
    return datetime.now(TEHRAN_TZ)
# ============================================================================
# GENERAL HELPERS AND MUSIC FILTER
# ============================================================================
def norm(s: str) -> str:
    s = unicodedata.normalize("NFKD", s)
    s = "".join(c for c in s if not unicodedata.combining(c))
    return re.sub(r"[^a-z0-9]", "", s.lower())
def is_persian_song(msg) -> bool:
    parts = []
    if msg.audio:
        parts.append(getattr(msg.audio, "performer", "") or "")
        parts.append(getattr(msg.audio, "title", "") or "")
    if msg.file and msg.file.name:
        parts.append(msg.file.name)
    return bool(_PERSIAN_PATTERN.search(" ".join(parts)))
def get_due_destinations(destinations):
    if RUN_MODE == "maintenance_only":
        return []
    if RUN_MODE == "quarter_hour":
        return [d for d in destinations if d["interval_min"] <= 15]
    if RUN_MODE in ("hourly", "all"):
        return destinations
    raise ValueError(
        f"Invalid RUN_MODE={RUN_MODE!r}. Expected: maintenance_only, quarter_hour, hourly, or all."
    )
# ============================================================================
# DESTINATION RESOLVERS
# ============================================================================
async def resolve_public_group(client, username: str):
    """Resolve a public group/channel by @username and join it if needed.

    Returns the entity on success, or None if it cannot be reached.
    A broadcast channel (not a group) will usually fail later at forward time
    with ChatWriteForbiddenError unless the account is an admin — that case is
    handled in send_to_destination().
    """
    try:
        entity = await client.get_entity(username)
    except UsernameNotOccupiedError:
        print(f"   ❌ Username does not exist: {username}")
        return None
    except UsernameInvalidError:
        print(f"   ❌ Invalid username format: {username}")
        return None
    except Exception as exc:
        print(f"   ❌ Could not resolve {username}: {type(exc).__name__}: {exc}")
        return None

    title = getattr(entity, "title", username)
    kind = type(entity).__name__
    print(f"   ✓ Resolved {username} → {title!r} ({kind}, id={entity.id})")

    # Try to join if it's a channel/supergroup and the account isn't a member.
    if isinstance(entity, types.Channel):
        try:
            await client(functions.channels.JoinChannelRequest(entity))
            print(f"   ✓ Joined {title!r}")
        except UserAlreadyParticipantError:
            pass  # already a member — normal path
        except Exception as exc:
            # Not fatal: maybe the group allows public posting without joining,
            # or join requires approval. Report and continue — forward attempt
            # will reveal the real error.
            print(
                f"   ⚠️ Could not auto-join {title!r}: "
                f"{type(exc).__name__}: {exc}"
            )
    return entity
async def resolve_private_group(client, invite_hash: str):
    """Resolve a private invite link robustly.

    Handles:
      * already a member
      * auto-join success
      * join requires admin approval (InviteRequestSentError)
      * expired/invalid hash
      * race with UserAlreadyParticipantError
    """
    # Sanity warning — Telegram invite hashes are 22 base64url chars.
    if len(invite_hash) != 22:
        print(
            f"   ⚠️ Invite hash length is {len(invite_hash)} "
            f"(Telegram normally uses 22). It may be truncated."
        )

    try:
        invite = await client(functions.messages.CheckChatInviteRequest(invite_hash))
    except InviteHashExpiredError:
        print("   ❌ Invite link has expired. Create a fresh link.")
        return None
    except InviteHashInvalidError:
        print(
            "   ❌ Invite hash is invalid — the link is probably truncated or "
            "malformed. Re-copy the full link from Group info → Invite Links."
        )
        return None
    except Exception as exc:
        print(
            f"   ❌ CheckChatInvite failed: {type(exc).__name__}: {exc}"
        )
        return None

    if isinstance(invite, types.ChatInviteAlready):
        chat = invite.chat
        print(
            f"   ✓ Already a member of {getattr(chat, 'title', '?')!r} "
            f"(id={chat.id})"
        )
        return chat

    # Not a member yet — attempt to join.
    try:
        result = await client(functions.messages.ImportChatInviteRequest(invite_hash))
    except UserAlreadyParticipantError:
        invite = await client(functions.messages.CheckChatInviteRequest(invite_hash))
        if isinstance(invite, types.ChatInviteAlready):
            print(
                f"   ✓ Already a member of "
                f"{getattr(invite.chat, 'title', '?')!r}"
            )
            return invite.chat
        return None
    except InviteRequestSentError:
        print(
            "   ⏳ Join request sent — an admin must approve it. "
            "Approve it from the Telegram app, then run again."
        )
        return None
    except Exception as exc:
        print(
            f"   ❌ Could not join via invite: {type(exc).__name__}: {exc}"
        )
        return None

    if not result.chats:
        print("   ❌ Joined but Telegram returned no chat entity.")
        return None

    chat = result.chats[0]
    print(
        f"   ✓ Joined new group: {getattr(chat, 'title', '?')!r} "
        f"(id={chat.id})"
    )
    return chat
# ============================================================================
# WEATHER REPORT (compact, clean)
# ============================================================================
WEATHER_CODES = {
    0: "Clear sky ☀️",
    1: "Mainly clear 🌤️",
    2: "Partly cloudy ⛅",
    3: "Overcast ☁️",
    45: "Fog 🌫️",
    48: "Depositing rime fog 🌫️",
    51: "Light drizzle 🌦️",
    53: "Moderate drizzle 🌦️",
    55: "Dense drizzle 🌧️",
    56: "Light freezing drizzle 🌧️",
    57: "Dense freezing drizzle 🌧️",
    61: "Slight rain 🌧️",
    63: "Moderate rain 🌧️",
    65: "Heavy rain 🌧️",
    66: "Light freezing rain 🌧️",
    67: "Heavy freezing rain 🌧️",
    71: "Slight snow 🌨️",
    73: "Moderate snow 🌨️",
    75: "Heavy snow ❄️",
    77: "Snow grains 🌨️",
    80: "Slight rain showers 🌦️",
    81: "Moderate rain showers 🌧️",
    82: "Violent rain showers ⛈️",
    85: "Slight snow showers 🌨️",
    86: "Heavy snow showers ❄️",
    95: "Thunderstorm ⛈️",
    96: "Thunderstorm with slight hail ⛈️",
    99: "Thunderstorm with heavy hail ⛈️",
}
def _weather_emoji(code):
    """Compact weather icon for the hourly table."""
    if code in (0, 1):
        return "☀️"
    if code == 2:
        return "⛅"
    if code == 3:
        return "☁️"
    if code in (45, 48):
        return "🌫️"
    if code in (51, 53, 55, 56, 57):
        return "🌦️"
    if code in (61, 63, 65, 66, 67):
        return "🌧️"
    if code in (71, 73, 75, 77):
        return "🌨️"
    if code in (80, 81, 82):
        return "🌧️"
    if code in (85, 86):
        return "🌨️"
    if code in (95, 96, 99):
        return "⛈️"
    return "❓"
def _weather_api_request() -> dict:
    params = {
        "latitude": TEHRAN_LATITUDE,
        "longitude": TEHRAN_LONGITUDE,
        "timezone": "Asia/Tehran",
        # Include yesterday so the current Tehran date still has its 00:00–23:00
        # hourly series when this is the first run late in the day.
        "past_days": 1,
        "forecast_days": 2,
        "current": (
            "temperature_2m,relative_humidity_2m,apparent_temperature,"
            "precipitation,weather_code,wind_speed_10m"
        ),
        "hourly": (
            "temperature_2m,relative_humidity_2m,precipitation_probability,"
            "precipitation,weather_code,wind_speed_10m"
        ),
        "daily": (
            "weather_code,temperature_2m_max,temperature_2m_min,"
            "precipitation_probability_max,sunrise,sunset"
        ),
        "temperature_unit": "celsius",
        "wind_speed_unit": "kmh",
    }
    url = OPEN_METEO_URL + "?" + urlencode(params)
    request = Request(url, headers={"User-Agent": "TelegramDailyWeather/1.0"})
    with urlopen(request, timeout=25) as response:
        return json.loads(response.read().decode("utf-8"))
def _fmt(value, suffix="", digits=0):
    if value is None:
        return "—"
    try:
        number = float(value)
        return f"{number:.{digits}f}{suffix}"
    except (TypeError, ValueError):
        return "—"
def build_weather_report(data: dict, now: datetime) -> str:
    """Build a compact, Telegram-friendly daily weather summary.

    Instead of a 24-row hourly table, we show current conditions, today's
    range, and a 3-hour forecast grid.
    """
    current = data.get("current", {})
    hourly = data.get("hourly", {})
    daily = data.get("daily", {})
    today = now.date().isoformat()
    daily_index = next(
        (i for i, day in enumerate(daily.get("time", [])) if day == today),
        0,
    )
    def daily_value(key):
        values = daily.get(key, [])
        return values[daily_index] if daily_index < len(values) else None
    current_code = current.get("weather_code")
    current_desc = WEATHER_CODES.get(current_code, "Unknown conditions")
    lines = [
        "🌤️ TEHRAN WEATHER",
        f"📅 {now.strftime('%A, %d %B %Y')}",
        "",
        f"🌡 Now: {_fmt(current.get('temperature_2m'), '°C')} "
        f"(feels {_fmt(current.get('apparent_temperature'), '°C')})",
        f"☁️ {current_desc}",
        f"💧 {_fmt(current.get('relative_humidity_2m'), '%')} · "
        f"💨 {_fmt(current.get('wind_speed_10m'), ' km/h')}",
        "",
        f"📊 High {_fmt(daily_value('temperature_2m_max'), '°C')} · "
        f"Low {_fmt(daily_value('temperature_2m_min'), '°C')}",
        f"☔ Rain chance {_fmt(daily_value('precipitation_probability_max'), '%')}",
    ]
    sunrise = daily_value("sunrise")
    sunset = daily_value("sunset")
    if sunrise or sunset:
        sr = sunrise.split("T")[-1] if sunrise else "—"
        ss = sunset.split("T")[-1] if sunset else "—"
        lines.append(f"🌅 {sr} · 🌇 {ss}")
    lines.append("")
    lines.append("🕐 Every 3 hours:")
    times = hourly.get("time", [])
    temps = hourly.get("temperature_2m", [])
    codes = hourly.get("weather_code", [])
    rains = hourly.get("precipitation_probability", [])
    for i, timestamp in enumerate(times):
        if not timestamp.startswith(today):
            continue
        try:
            hour = int(timestamp.split("T")[-1][:2])
        except (ValueError, IndexError):
            continue
        if hour % 3 != 0:
            continue
        hh = timestamp.split("T")[-1][:5]
        temp = temps[i] if i < len(temps) else None
        code = codes[i] if i < len(codes) else None
        rain = rains[i] if i < len(rains) else None
        lines.append(
            f"  {hh}  {_fmt(temp, '°C')}  {_weather_emoji(code)}  "
            f"{_fmt(rain, '%')}"
        )
    lines.extend(["", "Source: Open-Meteo"])
    report = "\n".join(lines)
    # Telegram message hard limit is 4096 characters.
    return report[:4000]
async def send_daily_weather(client, daily_entity, now: datetime) -> None:
    print("\n🌦️ Fetching Tehran weather forecast...")
    try:
        data = await asyncio.to_thread(_weather_api_request)
        report = build_weather_report(data, now)
        await client.send_message(daily_entity, report, link_preview=False)
        print("   ✅ Tehran weather report sent to souvenirs_daily.")
    except (URLError, TimeoutError, json.JSONDecodeError, OSError) as exc:
        raise RuntimeError(f"Weather request failed: {type(exc).__name__}: {exc}") from exc
# ============================================================================
# SOURCE-CAPTION LINK MAINTENANCE
# ============================================================================
def caption_contains_link(message) -> bool:
    text = message.message or ""
    if _URL_PATTERN.search(text):
        return True
    for entity in (message.entities or []):
        if isinstance(entity, (types.MessageEntityUrl, types.MessageEntityTextUrl)):
            return True
    return False
def utf16_length(text: str) -> int:
    return len(text.encode("utf-16-le")) // 2
def strip_trailing_link(text: str, entities):
    """Reverse of the link-append done by _edit_one_source_caption().

    If `text` ends with the CAPTION_LINK_LABEL (optionally preceded by a blank
    line), returns (text_without_label, entities_without_its_link_entity, True).
    Otherwise returns (text, entities, False) unchanged.
    """
    if not text.endswith(CAPTION_LINK_LABEL):
        return text, list(entities or []), False
    prefix = text[: -len(CAPTION_LINK_LABEL)].rstrip("\n")
    suffix_start = utf16_length(text[: -len(CAPTION_LINK_LABEL)])
    kept_entities = []
    for entity in (entities or []):
        if (
            isinstance(entity, (types.MessageEntityTextUrl, types.MessageEntityUrl))
            and entity.offset >= suffix_start
        ):
            continue  # this is the appended link entity — drop it
        kept_entities.append(entity)
    return prefix, kept_entities, True
async def _edit_one_source_caption(client, message, semaphore) -> bool:
    """Edit one message if it has no URL or Telegram link entity."""
    original = message.message or ""
    prefix = original.rstrip()
    separator = "\n\n" if prefix else ""
    new_text = f"{prefix}{separator}{CAPTION_LINK_LABEL}"
    offset = utf16_length(f"{prefix}{separator}")
    length = utf16_length(CAPTION_LINK_LABEL)
    entities = list(message.entities or [])
    entities.append(
        types.MessageEntityTextUrl(
            offset=offset,
            length=length,
            url=SOURCE_CHANNEL_LINK,
        )
    )
    # Telegram may return FloodWaitError when many edits are requested. Retry
    # bounded waits; the semaphore limits simultaneous edit RPCs.
    for attempt in range(3):
        try:
            async with semaphore:
                await client.edit_message(
                    SOURCE_CHANNEL,
                    message.id,
                    new_text,
                    parse_mode=None,
                    formatting_entities=entities,
                    link_preview=False,
                )
            return True
        except FloodWaitError as exc:
            wait_seconds = int(getattr(exc, "seconds", 0)) + 1
            if attempt >= 2 or wait_seconds > 300:
                print(
                    f"   ❌ Flood wait prevented editing message {message.id} "
                    f"(wait={wait_seconds}s)."
                )
                return False
            print(
                f"   ⏳ Telegram requested a {wait_seconds}s pause; "
                f"retrying message {message.id}."
            )
            await asyncio.sleep(wait_seconds)
        except Exception as exc:
            print(
                f"   ❌ Could not edit source message {message.id}: "
                f"{type(exc).__name__}: {exc}"
            )
            return False
    return False
async def maintain_source_captions(client, state: dict) -> tuple[int, int, int]:
    """Fast, resumable caption maintenance.

    First run: scan all history by default (CAPTION_SCAN_LIMIT=0).
    Later runs: scan only messages with IDs newer than the last successful
    high-water mark. Edits run in small bounded concurrent batches.
    """
    last_id = int(state.get("caption_scan_last_id", 0) or 0)
    limit = CAPTION_SCAN_LIMIT if CAPTION_SCAN_LIMIT > 0 else None
    scan_description = (
        f"latest {limit} messages" if limit else
        (f"new messages after ID {last_id}" if last_id else "full channel history")
    )
    print(
        f"\n🔎 Scanning {SOURCE_CHANNEL}: {scan_description}; "
        f"edit concurrency={CAPTION_EDIT_CONCURRENCY}."
    )
    checked = edited = failed = 0
    highest_id = None
    semaphore = asyncio.Semaphore(CAPTION_EDIT_CONCURRENCY)
    pending = []
    async def flush_batch():
        nonlocal edited, failed, pending
        if not pending:
            return
        results = await asyncio.gather(
            *(_edit_one_source_caption(client, msg, semaphore) for msg in pending)
        )
        edited += sum(1 for ok in results if ok)
        failed += sum(1 for ok in results if not ok)
        pending = []
        print(
            f"   Progress: checked={checked}, edited={edited}, failed={failed}."
        )
    async for message in client.iter_messages(
        SOURCE_CHANNEL,
        limit=limit,
        min_id=last_id if last_id > 0 else 0,
    ):
        if message is None or message.action:
            continue
        # Track the newest ID observed. Telethon iterates newest-first.
        if highest_id is None or message.id > highest_id:
            highest_id = message.id
        # Only inspect actual text/caption messages, including media with empty captions.
        if not message.message and not message.media:
            continue
        checked += 1
        if caption_contains_link(message):
            continue
        pending.append(message)
        if len(pending) >= CAPTION_EDIT_BATCH_SIZE:
            await flush_batch()
    await flush_batch()
    # Advance the cursor only when every attempted edit succeeded. If any edit
    # fails, the next run retries this range; already edited messages are then
    # skipped by caption_contains_link().
    if failed == 0 and highest_id is not None:
        state["caption_scan_last_id"] = max(last_id, highest_id)
    print(
        f"   Caption scan finished: checked={checked}, "
        f"edited={edited}, failed={failed}, newest_id={highest_id}."
    )
    return checked, edited, failed
# ============================================================================
# ARTIST DISCOVERY (scans the source channel for performer names)
# ============================================================================
def split_artist_names(raw: str) -> list[str]:
    """Split a performer tag like 'A feat. B & C' into individual names."""
    if not raw or not raw.strip():
        return []
    parts = _ARTIST_NAME_SPLIT_PATTERN.split(raw)
    names = []
    for part in parts:
        name = part.strip(" -–—_\t")
        if name:
            names.append(name)
    return names
async def collect_known_artists(client, state: dict) -> int:
    """Scan the source channel for performer names and merge new ones into
    state['known_artists']. Resumable: only scans messages newer than the
    last recorded ID, exactly like maintain_source_captions().

    Returns the number of newly discovered artist names.
    """
    last_id = int(state.get("artist_scan_last_id", 0) or 0)
    limit = ARTIST_SCAN_LIMIT if ARTIST_SCAN_LIMIT > 0 else None
    scan_description = (
        f"latest {limit} messages" if limit else
        (f"new messages after ID {last_id}" if last_id else "full channel history")
    )
    print(f"\n🎤 Scanning {SOURCE_CHANNEL} for artist names: {scan_description}.")
    known = state.setdefault("known_artists", {})
    added = 0
    checked = 0
    highest_id = None
    async for message in client.iter_messages(
        SOURCE_CHANNEL,
        limit=limit,
        min_id=last_id if last_id > 0 else 0,
    ):
        if message is None or message.action:
            continue
        if highest_id is None or message.id > highest_id:
            highest_id = message.id
        if not message.audio:
            continue
        checked += 1
        performer = getattr(message.audio, "performer", "") or ""
        for name in split_artist_names(performer):
            key = norm(name)
            if not key:
                continue
            if key not in known:
                known[key] = name
                added += 1
    if highest_id is not None:
        state["artist_scan_last_id"] = max(last_id, highest_id)
    print(
        f"   Artist scan finished: checked={checked} songs, "
        f"new artists={added}, total known={len(known)}."
    )
    return added
# ============================================================================
# SPOTIFY LOOKUPS (artist resolution + latest releases)
# ============================================================================
def release_date(item) -> str:
    """Return a clean 'YYYY-MM-DD' (or 'YYYY' / 'YYYY-MM') date string."""
    date = getattr(item, "date", None) or getattr(item, "release_date", None)
    if date is None:
        return ""
    year = getattr(date, "year", None)
    if year is not None:
        parts = [f"{int(year):04d}"]
        month = getattr(date, "month", None)
        day = getattr(date, "day", None)
        if month is not None:
            parts.append(f"{int(month):02d}")
            if day is not None:
                parts.append(f"{int(day):02d}")
        return "-".join(parts)
    if hasattr(date, "isoformat"):
        return date.isoformat()
    return str(date)
def web_url(item) -> str:
    """Turn 'spotify:album:ID' into a clickable open.spotify.com URL."""
    uri = getattr(item, "uri", None) or getattr(item, "url", None)
    if not uri:
        return ""
    s = str(uri)
    if s.startswith("spotify:"):
        parts = s.split(":")
        if len(parts) == 3:
            return f"https://open.spotify.com/{parts[1]}/{parts[2]}"
    return s
def item_kind(item) -> str:
    return (getattr(item, "type", None)
            or getattr(item, "album_type", None)
            or getattr(item, "kind", None)
            or "release")
async def resolve_artist_uri(spotify, name: str):
    """Search Spotify for `name`; return (uri, matched_name) or (None, None).

    Prefers an exact (normalized) name match on the first results page;
    otherwise falls back to the top result, since Spotify's own ranking is
    usually the best available signal for a free-text artist name.
    """
    target = norm(name)
    try:
        async for page in spotify.search_artists(name, limit=10):
            if not page:
                return None, None
            for artist in page:
                if norm(getattr(artist, "name", "")) == target:
                    return artist.uri, artist.name
            first = page[0]
            return first.uri, getattr(first, "name", name)
    except Exception as exc:
        print(f"   ❌ Spotify search failed for {name!r}: {type(exc).__name__}: {exc}")
    return None, None
async def resolve_all_artists(spotify, state: dict) -> None:
    """Resolve every not-yet-cached known artist to a Spotify artist URI.

    A failed/not-found lookup is cached as None so it isn't retried every
    single run; delete its entry from artist_release_state.json to force a
    re-check later.
    """
    known = state.get("known_artists", {})
    uri_cache = state.setdefault("spotify_uri", {})
    to_resolve = [key for key in known if key not in uri_cache]
    if ARTIST_RESOLVE_PER_RUN > 0:
        to_resolve = to_resolve[:ARTIST_RESOLVE_PER_RUN]
    if not to_resolve:
        print("\n🔍 No new artists to resolve on Spotify.")
        return
    print(f"\n🔍 Resolving {len(to_resolve)} artist(s) on Spotify...")
    semaphore = asyncio.Semaphore(ARTIST_SEARCH_CONCURRENCY)
    async def resolve_one(key):
        async with semaphore:
            uri, matched_name = await resolve_artist_uri(spotify, known[key])
            return key, uri, matched_name
    results = await asyncio.gather(*(resolve_one(key) for key in to_resolve))
    found = 0
    for key, uri, matched_name in results:
        uri_cache[key] = uri  # None is a valid "not found" cache entry
        if uri:
            found += 1
    print(f"   Resolved {found}/{len(to_resolve)} artist(s).")
async def fetch_latest_release(spotify, artist_uri: str):
    """Return the most recent release for an artist, or None."""
    try:
        best = None
        pages_seen = 0
        async for page in spotify.get_artist_releases(artist_uri, kind="all", limit=50):
            for item in page:
                if best is None or release_date(item) > release_date(best):
                    best = item
            pages_seen += 1
            if pages_seen >= ARTIST_RELEASES_PAGE_LIMIT:
                break
        return best
    except Exception as exc:
        print(f"   ❌ Could not fetch releases for {artist_uri}: {type(exc).__name__}: {exc}")
        return None
async def build_artist_release_report(spotify, state: dict) -> tuple[list[str], list[str]]:
    """Fetch the latest release for every resolved artist.

    Returns (last_lines, new_lines):
      - last_lines: one line per artist with its current latest release —
        the full "last albums/songs" directory.
      - new_lines: the subset of those that differ from the cached release
        recorded on a previous run — the "new albums/songs" highlights.
        On an artist's very first check there's nothing to compare against,
        so it only seeds the baseline and isn't reported as "new".
    """
    known = state.get("known_artists", {})
    uri_cache = state.get("spotify_uri", {})
    last_release_cache = state.setdefault("last_release", {})
    resolvable = [(key, uri_cache[key]) for key in known if uri_cache.get(key)]
    print(f"\n🎧 Fetching latest releases for {len(resolvable)} resolved artist(s)...")
    semaphore = asyncio.Semaphore(ARTIST_RELEASE_FETCH_CONCURRENCY)
    async def fetch_one(key, uri):
        async with semaphore:
            release = await fetch_latest_release(spotify, uri)
            return key, release
    results = await asyncio.gather(*(fetch_one(key, uri) for key, uri in resolvable))
    last_lines = []
    new_lines = []
    for key, release in sorted(results, key=lambda r: known.get(r[0], r[0]).lower()):
        display_name = known.get(key, key)
        if release is None:
            continue
        name = getattr(release, "name", "Unknown")
        date = release_date(release) or "Unknown date"
        kind = item_kind(release)
        url = web_url(release)
        uri = getattr(release, "uri", None) or getattr(release, "url", None)
        line = f"• {display_name} — {name} [{kind}] ({date})"
        if url:
            line += f"\n  {url}"
        last_lines.append(line)
        previous = last_release_cache.get(key)
        if previous is not None and (
            previous.get("uri") != uri or previous.get("name") != name
        ):
            new_lines.append(line)
        last_release_cache[key] = {"uri": uri, "name": name, "date": date}
    print(
        f"   Release fetch finished: {len(last_lines)} artist(s) with releases, "
        f"{len(new_lines)} new since last check."
    )
    return last_lines, new_lines
# ============================================================================
# ARTIST RELEASE REPORT DELIVERY (chunked Telegram messages)
# ============================================================================
def chunk_report_lines(lines: list[str], header: str, soft_limit: int = TELEGRAM_CHUNK_SOFT_LIMIT):
    """Group lines into Telegram-sized chunks, leaving room for `header`."""
    chunks = []
    current = []
    current_len = len(header) + 2
    for line in lines:
        extra = len(line) + 1
        if current and current_len + extra > soft_limit:
            chunks.append(current)
            current = []
            current_len = len(header) + 2
        current.append(line)
        current_len += extra
    if current:
        chunks.append(current)
    return chunks
async def send_report_section(client, entity, title: str, lines: list[str], empty_text: str) -> None:
    if not lines:
        await client.send_message(entity, f"{title}\n\n{empty_text}", link_preview=False)
        return
    chunks = chunk_report_lines(lines, title)
    total = len(chunks)
    for index, chunk_lines in enumerate(chunks, start=1):
        part_label = f" ({index}/{total})" if total > 1 else ""
        body = f"{title}{part_label}\n\n" + "\n".join(chunk_lines)
        await client.send_message(entity, body[:TELEGRAM_MESSAGE_LIMIT], link_preview=False)
        if index < total:
            await asyncio.sleep(1)  # be gentle with flood limits between parts
async def send_artist_release_report(client, daily_entity, state: dict) -> None:
    await collect_known_artists(client, state)
    save_json(ARTIST_STATE_PATH, state)
    if not state.get("known_artists"):
        print("   ℹ️ No artists discovered yet; skipping Spotify report.")
        return
    async with Catalogue() as spotify:
        await asyncio.wait_for(
            resolve_all_artists(spotify, state), timeout=SPOTIFY_API_TIMEOUT * 5
        )
        save_json(ARTIST_STATE_PATH, state)
        last_lines, new_lines = await asyncio.wait_for(
            build_artist_release_report(spotify, state), timeout=SPOTIFY_API_TIMEOUT * 5
        )
    save_json(ARTIST_STATE_PATH, state)
    print(
        f"\n📨 Sending artist release report: {len(last_lines)} artist(s), "
        f"{len(new_lines)} new release(s)."
    )
    await send_report_section(
        client, daily_entity,
        "🎼 LAST ALBUMS / SONGS",
        last_lines,
        "No resolved artists yet.",
    )
    await send_report_section(
        client, daily_entity,
        "🆕 NEW ALBUMS / SONGS",
        new_lines,
        "No new releases since the last check.",
    )
    print("   ✅ Artist release report sent to souvenirs_daily.")
# ============================================================================
# MUSIC FORWARDING
# ============================================================================
async def forward_with_link_stripped(client, dest_entity, song):
    """Forward `song` to dest_entity, but with the trailing link temporarily
    removed from the source message's caption.

    Some destinations reject posts whose caption contains a link. The source
    message's caption is edited to drop the link, forwarded, then always
    restored to its original (linked) form, even if the forward fails.
    """
    original_text = song.message or ""
    original_entities = list(song.entities or [])
    stripped_text, stripped_entities, had_link = strip_trailing_link(
        original_text, original_entities
    )
    if not had_link:
        # Nothing to strip (caption maintenance hasn't touched this message
        # yet, or it had no caption) — just forward it as-is.
        return await client.forward_messages(dest_entity, song)
    await client.edit_message(
        SOURCE_CHANNEL,
        song.id,
        stripped_text,
        parse_mode=None,
        formatting_entities=stripped_entities,
        link_preview=False,
    )
    try:
        return await client.forward_messages(dest_entity, song.id)
    finally:
        try:
            await client.edit_message(
                SOURCE_CHANNEL,
                song.id,
                original_text,
                parse_mode=None,
                formatting_entities=original_entities,
                link_preview=False,
            )
        except Exception as exc:
            print(
                f"   ⚠️ Could not restore link on source message {song.id} "
                f"after stripped forward: {type(exc).__name__}: {exc}"
            )
async def send_to_destination(client, dest, songs, recent_sent):
    pool = [song for song in songs if song.id not in recent_sent]
    if not pool:
        pool = songs[:]
    random.shuffle(pool)
    strip_link = dest.get("strip_link_before_forward", False)
    for song in pool[:10]:
        try:
            if strip_link:
                await forward_with_link_stripped(client, dest["entity"], song)
            else:
                await client.forward_messages(dest["entity"], song)
            artist = (getattr(song.audio, "performer", "") or "—") if song.audio else "—"
            title = (getattr(song.audio, "title", "") or "—") if song.audio else "—"
            print(
                f"   ✅ {dest['label']} ← source msg {song.id} | "
                f"{artist} — {title}"
            )
            recent_sent.append(song.id)
            del recent_sent[:-100]
            return True
        except (
            ChatSendVideosForbiddenError,
            ChatSendMediaForbiddenError,
            ChatWriteForbiddenError,
            ChatForbiddenError,
        ) as exc:
            print(
                f"   ⏭️ {dest['label']} rejected source msg {song.id}: "
                f"{type(exc).__name__} — the account lacks permission to post "
                f"(needs to be a member with 'Send Media' allowed, or admin "
                f"in a broadcast channel)."
            )
            continue
        except FloodWaitError as exc:
            wait_seconds = int(getattr(exc, "seconds", 0)) + 1
            print(
                f"   ⏳ Flood wait from {dest['label']} "
                f"({wait_seconds}s); skipping this destination for this run."
            )
            return False
        except Exception as exc:
            print(
                f"   ❌ {dest['label']} error: {type(exc).__name__}: {exc}"
            )
            return False
    return False
# ============================================================================
# DAILY TASK COORDINATOR
# ============================================================================
async def run_daily_tasks(client, daily_entity, state: dict, now: datetime) -> None:
    today = now.date().isoformat()
    changed = False
    # Separate date markers prevent a successful weather post from being
    # duplicated just because caption editing later encounters an error.
    if state.get("last_weather_date") != today:
        try:
            await send_daily_weather(client, daily_entity, now)
            state["last_weather_date"] = today
            changed = True
            save_json(DAILY_STATE_PATH, state)
        except Exception as exc:
            print(f"   ❌ Daily weather task failed: {type(exc).__name__}: {exc}")
    # The missing cursor identifies an installation upgraded from the older
    # 500-message scanner. Force its initial full-history backfill even if the
    # previous version already recorded today's date.
    needs_initial_backfill = "caption_scan_last_id" not in state
    if state.get("last_caption_scan_date") != today or needs_initial_backfill:
        try:
            _, _, failed = await maintain_source_captions(client, state)
            if failed == 0:
                state["last_caption_scan_date"] = today
                changed = True
                save_json(DAILY_STATE_PATH, state)
            else:
                print(
                    "   ⚠️ Caption scan had edit failures; it will be retried "
                    "on the next workflow execution."
                )
        except Exception as exc:
            print(f"   ❌ Caption maintenance failed: {type(exc).__name__}: {exc}")
    if not ARTIST_REPORT_ENABLED:
        pass
    elif Catalogue is None:
        print(
            "\n   ⚠️ spotapi is not installed; skipping the artist release "
            "report. Install it with `pip install spotapi`."
        )
    elif state.get("last_artist_report_date") != today:
        try:
            artist_state = load_artist_state()
            await send_artist_release_report(client, daily_entity, artist_state)
            state["last_artist_report_date"] = today
            changed = True
            save_json(DAILY_STATE_PATH, state)
        except Exception as exc:
            print(f"   ❌ Artist release report failed: {type(exc).__name__}: {exc}")
    if not changed:
        print(f"\n📅 Daily tasks already completed for {today} (or are pending retry).")
# ============================================================================
# MAIN
# ============================================================================
async def main():
    now = tehran_now()
    print("=" * 76)
    print("Telegram Music Scheduler + Daily Channel Maintenance")
    print(f"Tehran time: {now.strftime('%Y-%m-%d %H:%M:%S %Z')}")
    print(f"RUN_MODE: {RUN_MODE}")
    print("=" * 76)
    client = TelegramClient(
        StringSession(load_session_string()),
        API_ID,
        API_HASH,
    )
    await client.connect()
    try:
        try:
            me = await client.get_me()
            if me is None:
                raise RuntimeError("Telegram authentication failed: get_me() returned None.")
            account_name = (
                getattr(me, "first_name", None)
                or getattr(me, "username", None)
                or "Unknown"
            )
            print(f"🔐 Telegram authenticated as: {account_name}")
        except AuthKeyUnregisteredError as exc:
            raise RuntimeError(
                "Telegram session revoked. Generate a new StringSession."
            ) from exc
        # Resolve daily channel independently so daily tasks can run even if a
        # music destination is temporarily unavailable.
        print(f"\n🔗 Resolving daily channel {DAILY_CHANNEL}...")
        daily_entity = await client.get_entity(DAILY_CHANNEL)
        print(f"   ✓ Daily channel resolved: {getattr(daily_entity, 'title', DAILY_CHANNEL)}")
        # Daily tasks run before music forwarding and are date-guarded. On the
        # first execution, absent state means they run immediately at any time.
        daily_state = load_daily_state()
        await run_daily_tasks(client, daily_entity, daily_state, now)
        print("\n🔗 Resolving music destinations...")
        destinations = []
        for cfg in DESTINATIONS_CFG:
            try:
                if cfg["kind"] == "invite":
                    entity = await resolve_private_group(client, cfg["value"])
                elif cfg["kind"] == "username":
                    entity = await resolve_public_group(client, cfg["value"])
                else:
                    raise ValueError(f"Unknown destination kind: {cfg['kind']}")
                if entity is None:
                    print(
                        f"   ❌ Skipping {cfg['label']}: "
                        f"could not resolve destination."
                    )
                    continue
                title = getattr(entity, "title", "?")
                match = (
                    norm(cfg["label"]) in norm(title)
                    or norm(title) in norm(cfg["label"])
                )
                status = "✓" if match else "⚠️ label mismatch — check config!"
                print(
                    f"   {cfg['label']:22s} → {title!r} "
                    f"every {cfg['interval_min']}m  {status}"
                )
                destinations.append({
                    "entity": entity,
                    "label": f"{cfg['label']} ({title})",
                    "interval_min": cfg["interval_min"],
                })
            except Exception as exc:
                print(
                    f"   ❌ Could not resolve {cfg['label']}: "
                    f"{type(exc).__name__}: {exc}"
                )
        due = get_due_destinations(destinations)
        print(f"\n📌 Destinations due in this run: {len(due)}")
        for destination in due:
            print(f"   → {destination['label']}")
        if not due:
            print("ℹ️ No music destinations are scheduled for this run.")
            return
        print(
            f"\n📥 Fetching up to {FETCH_LIMIT} messages from {SOURCE_CHANNEL}..."
        )
        messages = await client.get_messages(SOURCE_CHANNEL, limit=FETCH_LIMIT)
        songs = [
            message for message in messages
            if message.audio and not is_persian_song(message)
        ]
        print(f"🎵 Found {len(songs)} eligible non-Persian audio tracks.")
        if not songs:
            print("⚠️ No eligible songs found. Nothing will be forwarded.")
            return
        recent_sent = load_recent_sent()
        successful = failed = 0
        print("\n🚀 Forwarding songs...\n")
        for destination in due:
            ok = await send_to_destination(
                client, destination, songs, recent_sent
            )
            if ok:
                successful += 1
            else:
                failed += 1
            # Persist after each destination so a later failure does not lose
            # IDs from earlier successful forwards.
            save_json(RECENT_SENT_PATH, recent_sent[-100:])
        print("\n" + "=" * 76)
        print(f"Finished — successful forwards: {successful}, failed: {failed}")
        print("=" * 76)
    finally:
        await client.disconnect()
        print("🔌 Telegram disconnected.")
if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n👋 Stopped by user.")
    except Exception as exc:
        print(f"\n💥 Fatal error: {type(exc).__name__}: {exc}")
        raise