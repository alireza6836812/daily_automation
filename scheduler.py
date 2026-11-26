#!/usr/bin/env python3
"""Telegram music scheduler and daily channel maintenance for GitHub Actions.
Daily tasks (once per Tehran calendar day, including the first execution):
  1. Publish a full-day Tehran weather report to @souvenirs_daily.
  2. Backfill the source channel's history on the first scan, then scan only
     messages posted since the previous successful scan; append a clickable
     𓆩 ♬ 𓆪 link where the caption has no link.
Music forwarding:
  quarter_hour -> Orphic Musics only
  hourly       -> all three destinations
  all          -> all three destinations (manual testing)
GitHub Actions handles scheduling. Persistent state is stored in
recent_sent.json and daily_state.json in the repository root.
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
    ChatSendVideosForbiddenError,
    ChatSendMediaForbiddenError,
    FloodWaitError,
)
from telethon.sessions import StringSession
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
async def resolve_private_group(client, invite_hash: str):
    invite = await client(functions.messages.CheckChatInviteRequest(invite_hash))
    if isinstance(invite, types.ChatInviteAlready):
        return invite.chat
    result = await client(functions.messages.ImportChatInviteRequest(invite_hash))
    print(f"   joined new group: {result.chats[0].title}")
    return result.chats[0]
# ============================================================================
# WEATHER REPORT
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
        "🌤️ WEATHER REPORT — TEHRAN",
        f"📅 {now.strftime('%A, %d %B %Y')}",
        f"🕛 Report generated: {now.strftime('%H:%M')} (Asia/Tehran)",
        "",
        "NOW",
        f"{current_desc} | Temperature: {_fmt(current.get('temperature_2m'), '°C')} "
        f"(feels like {_fmt(current.get('apparent_temperature'), '°C')})",
        f"Humidity: {_fmt(current.get('relative_humidity_2m'), '%')} | "
        f"Wind: {_fmt(current.get('wind_speed_10m'), ' km/h')} | "
        f"Precipitation: {_fmt(current.get('precipitation'), ' mm', 1)}",
        "",
        "TODAY'S OUTLOOK",
        f"Conditions: {WEATHER_CODES.get(daily_value('weather_code'), '—')}",
        f"Temperature: {_fmt(daily_value('temperature_2m_min'), '°C')} – "
        f"{_fmt(daily_value('temperature_2m_max'), '°C')}",
        f"Maximum precipitation probability: "
        f"{_fmt(daily_value('precipitation_probability_max'), '%')}",
    ]
    sunrise = daily_value("sunrise")
    sunset = daily_value("sunset")
    if sunrise or sunset:
        sunrise_text = sunrise.split("T")[-1] if sunrise else "—"
        sunset_text = sunset.split("T")[-1] if sunset else "—"
        lines.append(f"Sunrise: {sunrise_text} | Sunset: {sunset_text}")
    lines.extend(["", "HOURLY FORECAST (TEHRAN TIME)"])
    times = hourly.get("time", [])
    for i, timestamp in enumerate(times):
        if not timestamp.startswith(today):
            continue
        hour = timestamp.split("T")[-1][:5]
        temp = hourly.get("temperature_2m", [])
        code = hourly.get("weather_code", [])
        rain = hourly.get("precipitation_probability", [])
        wind = hourly.get("wind_speed_10m", [])
        humidity = hourly.get("relative_humidity_2m", [])
        precipitation = hourly.get("precipitation", [])
        def at(values, index=i):
            return values[index] if index < len(values) else None
        description = WEATHER_CODES.get(at(code), "—")
        # Keep each hourly row compact enough for Telegram.
        lines.append(
            f"{hour}  {_fmt(at(temp), '°C')}  {description}  "
            f"Rain {_fmt(at(rain), '%')}  Wind {_fmt(at(wind), ' km/h')}  "
            f"RH {_fmt(at(humidity), '%')}  Precip {_fmt(at(precipitation), ' mm', 1)}"
        )
    lines.extend(["", "Source: Open-Meteo", "https://open-meteo.com/"])
    report = "\n".join(lines)
    # Telegram message hard limit is 4096 characters. The expected report is
    # substantially shorter, but keep a defensive truncation.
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
# DESTINATION MESSAGE LINKS AND SONG ANNOUNCEMENTS
# ============================================================================
def destination_message_link(entity, message_id: int) -> str | None:
    username = getattr(entity, "username", None)
    if username:
        return f"https://t.me/{username}/{message_id}"
    # Telegram's /c/ links work for private channels and supergroups.
    if isinstance(entity, types.Channel):
        return f"https://t.me/c/{entity.id}/{message_id}"
    return None
async def announce_forwarded_song(
    client, daily_entity, destination, forwarded_message, source_song
) -> bool:
    if forwarded_message is None:
        print("   ⚠️ Telegram returned no forwarded-message object; cannot build link.")
        return False
    message_id = getattr(forwarded_message, "id", None)
    if not message_id:
        print("   ⚠️ Forwarded message has no ID; cannot build link.")
        return False
    link = destination_message_link(destination["entity"], message_id)
    if not link:
        print(
            f"   ⚠️ Cannot construct a direct message link for "
            f"{destination['label']} (it may be a basic group)."
        )
        return False
    artist = (getattr(source_song.audio, "performer", "") or "Unknown artist") if source_song.audio else "Unknown artist"
    title = (getattr(source_song.audio, "title", "") or "Untitled") if source_song.audio else "Untitled"
    text = (
        "🎵 NEW SONG SHARED\n"
        f"Destination: {destination['label']}\n"
        f"Track: {title}\n"
        f"Artist: {artist}\n\n"
        f"🔗 Open the shared message: {link}"
    )
    try:
        await client.send_message(daily_entity, text, link_preview=False)
        print("   📣 Shared-song link posted to souvenirs_daily.")
        return True
    except Exception as exc:
        print(
            f"   ❌ Could not post song link to {DAILY_CHANNEL}: "
            f"{type(exc).__name__}: {exc}"
        )
        return False
# ============================================================================
# MUSIC FORWARDING
# ============================================================================
async def send_to_destination(client, daily_entity, dest, songs, recent_sent):
    pool = [song for song in songs if song.id not in recent_sent]
    if not pool:
        pool = songs[:]
    random.shuffle(pool)
    for song in pool[:10]:
        try:
            forwarded = await client.forward_messages(dest["entity"], song)
            if isinstance(forwarded, (list, tuple)):
                forwarded_message = forwarded[0] if forwarded else None
            else:
                forwarded_message = forwarded
            artist = (getattr(song.audio, "performer", "") or "—") if song.audio else "—"
            title = (getattr(song.audio, "title", "") or "—") if song.audio else "—"
            print(
                f"   ✅ {dest['label']} ← source msg {song.id} | "
                f"{artist} — {title}"
            )
            recent_sent.append(song.id)
            del recent_sent[:-100]
            # This notification is attempted for every successful group forward.
            await announce_forwarded_song(
                client, daily_entity, dest, forwarded_message, song
            )
            return True
        except (ChatSendVideosForbiddenError, ChatSendMediaForbiddenError) as exc:
            print(
                f"   ⏭️ {dest['label']} rejected source msg {song.id}: "
                f"{type(exc).__name__}"
            )
            continue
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
                    entity = await client.get_entity(cfg["value"])
                else:
                    raise ValueError(f"Unknown destination kind: {cfg['kind']}")
                title = getattr(entity, "title", "?")
                match = (
                    norm(cfg["label"]) in norm(title)
                    or norm(title) in norm(cfg["label"])
                )
                status = "✓" if match else "⚠️ label mismatch — check config!"
                print(
                    f"   {cfg['label']:18s} → {title!r} "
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
                client, daily_entity, destination, songs, recent_sent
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
