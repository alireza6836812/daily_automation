#!/usr/bin/env python3
"""
Telegram music scheduler for GitHub Actions.

Forwards random non-Persian audio tracks from a source channel to one or more
destination groups.

Scheduling is handled by GitHub Actions, not by this Python process.

RUN_MODE:
    quarter_hour -> send only destinations with interval <= 15 minutes
    hourly       -> send all destinations
    all          -> send all destinations (useful for manual testing)

Local execution:
    Requires tg_session.txt next to this script.

GitHub Actions:
    Uses TELEGRAM_SESSION environment variable instead of tg_session.txt.

Dependencies:
    pip install telethon
"""

import asyncio
import os
import random
import re
import unicodedata
from pathlib import Path

from telethon import TelegramClient, functions, types
from telethon.errors import (
    AuthKeyUnregisteredError,
    ChatSendVideosForbiddenError,
    ChatSendMediaForbiddenError,
)
from telethon.sessions import StringSession


# ============================================================================
# CONFIG
# ============================================================================

API_ID = int(os.getenv("TELEGRAM_API_ID", "38653687"))

API_HASH = os.getenv(
    "TELEGRAM_API_HASH",
    "4128638ef0592e794e96be6c611aad15",
)

SOURCE_CHANNEL = "@souvenirs_playlist"
FETCH_LIMIT = 500

# GitHub Actions sets this.
#
# quarter_hour -> Orphic Musics only
# hourly       -> all destinations
# all          -> all destinations
RUN_MODE = os.getenv("RUN_MODE", "all").strip().lower()


# ============================================================================
# TELEGRAM SESSION
# ============================================================================

def load_session_string() -> str:
    """
    Load the Telethon StringSession.

    GitHub Actions:
        TELEGRAM_SESSION environment variable.

    Local execution:
        tg_session.txt next to this script.
    """

    env_session = os.getenv("TELEGRAM_SESSION")

    if env_session:
        return env_session.strip()

    session_file = Path(__file__).resolve().parent / "tg_session.txt"

    if not session_file.exists():
        raise FileNotFoundError(
            "No Telegram session found. "
            "Set TELEGRAM_SESSION or create tg_session.txt."
        )

    session = session_file.read_text(encoding="utf-8").strip()

    if not session:
        raise ValueError("Telegram session is empty.")

    return session


SESSION_STRING = load_session_string()


# ============================================================================
# DESTINATIONS
# ============================================================================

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
# PERSIAN ARTISTS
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
    r"(?<![A-Za-z])("
    + "|".join(re.escape(n) for n in PERSIAN_ARTISTS)
    + r")(?![A-Za-z])",
    re.IGNORECASE,
)


# ============================================================================
# HELPERS
# ============================================================================

def norm(s: str) -> str:
    """Fuzzy normalize: strip accents, lowercase, remove non-alphanumerics."""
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
    """
    Determine which destinations should run in this execution.

    quarter_hour:
        Only 15-minute destinations.

    hourly:
        All destinations.

    all:
        All destinations.
    """

    if RUN_MODE == "quarter_hour":
        return [
            d for d in destinations
            if d["interval_min"] <= 15
        ]

    if RUN_MODE in ("hourly", "all"):
        return destinations

    raise ValueError(
        f"Invalid RUN_MODE={RUN_MODE!r}. "
        "Expected: quarter_hour, hourly, or all."
    )


async def resolve_private_group(client, invite_hash: str):
    invite = await client(
        functions.messages.CheckChatInviteRequest(invite_hash)
    )

    if isinstance(invite, types.ChatInviteAlready):
        return invite.chat

    result = await client(
        functions.messages.ImportChatInviteRequest(invite_hash)
    )

    print(f"   joined new group: {result.chats[0].title}")

    return result.chats[0]


async def send_to_destination(client, dest, songs, recent_sent):
    """
    Forward one non-Persian audio song to one destination.

    Returns True on success.
    """

    pool = [s for s in songs if s.id not in recent_sent]

    if not pool:
        pool = songs[:]

    random.shuffle(pool)

    for song in pool[:10]:
        try:
            await client.forward_messages(
                dest["entity"],
                song,
            )

            artist = (
                getattr(song.audio, "performer", "") or "—"
                if song.audio
                else "—"
            )

            title = (
                getattr(song.audio, "title", "") or "—"
                if song.audio
                else "—"
            )

            print(
                f"   ✅ {dest['label']} ← msg {song.id}  | "
                f"{artist} — {title}"
            )

            recent_sent.append(song.id)

            if len(recent_sent) > 100:
                recent_sent.pop(0)

            return True

        except (
            ChatSendVideosForbiddenError,
            ChatSendMediaForbiddenError,
        ) as e:

            print(
                f"   ⏭️  {dest['label']} rejected {song.id}: "
                f"{type(e).__name__}"
            )

            continue

        except Exception as e:

            print(
                f"   ❌ {dest['label']} error: "
                f"{type(e).__name__}: {e}"
            )

            return False

    return False


# ============================================================================
# MAIN
# ============================================================================

async def main():

    print("=" * 70)
    print("Telegram Music Scheduler")
    print(f"RUN_MODE: {RUN_MODE}")
    print("=" * 70)

    client = TelegramClient(
        StringSession(SESSION_STRING),
        API_ID,
        API_HASH,
    )

    await client.connect()

    try:

        # ---------------------------------------------------------------
        # Verify Telegram session
        # ---------------------------------------------------------------

        try:
            me = await client.get_me()

            if me is None:
                print("❌ Telegram authentication failed.")
                return

            name = (
                getattr(me, "first_name", None)
                or getattr(me, "username", None)
                or "Unknown"
            )

            print(f"🔐 Telegram authenticated as: {name}")

        except AuthKeyUnregisteredError:

            print(
                "❌ Session revoked — "
                "generate a new Telegram StringSession."
            )

            return

        # ---------------------------------------------------------------
        # Resolve destinations
        # ---------------------------------------------------------------

        print("\n🔗 Resolving destinations...")

        destinations = []

        for cfg in DESTINATIONS_CFG:

            try:

                if cfg["kind"] == "invite":

                    entity = await resolve_private_group(
                        client,
                        cfg["value"],
                    )

                elif cfg["kind"] == "username":

                    entity = await client.get_entity(
                        cfg["value"]
                    )

                else:

                    raise ValueError(
                        f"Unknown destination kind: {cfg['kind']}"
                    )

                title = getattr(entity, "title", "?")

                match = (
                    norm(cfg["label"]) in norm(title)
                    or norm(title) in norm(cfg["label"])
                )

                status = (
                    "✓"
                    if match
                    else "⚠️ label mismatch — check config!"
                )

                print(
                    f"   {cfg['label']:18s} → "
                    f"{title!r}  every {cfg['interval_min']}m  {status}"
                )

                destinations.append(
                    {
                        "entity": entity,
                        "label": f"{cfg['label']} ({title})",
                        "interval_min": cfg["interval_min"],
                    }
                )

            except Exception as e:

                print(
                    f"   ❌ could not resolve "
                    f"{cfg['label']}: "
                    f"{type(e).__name__}: {e}"
                )

        # ---------------------------------------------------------------
        # Select destinations for this run
        # ---------------------------------------------------------------

        due = get_due_destinations(destinations)

        if not due:

            print("\nℹ️  No destinations scheduled for this run.")
            return

        print(
            f"\n📌 Destinations for this run: "
            f"{len(due)}"
        )

        for d in due:
            print(f"   → {d['label']}")

        # ---------------------------------------------------------------
        # Fetch source messages
        # ---------------------------------------------------------------

        print(
            f"\n📥 Fetching up to {FETCH_LIMIT} messages "
            f"from {SOURCE_CHANNEL}..."
        )

        messages = await client.get_messages(
            SOURCE_CHANNEL,
            limit=FETCH_LIMIT,
        )

        songs = [
            m
            for m in messages
            if m.audio and not is_persian_song(m)
        ]

        print(
            f"🎵 fetched {len(songs)} eligible "
            f"non-Persian audio tracks"
        )

        if not songs:

            print(
                "⚠️ No eligible songs found. "
                "Nothing will be sent."
            )

            return

        # ---------------------------------------------------------------
        # Send
        # ---------------------------------------------------------------

        recent_sent = []

        print("\n🚀 Sending...\n")

        successful = 0
        failed = 0

        for dest in due:

            ok = await send_to_destination(
                client,
                dest,
                songs,
                recent_sent,
            )

            if ok:
                successful += 1
            else:
                failed += 1

        # ---------------------------------------------------------------
        # Summary
        # ---------------------------------------------------------------

        print("\n" + "=" * 70)
        print(
            f"Finished — successful: {successful}, "
            f"failed: {failed}"
        )
        print("=" * 70)

    finally:

        await client.disconnect()
        print("🔌 Disconnected")


if __name__ == "__main__":
    try:
        asyncio.run(main())

    except KeyboardInterrupt:
        print("\n👋 Stopped by user.")

    except Exception as e:
        print(
            f"\n💥 Fatal error: "
            f"{type(e).__name__}: {e}"
        )
        raise