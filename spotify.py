import json
import os
from datetime import datetime

from spotipyfree import Spotify

# --- Configuration ---
STATE_FILE = "artist_state.json"

# Three Days Grace (Spotify artist ID)
ARTISTS = {
    "Three Days Grace": "2xiIXseIJcq3nG7C8fHeBj",
}

# No authentication required for public catalog lookups.
sp = Spotify()


def load_state():
    if os.path.exists(STATE_FILE):
        with open(STATE_FILE, "r") as f:
            return json.load(f)
    return {}


def save_state(state):
    with open(STATE_FILE, "w") as f:
        json.dump(state, f, indent=2)


def get_latest_releases(artist_id, limit=15):
    """Return the artist's albums and singles, newest first."""
    results = sp.artist_albums(artist_id, include_groups="album,single")
    items = results.get("items", [])

    # Sort by release_date descending.
    items.sort(key=lambda x: x.get("release_date", "0000"), reverse=True)
    return items[:limit]


def check_artist(artist_name, artist_id, state):
    try:
        latest = get_latest_releases(artist_id)
    except Exception as exc:
        print(f"[{artist_name}] Error fetching releases: {exc}")
        return

    if not latest:
        print(f"[{artist_name}] No releases found.")
        return

    last_seen = state.get(artist_id, {}).get("last_release_date")
    new_releases = []

    for album in latest:
        release_date = album.get("release_date", "")
        if not release_date:
            continue

        # ISO date strings (YYYY-MM-DD) compare lexicographically.
        if last_seen is None or release_date > last_seen:
            new_releases.append(album)

    if new_releases:
        print(f"\n🎵 **NEW RELEASE ALERT: {artist_name}**")
        for rel in new_releases:
            album_type = rel.get("album_type", "").capitalize()
            name = rel.get("name", "Unknown")
            date = rel.get("release_date", "Unknown date")
            url = rel.get("external_urls", {}).get("spotify", "")
            print(f"  - [{album_type}] {name} ({date})")
            if url:
                print(f"    {url}")

        # Update state with the newest date seen.
        newest_date = max(
            (r.get("release_date", "") for r in new_releases),
            default=last_seen,
        )
        state[artist_id] = {
            "last_release_date": newest_date,
            "name": artist_name,
        }
    else:
        print(f"[{artist_name}] No new releases since {last_seen}.")


def main():
    state = load_state()
    for name, aid in ARTISTS.items():
        check_artist(name, aid, state)
    save_state(state)


if __name__ == "__main__":
    main()