# x_poster.py  (X v2 poster; does NOT modify run_loop or other files)
from __future__ import annotations

import os
import time
import sqlite3
from typing import Optional, Tuple, Dict

import requests
from dotenv import load_dotenv
from requests_oauthlib import OAuth1

from storage import connect as connect_storage

DB_PATH = "detector.db"
POLL_SEC = 5
DESTINATION = "X"

X_API_BASE = "https://api.x.com"
READ_ME_ENDPOINT = f"{X_API_BASE}/2/users/me"
POST_TWEET_ENDPOINT = f"{X_API_BASE}/2/tweets"


def env(name: str) -> str:
    v = (os.getenv(name) or "").strip()
    if not v:
        raise RuntimeError(f"Missing required env var: {name}")
    return v


def connect_db() -> sqlite3.Connection:
    con = connect_storage(DB_PATH)
    con.execute("PRAGMA busy_timeout=30000;")  # wait up to 30s if DB is busy
    return con


def get_pending_count(con: sqlite3.Connection) -> int:
    row = con.execute(
        "SELECT count(*) FROM outbox_posts WHERE destination=? AND external_id IS NULL AND kind LIKE 'DAILY_%'",
        (DESTINATION,),
    ).fetchone()
    return int(row[0] if row else 0)


def fetch_next_pending(con: sqlite3.Connection) -> Optional[Tuple[int, str, str]]:
    row = con.execute(
        """
        SELECT id, kind, text
        FROM outbox_posts
        WHERE destination=? AND external_id IS NULL AND kind LIKE 'DAILY_%'
        ORDER BY id ASC
        LIMIT 1
        """,
        (DESTINATION,),
    ).fetchone()
    if not row:
        return None
    return int(row[0]), str(row[1]), str(row[2])


def mark_posted(con: sqlite3.Connection, row_id: int, tweet_id: str) -> None:
    # Retry on SQLITE_BUSY / locked
    for attempt in range(10):
        try:
            con.execute("UPDATE outbox_posts SET external_id=? WHERE id=?", (tweet_id, row_id))
            con.commit()
            return
        except sqlite3.OperationalError as e:
            if "locked" in str(e).lower():
                time.sleep(0.5 + attempt * 0.2)
                continue
            raise
    raise RuntimeError("DB stayed locked too long while updating outbox_posts")


def shorten_to_280(text: str) -> str:
    t = (text or "").strip()
    if len(t) <= 280:
        return t
    return t[:277].rstrip() + "…"


def build_oauth1() -> OAuth1:
    # Explicit path avoids python-dotenv stdin AssertionError behavior
    load_dotenv(".env")

    api_key = env("X_API_KEY")
    api_secret = env("X_API_SECRET")
    access_token = env("X_ACCESS_TOKEN")
    access_token_secret = env("X_ACCESS_TOKEN_SECRET")

    return OAuth1(api_key, api_secret, access_token, access_token_secret)


def auth_sanity_check(auth: OAuth1) -> None:
    r = requests.get(READ_ME_ENDPOINT, auth=auth, timeout=20)
    if r.status_code != 200:
        raise RuntimeError(f"Auth check failed: {r.status_code} {r.text[:300]}")
    js = r.json()
    user = js.get("data", {})
    print(f"[x_poster] Auth OK as @{user.get('username')} (id={user.get('id')})", flush=True)


def post_tweet_v2(auth: OAuth1, text: str) -> str:
    payload = {"text": text}
    r = requests.post(POST_TWEET_ENDPOINT, json=payload, auth=auth, timeout=30)
    if r.status_code not in (200, 201):
        raise RuntimeError(f"POST /2/tweets failed: {r.status_code} {r.text[:500]}")
    js = r.json()
    tid = (js.get("data") or {}).get("id")
    if not tid:
        raise RuntimeError(f"POST /2/tweets returned no tweet id: {js}")
    return str(tid)


def main() -> None:
    auth = build_oauth1()
    auth_sanity_check(auth)

    con = connect_db()
    print(f"[x_poster] Using DB={DB_PATH}. Polling every {POLL_SEC}s", flush=True)

    last_pending_print = 0.0

    # simple per-row backoff so we don’t spam the same failing row forever
    # key=row_id -> next_allowed_unix_time
    cooldown: Dict[int, float] = {}

    while True:
        now = time.time()

        if now - last_pending_print > 15:
            pending = get_pending_count(con)
            print(f"[x_poster] pending={pending}", flush=True)
            last_pending_print = now

        nxt = fetch_next_pending(con)
        if not nxt:
            time.sleep(POLL_SEC)
            continue

        row_id, kind, text = nxt

        # cooldown check
        next_ok = cooldown.get(row_id, 0.0)
        if now < next_ok:
            time.sleep(POLL_SEC)
            continue

        tweet_text = shorten_to_280(text)

        try:
            print(f"[x_poster] Posting id={row_id} kind={kind} chars={len(tweet_text)}", flush=True)
            tweet_id = post_tweet_v2(auth, tweet_text)
            mark_posted(con, row_id, tweet_id)
            cooldown.pop(row_id, None)
            print(f"[x_poster] ✅ posted id={row_id} -> tweet_id={tweet_id}", flush=True)

        except Exception as e:
            msg = str(e)

            # If X rejects as duplicate, mark it so it doesn't block the queue forever.
            if "duplicate content" in msg.lower():
                mark_posted(con, row_id, "DUPLICATE")
                cooldown.pop(row_id, None)
                print(f"[x_poster] ⚠️ duplicate -> skipping id={row_id}", flush=True)
                time.sleep(1)
                continue

            # Otherwise backoff this row for 60 seconds on error
            cooldown[row_id] = time.time() + 60
            print(f"[x_poster] ❌ ERROR posting id={row_id}: {repr(e)}", flush=True)
            time.sleep(2)

        time.sleep(1)


if __name__== "__main__":
    main()
