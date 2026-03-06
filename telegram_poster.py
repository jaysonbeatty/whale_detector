from __future__ import annotations

import os
import sqlite3
import time
from typing import Optional, Tuple

import requests
from dotenv import load_dotenv

from storage import connect as connect_storage

DB_PATH = "detector.db"
POLL_SEC = 5
DESTINATION = "TELEGRAM"


def env(name: str) -> str:
    v = (os.getenv(name) or "").strip()
    if not v:
        raise RuntimeError(f"Missing required env var: {name}")
    return v


def connect_db() -> sqlite3.Connection:
    con = connect_storage(DB_PATH)
    con.execute("PRAGMA busy_timeout=30000;")
    return con


def get_pending_count(con: sqlite3.Connection) -> int:
    row = con.execute(
        "SELECT count(*) FROM outbox_posts WHERE destination=? AND external_id IS NULL",
        (DESTINATION,),
    ).fetchone()
    return int(row[0] if row else 0)


def fetch_next_pending(con: sqlite3.Connection) -> Optional[Tuple[int, str, str]]:
    row = con.execute(
        """
        SELECT id, kind, text
        FROM outbox_posts
        WHERE destination=? AND external_id IS NULL
        ORDER BY id ASC
        LIMIT 1
        """,
        (DESTINATION,),
    ).fetchone()
    if not row:
        return None
    return int(row[0]), str(row[1]), str(row[2])


def mark_posted(con: sqlite3.Connection, row_id: int, external_id: str) -> None:
    for attempt in range(10):
        try:
            con.execute("UPDATE outbox_posts SET external_id=? WHERE id=?", (external_id, row_id))
            con.commit()
            return
        except sqlite3.OperationalError as e:
            if "locked" in str(e).lower():
                time.sleep(0.5 + attempt * 0.2)
                continue
            raise
    raise RuntimeError("DB stayed locked too long while updating outbox_posts")


def shorten_for_telegram(text: str, max_chars: int = 4000) -> str:
    t = (text or "").strip()
    if len(t) <= max_chars:
        return t
    return t[: max_chars - 1].rstrip() + "…"


def send_telegram_message(bot_token: str, chat_id: str, text: str) -> str:
    url = f"https://api.telegram.org/bot{bot_token}/sendMessage"
    payload = {"chat_id": chat_id, "text": text, "disable_web_page_preview": False}
    r = requests.post(url, json=payload, timeout=30)
    if r.status_code != 200:
        raise RuntimeError(f"sendMessage failed: {r.status_code} {r.text[:500]}")
    js = r.json()
    if not js.get("ok"):
        raise RuntimeError(f"sendMessage returned error: {js}")
    message_id = (((js.get("result") or {}).get("message_id")))
    if message_id is None:
        raise RuntimeError(f"sendMessage returned no message id: {js}")
    return str(message_id)


def main() -> None:
    load_dotenv(".env")
    bot_token = env("TELEGRAM_BOT_TOKEN")
    chat_id = env("TELEGRAM_CHAT_ID")

    con = connect_db()
    print(f"[telegram_poster] Using DB={DB_PATH}. Polling every {POLL_SEC}s", flush=True)

    last_pending_print = 0.0
    cooldown: dict[int, float] = {}

    while True:
        now = time.time()

        if now - last_pending_print > 15:
            pending = get_pending_count(con)
            print(f"[telegram_poster] pending={pending}", flush=True)
            last_pending_print = now

        nxt = fetch_next_pending(con)
        if not nxt:
            time.sleep(POLL_SEC)
            continue

        row_id, kind, text = nxt
        next_ok = cooldown.get(row_id, 0.0)
        if now < next_ok:
            time.sleep(POLL_SEC)
            continue

        msg = shorten_for_telegram(text)
        try:
            print(f"[telegram_poster] Posting id={row_id} kind={kind} chars={len(msg)}", flush=True)
            external_id = send_telegram_message(bot_token, chat_id, msg)
            mark_posted(con, row_id, external_id)
            cooldown.pop(row_id, None)
            print(f"[telegram_poster] posted id={row_id} -> message_id={external_id}", flush=True)
        except Exception as e:
            cooldown[row_id] = time.time() + 60
            print(f"[telegram_poster] ERROR posting id={row_id}: {repr(e)}", flush=True)
            time.sleep(2)

        time.sleep(1)


if __name__ == "__main__":
    main()

