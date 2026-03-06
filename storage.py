from __future__ import annotations

import hashlib
import sqlite3
import time
from typing import Any, Dict


SCHEMA = """
PRAGMA journal_mode=WAL;

CREATE TABLE IF NOT EXISTS trades (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    condition_id TEXT NOT NULL,
    ts INTEGER NOT NULL,
    source TEXT NOT NULL,
    outcome TEXT NOT NULL,
    side TEXT NOT NULL,
    size REAL NOT NULL,
    price REAL NOT NULL,
    notional_usd REAL NOT NULL,
    tx_hash TEXT NOT NULL UNIQUE,
    title TEXT,
    slug TEXT,
    event_slug TEXT,
    raw_json TEXT
);

CREATE INDEX IF NOT EXISTS idx_trades_cid_ts ON trades(condition_id, ts);

CREATE TABLE IF NOT EXISTS whale_exit_alerts (
    condition_id TEXT PRIMARY KEY,
    last_alert_ts INTEGER,
    last_trade_ts INTEGER,
    last_trade_notional REAL
);

CREATE TABLE IF NOT EXISTS market_state (
    condition_id TEXT PRIMARY KEY,
    source TEXT NOT NULL,
    title TEXT,
    slug TEXT,
    event_slug TEXT,
    last_seen_ts INTEGER,
    last_price REAL,
    volume_24h REAL,
    updated_at INTEGER
);

CREATE TABLE IF NOT EXISTS flow_alerts (
    condition_id TEXT PRIMARY KEY,
    last_alert_ts INTEGER,
    last_abs_net REAL,
    last_alert_price REAL
);

CREATE TABLE IF NOT EXISTS whale_alerts (
    condition_id TEXT PRIMARY KEY,
    last_alert_ts INTEGER,
    last_trade_ts INTEGER,
    last_trade_notional REAL
);

-- Outbox for X poster
CREATE TABLE IF NOT EXISTS x_posts (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    hash TEXT NOT NULL UNIQUE,
    created_ts INTEGER NOT NULL,
    kind TEXT NOT NULL,
    text TEXT NOT NULL,
    tweet_id TEXT
);

-- Generic destination outbox (X, TELEGRAM, etc.)
CREATE TABLE IF NOT EXISTS outbox_posts (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    destination TEXT NOT NULL,
    hash TEXT NOT NULL,
    created_ts INTEGER NOT NULL,
    kind TEXT NOT NULL,
    text TEXT NOT NULL,
    external_id TEXT,
    UNIQUE(destination, hash)
);

CREATE INDEX IF NOT EXISTS idx_outbox_destination_pending
    ON outbox_posts(destination, id)
    WHERE external_id IS NULL;

-- Per-market resolution snapshots (refreshed from source APIs)
CREATE TABLE IF NOT EXISTS market_resolution (
    source TEXT NOT NULL,
    condition_id TEXT NOT NULL,
    title TEXT,
    market_url TEXT,
    status TEXT,
    closes_at_ts INTEGER,
    resolves_at_ts INTEGER,
    resolved_ts INTEGER,
    winning_outcome TEXT,
    final_yes_price REAL,
    raw_json TEXT,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY(source, condition_id)
);

CREATE INDEX IF NOT EXISTS idx_market_resolution_terminal
    ON market_resolution(source, resolved_ts, closes_at_ts);

-- One story row per market per day for content generation
CREATE TABLE IF NOT EXISTS daily_bet_stories (
    story_date TEXT NOT NULL,          -- YYYY-MM-DD in local time
    source TEXT NOT NULL,
    condition_id TEXT NOT NULL,
    title TEXT,
    market_url TEXT,
    entry_ts INTEGER NOT NULL,
    entry_notional_usd REAL NOT NULL,
    entry_outcome TEXT NOT NULL,
    entry_side TEXT NOT NULL,
    entry_yes_price REAL NOT NULL,
    entry_direction TEXT NOT NULL,     -- YES/NO exposure direction
    initial_move TEXT,                 -- UP/DOWN/FLAT/UNKNOWN
    peak_yes_price REAL,
    trough_yes_price REAL,
    exit_ts INTEGER,
    exit_notional_usd REAL,
    terminal_ts INTEGER,
    terminal_state TEXT NOT NULL,      -- RESOLVED/SOLD_EARLY/CLOSED_UNRESOLVED/OPEN
    result_label TEXT NOT NULL,        -- WIN/LOSS/UNKNOWN
    winning_outcome TEXT,
    summary TEXT,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY(story_date, source, condition_id)
);

CREATE INDEX IF NOT EXISTS idx_daily_bet_stories_date
    ON daily_bet_stories(story_date, entry_notional_usd DESC);

-- Prevent duplicate daily recap posts per source/category/day
CREATE TABLE IF NOT EXISTS daily_recap_posts (
    source TEXT NOT NULL,
    recap_kind TEXT NOT NULL,
    recap_date TEXT NOT NULL, -- YYYY-MM-DD in America/Los_Angeles
    created_ts INTEGER NOT NULL,
    PRIMARY KEY(source, recap_kind, recap_date)
);
"""

def connect(path: str) -> sqlite3.Connection:
    # Wait for locks instead of failing fast when multiple workers write.
    con = sqlite3.connect(path, timeout=30)
    con.executescript(SCHEMA)
    con.execute("PRAGMA busy_timeout=30000;")
    return con

def insert_trade(con: sqlite3.Connection, t: Dict[str, Any]) -> bool:
    try:
        con.execute(
            """
            INSERT INTO trades(
                condition_id, ts, source, outcome, side,
                size, price, notional_usd, tx_hash,
                title, slug, event_slug, raw_json
            )
            VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)
            """,
            (
                t["condition_id"],
                int(t["ts"]),
                t["source"],
                t["outcome"],
                t["side"],
                float(t["size"]),
                float(t["price"]),
                float(t["notional_usd"]),
                t["tx_hash"],
                t.get("title") or "",
                t.get("slug") or "",
                t.get("event_slug") or "",
                t.get("raw_json") or "",
            ),
        )
        return True
    except sqlite3.IntegrityError:
        return False

def get_last_seen_ts(con: sqlite3.Connection, cid: str) -> int:
    row = con.execute(
        "SELECT last_seen_ts FROM market_state WHERE condition_id=?",
        (cid,),
    ).fetchone()
    return int(row[0]) if row and row[0] else 0

def upsert_market_state(
    con: sqlite3.Connection,
    cid: str,
    source: str,
    title: str,
    slug: str,
    event_slug: str,
    last_seen_ts: int,
    last_price: float,
    vol24: float,
    now: int,
) -> None:
    con.execute(
        """
        INSERT INTO market_state(condition_id, source, title, slug, event_slug, last_seen_ts, last_price, volume_24h, updated_at)
        VALUES(?,?,?,?,?,?,?,?,?)
        ON CONFLICT(condition_id) DO UPDATE SET
          source=excluded.source,
          title=excluded.title,
          slug=excluded.slug,
          event_slug=excluded.event_slug,
          last_seen_ts=excluded.last_seen_ts,
          last_price=excluded.last_price,
          volume_24h=excluded.volume_24h,
          updated_at=excluded.updated_at
        """,
        (cid, source, title, slug, event_slug, int(last_seen_ts), float(last_price), float(vol24), int(now)),
    )

def _x_post_hash(kind: str, text: str) -> str:
    # stable hash across runs; include kind so FLOW vs WHALE can coexist if desired
    payload = (kind or "").strip() + "\n" + (text or "").strip()
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def queue_post(con: sqlite3.Connection, destination: str, kind: str, text: str) -> bool:
    """
    Queue a post for a destination outbox. Returns True if inserted, False if duplicate.
    """
    h = _x_post_hash(kind, text)
    now = int(time.time())

    cur = con.execute(
        """
        INSERT OR IGNORE INTO outbox_posts(destination, hash, created_ts, kind, text, external_id)
        VALUES(?,?,?,?,?,NULL)
        """,
        ((destination or "").strip().upper(), h, now, kind, text),
    )
    return cur.rowcount == 1


def queue_x_post(con: sqlite3.Connection, kind: str, text: str) -> bool:
    """
    Backward-compatible helper: queue to generic outbox AND legacy x_posts table.
    Returns True if inserted to generic outbox.
    """
    inserted = queue_post(con, destination="X", kind=kind, text=text)

    # Keep legacy table populated for compatibility with existing tooling.
    h = _x_post_hash(kind, text)
    now = int(time.time())
    con.execute(
        """
        INSERT OR IGNORE INTO x_posts(hash, created_ts, kind, text, tweet_id)
        VALUES(?,?,?,?,NULL)
        """,
        (h, now, kind, text),
    )
    return inserted
