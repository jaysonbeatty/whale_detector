# run_loop.py
# Polymarket-only
# - FLOW posts: NO dollar amounts (but include a best-effort URL)
# - WHALE posts: include $ + implied payout + best-effort URL
# - WHALE EXIT posts: SELL trades >= $100k (cash-out proxy)
# - Debug trade window printed ONLY when an alert fires

from __future__ import annotations

import json
import sqlite3
import time
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple

from formatters import format_flow_post, format_whale_post, format_whale_exit_post
from polymarket import build_watchlist_from_trades, fetch_trades_for_market, normalize_price_to_prob
from publishers import OutboxPublisher
from storage import (
    connect,
    get_last_seen_ts,
    insert_trade,
    upsert_market_state
)

# =========================
# CONFIG
# =========================
DB_PATH = "detector.db"

SLEEP_SEC = 300          # 5 minutes
FLOW_WINDOW_MIN = 15

PM_WATCHLIST_SIZE = 200
PM_TRADES_LIMIT = 800
PM_REFRESH_LOOPS = 6     # refresh watchlist every ~30 minutes
PM_PROGRESS_EVERY = 20

# FLOW thresholds (aggregate in window)
FLOW_NET_MIN = 15_000.0
FLOW_VEL_MIN = 250.0     # $/min (internal threshold only; not printed)

# WHALE threshold (single trade notional)
WHALE_MIN = 10_000.0

# Dedupe / cooldown
ALERT_COOLDOWN_MIN = 120
UPSIZE_FACTOR = 2.0

# WHALE EXIT (cash-out proxy): single SELL trade notional
WHALE_EXIT_MIN = 20_000.0  # only SELL trades >= threshold
PUBLISHER = OutboxPublisher(destination="X")


# =========================
# UTILS
# =========================
def utc_now_ts() -> int:
    return int(time.time())


def _is_db_locked(e: Exception) -> bool:
    return "locked" in str(e).lower() or "busy" in str(e).lower()


def safe_db(
    con: sqlite3.Connection,
    label: str,
    fn,
    *args,
    retries: int = 8,
    **kwargs,
) -> Tuple[bool, Any, str]:
    """
    Like safe(), but retries on transient SQLite lock contention.
    """
    for attempt in range(retries):
        try:
            return True, fn(*args, **kwargs), ""
        except sqlite3.OperationalError as e:
            con.rollback()
            if _is_db_locked(e) and attempt < retries - 1:
                time.sleep(0.5 + attempt * 0.5)
                continue
            return False, None, f"{label}: {repr(e)}"
        except Exception as e:
            return False, None, f"{label}: {repr(e)}"
    return False, None, f"{label}: RuntimeError('retry budget exhausted')"


def safe(label: str, fn, *args, **kwargs) -> Tuple[bool, Any, str]:
    try:
        return True, fn(*args, **kwargs), ""
    except Exception as e:
        return False, None, f"{label}: {repr(e)}"


def trade_direction(outcome_yes_no: str, side_buy_sell: str) -> str:
    """
    Converts (outcome, side) into "expressed" direction:
      BUY YES => YES
      SELL YES => NO  (reducing YES exposure)
      BUY NO  => NO
      SELL NO => YES
    """
    o = (outcome_yes_no or "").upper()
    s = (side_buy_sell or "").upper()
    if o == "YES" and s == "BUY":
        return "YES"
    if o == "YES" and s == "SELL":
        return "NO"
    if o == "NO" and s == "BUY":
        return "NO"
    if o == "NO" and s == "SELL":
        return "YES"
    return o if o in ("YES", "NO") else "YES"


def _parse_ts(v: Any) -> Optional[int]:
    """
    Polymarket 'timestamp' should be unix seconds, but we've seen junk strings.
    This prevents ingest from crashing if timestamp is malformed.
    """
    if v is None:
        return None
    if isinstance(v, (int, float)):
        iv = int(v)
        return iv if iv > 0 else None
    if isinstance(v, str):
        s = v.strip()
        if s.isdigit():
            iv = int(s)
            return iv if iv > 0 else None
    return None


def dump_rows_debug(label: str, cid: str, title: str, rows: List[sqlite3.Row], limit: int = 8) -> None:
    """
    Print the most relevant trades (largest |notional|) for this market/window.
    Fires ONLY when an alert fires.
    """
    print(f"\n[DEBUG {label}] {title}", flush=True)
    print(f"  cid={cid}", flush=True)

    def keyfn(r: sqlite3.Row) -> float:
        try:
            return abs(float(r["notional_usd"] or 0.0))
        except Exception:
            return 0.0

    top = sorted(rows, key=keyfn, reverse=True)[:limit]

    for r in top:
        ts = int(r["ts"] or 0)
        outcome = (r["outcome"] or "").upper()
        side = (r["side"] or "").upper()
        direction = trade_direction(outcome, side)

        notional = float(r["notional_usd"] or 0.0)
        yes_prob_stored = float(r["price"] or 0.0)
        size = float(r["size"] or 0.0)
        txh = (r["tx_hash"] or "")[:14]

        ms = (r["slug"] or "").strip()
        es = (r["event_slug"] or "").strip()

        print(
            f"  ts={ts} dir={direction:<3} outcome={outcome:<3} side={side:<4} "
            f"size={size:>10.2f} notional={notional:>12.2f} yes_prob(stored)={yes_prob_stored:>7.4f} tx={txh} "
            f"event_slug={es[:32]} market_slug={ms[:32]}",
            flush=True,
        )


# =========================
# WATCHLIST
# =========================
def fetch_pm_watchlist() -> List[Dict[str, Any]]:
    ok, lst, err = safe("pm_watchlist", build_watchlist_from_trades, PM_WATCHLIST_SIZE)
    if not ok or not lst:
        if err:
            print(err, flush=True)
        return []

    out: List[Dict[str, Any]] = []
    for m in lst:
        cid = m.get("conditionId")
        if not cid:
            continue
        out.append(
            {
                "conditionId": cid,
                "title": (m.get("title") or "").strip(),
                "slug": (m.get("slug") or "").strip(),
            }
        )
    return out


# =========================
# NORMALIZE TRADE
# =========================
def pm_trade_to_norm(t: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    cid = t.get("conditionId")
    if not cid:
        return None

    ts = (
        _parse_ts(t.get("timestamp"))
        or _parse_ts(t.get("ts"))
        or _parse_ts(t.get("createdAt"))
        or _parse_ts(t.get("created_at"))
    )
    if not ts:
        bad = str(t.get("timestamp"))[:80]
        print(f"[pm_trade_to_norm] skip trade with bad timestamp={bad} cid={cid}", flush=True)
        return None

    traded_px = normalize_price_to_prob(t.get("price"))  # traded outcome price (0..1)
    outcome = (t.get("outcome") or "").strip().upper()   # YES/NO
    side = (t.get("side") or "").strip().upper()         # BUY/SELL

    try:
        size = float(t.get("size") or 0.0)
    except Exception:
        return None

    if outcome not in ("YES", "NO"):
        return None
    if side not in ("BUY", "SELL"):
        side = "BUY"
    if size <= 0:
        return None

    # store YES probability implied by this trade
    yes_prob = traded_px if outcome == "YES" else (1.0 - traded_px)
    yes_prob = max(0.0, min(1.0, float(yes_prob)))

    # notional convention: dollars committed on traded side
    notional = float(size) * float(traded_px)

    txh = t.get("transactionHash") or f"pm:{cid}:{ts}:{size}:{traded_px}"
    title = (t.get("title") or "").strip()
    market_slug = (t.get("slug") or "").strip()

    # Polymarket event slug (can be generic sometimes, but still useful)
    event_slug = (t.get("eventSlug") or t.get("event_slug") or "").strip()

    return {
        "condition_id": cid,
        "ts": int(ts),
        "source": "PM",
        "outcome": outcome,
        "side": side,
        "size": float(size),
        "price": float(yes_prob),
        "notional_usd": float(notional),
        "tx_hash": str(txh),
        "title": title,
        "slug": market_slug,
        "event_slug": event_slug,
        "raw_json": json.dumps(t)[:5000],
    }


# =========================
# INGEST
# =========================
def ingest_pm(con: sqlite3.Connection, watch: List[Dict[str, Any]]) -> int:
    total = 0
    now = utc_now_ts()
    started_at = time.time()
    n_watch = len(watch)
    print(f"[ingest_pm] start markets={n_watch}", flush=True)

    for i, m in enumerate(watch, start=1):
        cid = m["conditionId"]
        title = (m.get("title") or "").strip()
        market_slug = (m.get("slug") or "").strip()

        last_seen = get_last_seen_ts(con, cid)

        ok, trades, err = safe("pm_trades", fetch_trades_for_market, cid, PM_TRADES_LIMIT, 0)
        if not ok or trades is None:
            if err:
                print(err, flush=True)
            if i % PM_PROGRESS_EVERY == 0 or i == n_watch:
                elapsed = time.time() - started_at
                print(f"[ingest_pm] progress {i}/{n_watch} elapsed={elapsed:.1f}s inserted={total}", flush=True)
            continue

        # Retry this market if another worker temporarily holds write lock.
        committed = False
        for attempt in range(8):
            try:
                max_ts = last_seen
                last_price = 0.0
                last_event_slug = ""
                inserted_this_market = 0

                for t in trades:
                    norm = pm_trade_to_norm(t)
                    if not norm:
                        continue
                    if norm["ts"] <= last_seen:
                        continue

                    if norm.get("event_slug"):
                        last_event_slug = norm["event_slug"]

                    if insert_trade(con, norm):
                        inserted_this_market += 1

                    if norm["ts"] > max_ts:
                        max_ts = norm["ts"]
                        last_price = float(norm["price"])

                # Always upsert a market_state row (even if no new trades were inserted this loop).
                upsert_market_state(
                    con,
                    cid=cid,
                    source="PM",
                    title=title,
                    slug=market_slug,
                    event_slug=last_event_slug,
                    last_seen_ts=max_ts if max_ts else last_seen,
                    last_price=last_price,
                    vol24=0.0,
                    now=now,
                )
                con.commit()
                total += inserted_this_market
                committed = True
                break
            except sqlite3.OperationalError as e:
                con.rollback()
                if attempt < 7 and _is_db_locked(e):
                    time.sleep(0.5 + attempt * 0.5)
                    continue
                if _is_db_locked(e):
                    print(f"[ingest_pm] skip market after lock retries cid={cid}", flush=True)
                    break
                raise
        if not committed:
            continue
        if i % PM_PROGRESS_EVERY == 0 or i == n_watch:
            elapsed = time.time() - started_at
            print(f"[ingest_pm] progress {i}/{n_watch} elapsed={elapsed:.1f}s inserted={total}", flush=True)

    print(f"[ingest_pm] done markets={n_watch} inserted={total} elapsed={time.time()-started_at:.1f}s", flush=True)
    return total


# =========================
# ALERT DEDUPE
# =========================
def can_alert_flow(con: sqlite3.Connection, cid: str, now_ts: int, abs_net: float) -> bool:
    row = con.execute(
        "SELECT last_alert_ts, last_abs_net FROM flow_alerts WHERE condition_id=?",
        (cid,),
    ).fetchone()
    if not row:
        return True
    last_ts = int(row[0] or 0)
    last_abs = float(row[1] or 0.0)
    if now_ts - last_ts >= ALERT_COOLDOWN_MIN * 60:
        return True
    if abs_net >= UPSIZE_FACTOR * max(last_abs, 1.0):
        return True
    return False


def mark_flow(con: sqlite3.Connection, cid: str, ts: int, abs_net: float, px: float) -> None:
    con.execute(
        """
        INSERT INTO flow_alerts(condition_id, last_alert_ts, last_abs_net, last_alert_price)
        VALUES(?,?,?,?)
        ON CONFLICT(condition_id) DO UPDATE SET
          last_alert_ts=excluded.last_alert_ts,
          last_abs_net=excluded.last_abs_net,
          last_alert_price=excluded.last_alert_price
        """,
        (cid, ts, float(abs_net), float(px)),
    )


def can_alert_whale(con: sqlite3.Connection, cid: str, now_ts: int, trade_ts: int, notional: float) -> bool:
    row = con.execute(
        "SELECT last_alert_ts, last_trade_ts, last_trade_notional FROM whale_alerts WHERE condition_id=?",
        (cid,),
    ).fetchone()
    if not row:
        return True
    last_ts = int(row[0] or 0)
    last_trade_ts = int(row[1] or 0)
    last_notional = float(row[2] or 0.0)
    if now_ts - last_ts >= ALERT_COOLDOWN_MIN * 60:
        return True
    if trade_ts > last_trade_ts and notional >= UPSIZE_FACTOR * max(last_notional, 1.0):
        return True
    return False


def mark_whale(con: sqlite3.Connection, cid: str, alert_ts: int, trade_ts: int, notional: float) -> None:
    con.execute(
        """
        INSERT INTO whale_alerts(condition_id, last_alert_ts, last_trade_ts, last_trade_notional)
        VALUES(?,?,?,?)
        ON CONFLICT(condition_id) DO UPDATE SET
          last_alert_ts=excluded.last_alert_ts,
          last_trade_ts=excluded.last_trade_ts,
          last_trade_notional=excluded.last_trade_notional
        """,
        (cid, int(alert_ts), int(trade_ts), float(notional)),
    )


def can_alert_whale_exit(con: sqlite3.Connection, cid: str, now_ts: int, trade_ts: int, notional: float) -> bool:
    row = con.execute(
        "SELECT last_alert_ts, last_trade_ts, last_trade_notional FROM whale_exit_alerts WHERE condition_id=?",
        (cid,),
    ).fetchone()
    if not row:
        return True
    last_ts = int(row[0] or 0)
    last_trade_ts = int(row[1] or 0)
    last_notional = float(row[2] or 0.0)

    if now_ts - last_ts >= ALERT_COOLDOWN_MIN * 60:
        return True
    if trade_ts > last_trade_ts and notional >= UPSIZE_FACTOR * max(last_notional, 1.0):
        return True
    return False


def mark_whale_exit(con: sqlite3.Connection, cid: str, alert_ts: int, trade_ts: int, notional: float) -> None:
    con.execute(
        """
        INSERT INTO whale_exit_alerts(condition_id, last_alert_ts, last_trade_ts, last_trade_notional)
        VALUES(?,?,?,?)
        ON CONFLICT(condition_id) DO UPDATE SET
          last_alert_ts=excluded.last_alert_ts,
          last_trade_ts=excluded.last_trade_ts,
          last_trade_notional=excluded.last_trade_notional
        """,
        (cid, int(alert_ts), int(trade_ts), float(notional)),
    )


# =========================
# DETECT
# =========================
def detect(con: sqlite3.Connection) -> None:
    con.row_factory = sqlite3.Row
    now = utc_now_ts()
    cutoff = now - FLOW_WINDOW_MIN * 60

    # Detect using trades in the window (market_state can lag / be missing).
    recent_cids = [
        r[0]
        for r in con.execute(
            "SELECT DISTINCT condition_id FROM trades WHERE source='PM' AND ts>=?",
            (cutoff,),
        ).fetchall()
    ]

    if not recent_cids:
        print(f"[{datetime.now().strftime('%H:%M:%S')}] no alerts", flush=True)
        return

    flow_hits: List[Tuple[float, str]] = []
    whale_hits: List[Tuple[float, str]] = []

    for cid in recent_cids:
        rows = con.execute(
            """
            SELECT ts, outcome, side, size, notional_usd, price, tx_hash, slug, event_slug, title
            FROM trades
            WHERE source='PM' AND condition_id=? AND ts>=?
            """,
            (cid, cutoff),
        ).fetchall()

        if not rows:
            continue

        # IMPORTANT: best_exit is PER market (cid)
        best_exit = None  # (notional, trade_ts, outcome)

        # Title + slugs: prefer what's in the window
        title = ""
        market_slug = ""
        event_slug = ""
        for r in rows:
            if not title:
                title = (r["title"] or "").strip()
            if not market_slug:
                market_slug = (r["slug"] or "").strip()
            if not event_slug:
                event_slug = (r["event_slug"] or "").strip()
            if title and market_slug and event_slug:
                break
        if not title:
            title = cid

        # YES prob: prefer market_state last_price, else last trade's stored yes_prob
        ms_row = con.execute(
            "SELECT last_price, title, slug, event_slug FROM market_state WHERE source='PM' AND condition_id=?",
            (cid,),
        ).fetchone()

        yes_prob = 0.0
        if ms_row:
            try:
                yes_prob = float(ms_row[0] or 0.0)
            except Exception:
                yes_prob = 0.0
            if not market_slug:
                market_slug = (ms_row[2] or "").strip()
            if not event_slug:
                event_slug = (ms_row[3] or "").strip()
            if not title:
                title = (ms_row[1] or "").strip()

        if yes_prob <= 0.0:
            try:
                yes_prob = float(rows[0]["price"] or 0.0)
            except Exception:
                yes_prob = 0.0

        net = 0.0
        best = None  # (notional, trade_ts, direction, yes_prob_trade)

        for r in rows:
            notional = float(r["notional_usd"] or 0.0)
            direction = trade_direction(r["outcome"], r["side"])
            side = (r["side"] or "").upper()
            outcome = (r["outcome"] or "").upper()

            # FLOW net calc (FIXED indentation)
            net += notional if direction == "YES" else -notional

            # track biggest SELL for exit alert
            if side == "SELL":
                if best_exit is None or notional > best_exit[0]:
                    best_exit = (notional, int(r["ts"] or 0), outcome)

            # track biggest trade for whale alert
            if best is None or notional > best[0]:
                best = (
                    notional,
                    int(r["ts"] or 0),
                    direction,
                    float(r["price"] or yes_prob),
                )

        abs_net = abs(net)
        velocity = abs_net / FLOW_WINDOW_MIN if FLOW_WINDOW_MIN > 0 else 0.0
        flow_dir = "YES" if net > 0 else "NO"

        flow_eligible = abs_net >= FLOW_NET_MIN and velocity >= FLOW_VEL_MIN and can_alert_flow(con, cid, now, abs_net)
        whale_eligible = False
        if best and best[0] >= WHALE_MIN:
            notional, tts, _tdir, _tpx = best
            whale_eligible = can_alert_whale(con, cid, now, tts, notional)

        # Whale has priority. If both are eligible in this cycle, only send whale.
        if whale_eligible and best:
            notional, tts, tdir, tpx = best
            dump_rows_debug("WHALE CONTEXT", cid, title, rows, limit=5)

            text = format_whale_post(
                amount=notional,
                direction=tdir,
                title=title,
                source="PM",
                yes_prob=tpx if tpx > 0 else yes_prob,
                event_slug=event_slug or None,
                market_slug=market_slug or None,
            )

            inserted = PUBLISHER.publish(con, kind="WHALE", text=text)
            if inserted:
                con.commit()

            whale_hits.append((notional, text))
            mark_whale(con, cid, now, tts, notional)
        elif flow_eligible:
            dump_rows_debug("FLOW WINDOW", cid, title, rows, limit=8)

            text = format_flow_post(
                direction=flow_dir,
                title=title,
                source="PM",
                window_min=FLOW_WINDOW_MIN,
                event_slug=event_slug or None,
                market_slug=market_slug or None,
            )

            inserted = PUBLISHER.publish(con, kind="FLOW", text=text)
            if inserted:
                con.commit()

            flow_hits.append((abs_net, text))
            mark_flow(con, cid, now, abs_net, yes_prob)

        # WHALE EXIT trigger (SELL >= $100k)
        if best_exit and best_exit[0] >= WHALE_EXIT_MIN:
            exit_notional, exit_ts, exit_outcome = best_exit
            if can_alert_whale_exit(con, cid, now, exit_ts, exit_notional):
                dump_rows_debug("WHALE EXIT CONTEXT", cid, title, rows, limit=5)

                text = format_whale_exit_post(
                    amount=exit_notional,
                    outcome=exit_outcome,
                    title=title,
                    source="PM",
                    event_slug=event_slug or None,
                    market_slug=market_slug or None,
                )

                inserted = PUBLISHER.publish(con, kind="EXIT", text=text)
                if inserted:
                    con.commit()

                whale_hits.append((exit_notional, text))
                mark_whale_exit(con, cid, now, exit_ts, exit_notional)

    con.commit()

    if not flow_hits and not whale_hits:
        print(f"[{datetime.now().strftime('%H:%M:%S')}] no alerts", flush=True)
        return

    print("\n" + "=" * 110, flush=True)
    print(f"[{datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S')}] ALERTS (window={FLOW_WINDOW_MIN}m)", flush=True)

    whale_hits.sort(key=lambda x: x[0], reverse=True)
    flow_hits.sort(key=lambda x: x[0], reverse=True)

    for _, text in whale_hits[:3]:
        print("", flush=True)
        print(text, flush=True)

    for _, text in flow_hits[:3]:
        print("", flush=True)
        print(text, flush=True)


# =========================
# MAIN
# =========================
def main() -> None:
    con = connect(DB_PATH)

    pm = fetch_pm_watchlist()
    print(f"Watchlist size: pm={len(pm)}", flush=True)

    loop_i = 0
    while True:
        loop_i += 1

        if loop_i % PM_REFRESH_LOOPS == 0:
            pm = fetch_pm_watchlist()
            print(f"Watchlist size: pm={len(pm)}", flush=True)

        ok, new_pm, err = safe_db(con, "ingest_pm", ingest_pm, con, pm)
        if not ok:
            print(err, flush=True)
            new_pm = 0

        print(f"[{datetime.now().strftime('%H:%M:%S')}] ingested new trades: pm={int(new_pm)}", flush=True)
        print(f"[{datetime.now().strftime('%H:%M:%S')}] realtime alerts disabled (daily movers mode)", flush=True)

        time.sleep(SLEEP_SEC)


if __name__ == "__main__":
    main()
