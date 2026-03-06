# kalshi_run_loop.py
from __future__ import annotations

import json
import sqlite3
import threading
import time
from datetime import datetime, timezone
from typing import Any, Dict, Optional, Tuple

from publishers import OutboxPublisher
from storage import connect, insert_trade
from kalshi import fetch_trades, fetch_market_metadata, extract_market_title, extract_market_url
import kalshi_formatters as kfmt

DB_PATH = "detector.db"

SLEEP_SEC = 60
FLOW_WINDOW_MIN = 15

FLOW_NET_MIN = 15_000.0
FLOW_VEL_MIN = 400.0

WHALE_MIN = 10_000.0
WHALE_EXIT_MIN = 20_000.0
ALERT_COOLDOWN_MIN = 120
UPSIZE_FACTOR = 2.0
TRADES_LIMIT = 2000
PUBLISHER = OutboxPublisher(destination="X")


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


def safe_with_timeout(label: str, timeout_sec: float, fn, *args, **kwargs) -> Tuple[bool, Any, str]:
    """
    Run fn in a daemon thread so DNS/socket stalls can't freeze the loop forever.
    """
    box: Dict[str, Any] = {}

    def _runner() -> None:
        try:
            box["ok"] = True
            box["value"] = fn(*args, **kwargs)
        except Exception as e:
            box["ok"] = False
            box["err"] = f"{label}: {repr(e)}"

    t = threading.Thread(target=_runner, daemon=True)
    t.start()
    t.join(timeout_sec)
    if t.is_alive():
        return False, None, f"{label}: TimeoutError('request exceeded {timeout_sec:.0f}s')"
    if not box.get("ok", False):
        return False, None, str(box.get("err") or f"{label}: RuntimeError('unknown error')")
    return True, box.get("value"), ""


def _kalshi_key(cid: str) -> str:
    return f"KALSHI:{cid}"


def can_alert_flow(con: sqlite3.Connection, cid: str, now_ts: int, abs_net: float) -> bool:
    row = con.execute(
        "SELECT last_alert_ts, last_abs_net FROM flow_alerts WHERE condition_id=?",
        (_kalshi_key(cid),),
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
        (_kalshi_key(cid), int(ts), float(abs_net), float(px)),
    )


def can_alert_whale(con: sqlite3.Connection, cid: str, now_ts: int, trade_ts: int, notional: float) -> bool:
    row = con.execute(
        "SELECT last_alert_ts, last_trade_ts, last_trade_notional FROM whale_alerts WHERE condition_id=?",
        (_kalshi_key(cid),),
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
        (_kalshi_key(cid), int(alert_ts), int(trade_ts), float(notional)),
    )


def can_alert_whale_exit(con: sqlite3.Connection, cid: str, now_ts: int, trade_ts: int, notional: float) -> bool:
    row = con.execute(
        "SELECT last_alert_ts, last_trade_ts, last_trade_notional FROM whale_exit_alerts WHERE condition_id=?",
        (_kalshi_key(cid),),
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
        (_kalshi_key(cid), int(alert_ts), int(trade_ts), float(notional)),
    )


def parse_created_time_to_ts(s: str) -> Optional[int]:
    """
    Kalshi created_time looks like: 2026-02-23T19:58:31.031954Z
    """
    try:
        ss = (s or "").strip()
        if not ss:
            return None
        if ss.endswith("Z"):
            ss = ss[:-1] + "+00:00"
        dt = datetime.fromisoformat(ss)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return int(dt.timestamp())
    except Exception:
        return None


def _trade_direction_from_taker_side(taker_side: str) -> str:
    s = (taker_side or "").strip().lower()
    return "YES" if s == "yes" else "NO"


def _to_float(x: Any, default: float = 0.0) -> float:
    try:
        return float(x)
    except Exception:
        return default


def kalshi_trade_to_norm(t: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    ticker = (t.get("ticker") or "").strip()
    trade_id = (t.get("trade_id") or "").strip()
    created_time = (t.get("created_time") or "").strip()

    if not ticker or not trade_id or not created_time:
        return None

    ts = parse_created_time_to_ts(created_time)
    if not ts:
        return None

    direction = _trade_direction_from_taker_side(t.get("taker_side"))
    traded_px = _to_float(t.get("price"), 0.0)
    traded_px = max(0.0, min(1.0, traded_px))

    count = _to_float(t.get("count"), 0.0)
    if count <= 0:
        return None

    # store YES probability implied by this trade
    yes_prob = traded_px if direction == "YES" else (1.0 - traded_px)
    yes_prob = max(0.0, min(1.0, yes_prob))

    # NOTE: notional is approximate; we keep your earlier convention
    notional = float(count) * float(traded_px)

    return {
        "condition_id": ticker,          # Kalshi ticker lives here
        "ts": int(ts),
        "source": "KALSHI",
        "outcome": direction,            # YES/NO
        "side": "BUY",
        "size": float(count),
        "price": float(yes_prob),
        "notional_usd": float(notional),
        "tx_hash": f"kalshi:{trade_id}",
        "title": "",                     # we fill title during detect via metadata lookup
        "slug": ticker,
        "event_slug": "",
        "raw_json": json.dumps(t)[:5000],
    }


def ingest_kalshi(con: sqlite3.Connection) -> int:
    ok, js, err = safe_with_timeout("kalshi_trades", 25.0, fetch_trades, TRADES_LIMIT, None)
    if not ok or not js:
        if err:
            print(err, flush=True)
        return 0

    trades = js.get("trades") or []
    for attempt in range(8):
        try:
            total = 0
            for t in trades:
                norm = kalshi_trade_to_norm(t)
                if not norm:
                    continue
                if insert_trade(con, norm):
                    total += 1

            con.commit()
            return total
        except sqlite3.OperationalError as e:
            con.rollback()
            if attempt < 7 and _is_db_locked(e):
                time.sleep(0.5 + attempt * 0.5)
                continue
            raise

    return 0


def detect_and_queue(con: sqlite3.Connection, market_cache: Dict[str, Dict[str, str]]) -> Tuple[int, int, int]:
    # hard fail early if formatter functions are missing
    for fn in ("format_kalshi_flow_post", "format_kalshi_whale_post", "format_kalshi_whale_exit_post"):
        if not hasattr(kfmt, fn):
            raise RuntimeError(f"kalshi_formatters.py missing function: {fn}")

    con.row_factory = sqlite3.Row
    now = utc_now_ts()
    cutoff = now - FLOW_WINDOW_MIN * 60

    cids = [
        r[0]
        for r in con.execute(
            "SELECT DISTINCT condition_id FROM trades WHERE source='KALSHI' AND ts>=?",
            (cutoff,),
        ).fetchall()
    ]

    flow_q = 0
    whale_q = 0
    exit_q = 0

    for cid in cids:
        rows = con.execute(
            """
            SELECT ts, outcome, notional_usd, price
            FROM trades
            WHERE source='KALSHI' AND condition_id=? AND ts>=?
            """,
            (cid, cutoff),
        ).fetchall()
        if not rows:
            continue

        # Resolve metadata once per ticker
        cached = market_cache.get(cid, {})
        title = (cached.get("title") or "").strip()
        market_url = (cached.get("url") or "").strip()
        event_ticker = (cached.get("event_ticker") or "").strip()

        if not title or not market_url:
            ok, meta, _err = safe("kalshi_market", fetch_market_metadata, cid)
            if ok and isinstance(meta, dict):
                title = extract_market_title(meta, fallback=cid)
                market_url = extract_market_url(meta, ticker=cid)
                obj = meta.get("market") if isinstance(meta.get("market"), dict) else meta
                event_ticker = (obj.get("event_ticker") or obj.get("eventTicker") or "").strip()
            else:
                title = cid
                market_url = kfmt.kalshi_market_url(ticker=cid, fallback_title=cid)
            market_cache[cid] = {"title": title, "url": market_url, "event_ticker": event_ticker}

        net = 0.0
        best = None  # (notional, ts, direction, yes_prob_trade)
        best_exit = None  # (notional, ts, yes_prob_trade)

        for r in rows:
            notional = float(r["notional_usd"] or 0.0)
            direction = (r["outcome"] or "YES").upper()

            net += notional if direction == "YES" else -notional

            if best is None or notional > best[0]:
                best = (
                    notional,
                    int(r["ts"] or 0),
                    direction,
                    float(r["price"] or 0.0),
                )
            # EXIT proxy: large NO-side trade
            if direction == "NO":
                if best_exit is None or notional > best_exit[0]:
                    best_exit = (
                        notional,
                        int(r["ts"] or 0),
                        float(r["price"] or 0.0),
                    )

        abs_net = abs(net)
        velocity = abs_net / FLOW_WINDOW_MIN if FLOW_WINDOW_MIN > 0 else 0.0
        flow_dir = "YES" if net > 0 else "NO"

        flow_eligible = abs_net >= FLOW_NET_MIN and velocity >= FLOW_VEL_MIN and can_alert_flow(con, cid, now, abs_net)
        whale_eligible = False
        if best and best[0] >= WHALE_MIN:
            n, tts, _tdir, _tpx = best
            whale_eligible = can_alert_whale(con, cid, now, tts, n)
        exit_eligible = False
        if best_exit and best_exit[0] >= WHALE_EXIT_MIN:
            n, tts, _tpx = best_exit
            exit_eligible = can_alert_whale_exit(con, cid, now, tts, n)

        # Priority: EXIT > WHALE > FLOW
        if exit_eligible and best_exit:
            notional, tts, _tpx = best_exit
            text = kfmt.format_kalshi_whale_exit_post(
                amount=notional,
                title=title,
                ticker=cid,
                event_ticker=event_ticker,
                market_url=market_url,
            )
            if PUBLISHER.publish(con, kind="KALSHI_EXIT", text=text):
                con.commit()
                exit_q += 1
            mark_whale_exit(con, cid, now, tts, notional)
        elif whale_eligible and best:
            notional, tts, tdir, tpx = best
            text = kfmt.format_kalshi_whale_post(
                amount=notional,
                direction=tdir,
                title=title,
                yes_prob=tpx,
                ticker=cid,
                event_ticker=event_ticker,
                market_url=market_url,
            )
            if PUBLISHER.publish(con, kind="KALSHI_WHALE", text=text):
                con.commit()
                whale_q += 1
            mark_whale(con, cid, now, tts, notional)
        elif flow_eligible:
            text = kfmt.format_kalshi_flow_post(
                direction=flow_dir,
                title=title,
                window_min=FLOW_WINDOW_MIN,
                ticker=cid,
                event_ticker=event_ticker,
                market_url=market_url,
            )
            if PUBLISHER.publish(con, kind="KALSHI_FLOW", text=text):
                con.commit()
                flow_q += 1
            px = float(best[3] if best else 0.0)
            mark_flow(con, cid, now, abs_net, px)

    return flow_q, whale_q, exit_q


def main() -> None:
    con = connect(DB_PATH)
    print("[kalshi] starting…", flush=True)

    while True:
        ok, n, err = safe_db(con, "ingest_kalshi", ingest_kalshi, con)
        if not ok:
            print(err, flush=True)
            n = 0

        print(f"[{datetime.now().strftime('%H:%M:%S')}] ingested new trades: kalshi={int(n)}", flush=True)

        print(f"[{datetime.now().strftime('%H:%M:%S')}] realtime alerts disabled (daily movers mode)", flush=True)

        time.sleep(SLEEP_SEC)


if __name__ == "__main__":
    main()
