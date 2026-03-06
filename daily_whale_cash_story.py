from __future__ import annotations

import argparse
import sqlite3
from datetime import datetime, timedelta
from typing import Optional, Tuple

from storage import connect


DEFAULT_EXIT_MIN_PM = 25_000.0
DEFAULT_EXIT_MIN_KALSHI = 25_000.0


def trade_direction(outcome_yes_no: str, side_buy_sell: str) -> str:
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


def local_day_bounds(day_yyyy_mm_dd: Optional[str]) -> Tuple[str, int, int]:
    if day_yyyy_mm_dd:
        d = datetime.strptime(day_yyyy_mm_dd, "%Y-%m-%d").date()
    else:
        d = (datetime.now() - timedelta(days=1)).date()
    start = datetime(d.year, d.month, d.day)
    end = start + timedelta(days=1)
    return d.isoformat(), int(start.timestamp()), int(end.timestamp())


def fmt_ts(ts: Optional[int]) -> str:
    if not ts:
        return "n/a"
    return datetime.fromtimestamp(int(ts)).strftime("%Y-%m-%d %H:%M:%S")


def main() -> None:
    ap = argparse.ArgumentParser(description="Fast daily story: biggest whale-cash (exit) then trace backward.")
    ap.add_argument("--db", default="detector.db")
    ap.add_argument("--date", default=None, help="YYYY-MM-DD (default: yesterday local time)")
    ap.add_argument("--pm-exit-min", type=float, default=DEFAULT_EXIT_MIN_PM)
    ap.add_argument("--kalshi-exit-min", type=float, default=DEFAULT_EXIT_MIN_KALSHI)
    args = ap.parse_args()

    story_date, start_ts, end_ts = local_day_bounds(args.date)
    con = connect(args.db)
    con.row_factory = sqlite3.Row

    exit_row = con.execute(
        """
        WITH candidates AS (
            SELECT
                source, condition_id, ts, notional_usd, price, outcome, side, title, slug, event_slug, tx_hash
            FROM trades
            WHERE ts >= ? AND ts < ?
              AND (
                    (source='PM' AND side='SELL' AND notional_usd>=?)
                 OR (source='KALSHI' AND outcome='NO' AND notional_usd>=?)
              )
        )
        SELECT *
        FROM candidates
        ORDER BY notional_usd DESC, ts ASC
        LIMIT 1
        """,
        (start_ts, end_ts, float(args.pm_exit_min), float(args.kalshi_exit_min)),
    ).fetchone()

    if not exit_row:
        print(f"No whale-cash trade found for {story_date}")
        return

    source = str(exit_row["source"])
    cid = str(exit_row["condition_id"])
    exit_ts = int(exit_row["ts"])
    exit_notional = float(exit_row["notional_usd"])
    exit_yes = float(exit_row["price"] or 0.0)

    entry_row = con.execute(
        """
        SELECT ts, notional_usd, outcome, side, price, title
        FROM trades
        WHERE source=? AND condition_id=? AND ts<?
        ORDER BY notional_usd DESC, ts ASC
        LIMIT 1
        """,
        (source, cid, exit_ts),
    ).fetchone()

    if not entry_row:
        print(f"Found whale-cash exit for {story_date}, but no earlier entry trade in DB.")
        print(f"Market: [{source}] {cid}")
        print(f"Exit: {fmt_ts(exit_ts)} | ${exit_notional:,.0f}")
        return

    entry_ts = int(entry_row["ts"])
    entry_notional = float(entry_row["notional_usd"])
    entry_outcome = (entry_row["outcome"] or "").strip().upper()
    entry_side = (entry_row["side"] or "").strip().upper()
    entry_yes = float(entry_row["price"] or 0.0)
    direction = trade_direction(entry_outcome, entry_side)
    if source == "KALSHI":
        direction = entry_outcome if entry_outcome in {"YES", "NO"} else direction

    minmax = con.execute(
        """
        SELECT MIN(price), MAX(price)
        FROM trades
        WHERE source=? AND condition_id=? AND ts>=? AND ts<=?
        """,
        (source, cid, entry_ts, exit_ts),
    ).fetchone()
    trough_yes = float(minmax[0]) if minmax and minmax[0] is not None else entry_yes
    peak_yes = float(minmax[1]) if minmax and minmax[1] is not None else entry_yes

    next_row = con.execute(
        """
        SELECT price
        FROM trades
        WHERE source=? AND condition_id=? AND ts>?
        ORDER BY ts ASC
        LIMIT 1
        """,
        (source, cid, entry_ts),
    ).fetchone()
    next_yes = float(next_row["price"]) if next_row else entry_yes
    if abs(next_yes - entry_yes) < 0.002:
        initial_move = "FLAT"
    else:
        initial_move = "UP" if next_yes > entry_yes else "DOWN"

    res_row = con.execute(
        """
        SELECT winning_outcome, resolved_ts, status, market_url, title
        FROM market_resolution
        WHERE source=? AND condition_id=?
        """,
        (source, cid),
    ).fetchone()

    result_label = "UNKNOWN"
    terminal_state = "SOLD_EARLY"
    winning_outcome = None
    resolved_ts = None
    market_url = ""

    if res_row:
        winning_outcome = (res_row["winning_outcome"] or "").strip().upper() or None
        resolved_ts = int(res_row["resolved_ts"]) if res_row["resolved_ts"] is not None else None
        market_url = (res_row["market_url"] or "").strip()
        if winning_outcome in {"YES", "NO"}:
            result_label = "WIN" if direction == winning_outcome else "LOSS"
        if resolved_ts and resolved_ts <= exit_ts:
            terminal_state = "RESOLVED"

    title = (
        (exit_row["title"] or "").strip()
        or (entry_row["title"] or "").strip()
        or ((res_row["title"] or "").strip() if res_row else "")
        or cid
    )

    print(f"Date: {story_date}")
    print(f"Market: [{source}] {title}")
    if market_url:
        print(f"URL: {market_url}")
    print(f"Entry: {fmt_ts(entry_ts)} | ${entry_notional:,.0f} | direction={direction} | yes_price={entry_yes:.3f}")
    print(f"Path: initial_move={initial_move} | peak_yes={peak_yes:.3f} | trough_yes={trough_yes:.3f}")
    print(f"Whale cash: {fmt_ts(exit_ts)} | ${exit_notional:,.0f} | yes_price={exit_yes:.3f}")
    print(f"End: state={terminal_state} | result={result_label} | winning_outcome={(winning_outcome or 'n/a')}")
    if resolved_ts:
        print(f"Resolved at: {fmt_ts(resolved_ts)}")
    print()
    print("TikTok script seed:")
    print(
        f"\"Yesterday's biggest whale-cash story: ${entry_notional:,.0f} {direction} on {title}. "
        f"It moved {initial_move.lower()} after entry, then a ${exit_notional:,.0f} exit hit. "
        f"Final label: {result_label.lower()} ({terminal_state.lower()}).\""
    )


if __name__ == "__main__":
    main()
