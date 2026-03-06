from __future__ import annotations

import argparse
import json
import sqlite3
from datetime import datetime
from typing import Any, Dict, Optional

from storage import connect
from story_builder import (
    DEFAULT_EXIT_MIN,
    DEFAULT_LOOKBACK_DAYS,
    build_stories_for_day,
    local_day_bounds,
    refresh_resolution_rows,
)


def _fmt_ts(ts: Optional[int]) -> str:
    if not ts:
        return "n/a"
    return datetime.fromtimestamp(int(ts)).strftime("%Y-%m-%d %H:%M:%S")


def _top_story(con: sqlite3.Connection, story_date: str) -> Optional[sqlite3.Row]:
    return con.execute(
        """
        SELECT *
        FROM daily_bet_stories
        WHERE story_date=?
          AND source='PM'
        ORDER BY entry_notional_usd DESC
        LIMIT 1
        """,
        (story_date,),
    ).fetchone()


def _top_story_by_result(
    con: sqlite3.Connection,
    story_date: str,
    result_label: str,
    min_notional: float,
) -> Optional[sqlite3.Row]:
    return con.execute(
        """
        SELECT *
        FROM daily_bet_stories
        WHERE story_date=?
          AND source='PM'
          AND result_label=?
          AND entry_notional_usd>=?
        ORDER BY entry_notional_usd DESC
        LIMIT 1
        """,
        (story_date, result_label, float(min_notional)),
    ).fetchone()


def _print_story(row: sqlite3.Row) -> None:
    print(f"Date: {row['story_date']}")
    print(f"Market: [{row['source']}] {row['title']}")
    if row["market_url"]:
        print(f"URL: {row['market_url']}")
    print(f"Amount bet: ${float(row['entry_notional_usd']):,.0f}")
    print(
        f"Entry: {_fmt_ts(row['entry_ts'])} | direction={row['entry_direction']} "
        f"| yes_price={float(row['entry_yes_price']):.3f}"
    )
    print(
        f"Path: initial_move={row['initial_move']} "
        f"| peak_yes={float(row['peak_yes_price']):.3f} "
        f"| trough_yes={float(row['trough_yes_price']):.3f}"
    )
    print(
        f"End: state={row['terminal_state']} | result={row['result_label']} "
        f"| winning_outcome={(row['winning_outcome'] or 'n/a')}"
    )
    if row["exit_ts"]:
        print(
            f"Exit: {_fmt_ts(row['exit_ts'])} | exit_notional=${float(row['exit_notional_usd']):,.0f}"
        )
    print(f"Summary: {row['summary']}")
    print()
    print("TikTok script seed:")
    print(
        f"\"Biggest bet from {row['story_date']}: ${float(row['entry_notional_usd']):,.0f} on "
        f"{row['title']}. It moved {str(row['initial_move']).lower()} after entry and ended as "
        f"{str(row['result_label']).lower()} ({str(row['terminal_state']).lower()}).\""
    )


def _row_to_dict(row: sqlite3.Row) -> Dict[str, Any]:
    return {k: row[k] for k in row.keys()}


def main() -> None:
    ap = argparse.ArgumentParser(description="Daily top bet report for TikTok workflow.")
    ap.add_argument("--db", default="detector.db")
    ap.add_argument("--date", default=None, help="YYYY-MM-DD (default: yesterday local time)")
    ap.add_argument("--skip-refresh", action="store_true", help="Use existing market_resolution rows only")
    ap.add_argument("--lookback-days", type=int, default=DEFAULT_LOOKBACK_DAYS)
    ap.add_argument("--whale-exit-min", type=float, default=DEFAULT_EXIT_MIN)
    ap.add_argument(
        "--big-result-min",
        type=float,
        default=25_000.0,
        help="Minimum entry size to consider for biggest WIN/LOSS picks",
    )
    ap.add_argument("--json-out", default="", help="Optional output JSON file path")
    args = ap.parse_args()

    story_date, start_ts, end_ts = local_day_bounds(args.date)
    con = connect(args.db)
    con.row_factory = sqlite3.Row

    if not args.skip_refresh:
        ok_count, err_count = refresh_resolution_rows(con, end_ts=end_ts, lookback_days=args.lookback_days)
        print(f"Resolution refresh: ok={ok_count} err={err_count}")

    built = build_stories_for_day(
        con=con,
        story_date=story_date,
        start_ts=start_ts,
        end_ts=end_ts,
        whale_exit_min=float(args.whale_exit_min),
    )
    print(f"Stories built/updated: {built}")

    row = _top_story(con, story_date=story_date)
    if not row:
        print(f"No Polymarket story found for {story_date}")
        return

    _print_story(row)

    big_win = _top_story_by_result(
        con=con,
        story_date=story_date,
        result_label="WIN",
        min_notional=float(args.big_result_min),
    )
    big_loss = _top_story_by_result(
        con=con,
        story_date=story_date,
        result_label="LOSS",
        min_notional=float(args.big_result_min),
    )

    print()
    print(f"Big result threshold: ${float(args.big_result_min):,.0f}")
    if big_win:
        print(f"Biggest WIN: ${float(big_win['entry_notional_usd']):,.0f} | [{big_win['source']}] {big_win['title']}")
    else:
        print("Biggest WIN: none at/above threshold")
    if big_loss:
        print(f"Biggest LOSS: ${float(big_loss['entry_notional_usd']):,.0f} | [{big_loss['source']}] {big_loss['title']}")
    else:
        print("Biggest LOSS: none at/above threshold")

    if args.json_out.strip():
        payload: Dict[str, Any] = {
            "top_story": _row_to_dict(row),
            "biggest_win": _row_to_dict(big_win) if big_win else None,
            "biggest_loss": _row_to_dict(big_loss) if big_loss else None,
            "big_result_min": float(args.big_result_min),
        }
        with open(args.json_out, "w", encoding="utf-8") as f:
            json.dump(payload, f, indent=2)
        print(f"Saved JSON: {args.json_out}")


if __name__ == "__main__":
    main()
