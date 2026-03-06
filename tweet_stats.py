from __future__ import annotations

import argparse
import sqlite3
import time
from collections import defaultdict

DB_PATH = "detector.db"


def classify_kind(kind: str) -> tuple[str, str]:
    k = (kind or "").upper().strip()
    if k.startswith("KALSHI_"):
        source = "kal"
        base = k.replace("KALSHI_", "", 1)
    else:
        source = "poly"
        base = k

    if base == "WHALE":
        alert_type = "whale"
    elif base == "EXIT":
        alert_type = "whale cash"
    else:
        alert_type = "flow"
    return source, alert_type


def main() -> None:
    parser = argparse.ArgumentParser(description="Tweet count report by source/type")
    parser.add_argument("--db", default=DB_PATH, help="Path to SQLite DB")
    parser.add_argument("--hours", type=int, default=24, help="Lookback window in hours")
    parser.add_argument(
        "--include-pending",
        action="store_true",
        help="Include queued-but-not-yet-posted rows",
    )
    args = parser.parse_args()

    cutoff = int(time.time()) - max(1, args.hours) * 3600
    con = sqlite3.connect(args.db, timeout=30)
    con.row_factory = sqlite3.Row
    con.execute("PRAGMA busy_timeout=30000;")

    where_posted = "" if args.include_pending else "AND external_id IS NOT NULL"
    rows = con.execute(
        f"""
        SELECT kind, COUNT(*) AS n
        FROM outbox_posts
        WHERE destination='X' AND created_ts>=? {where_posted}
        GROUP BY kind
        ORDER BY kind
        """,
        (cutoff,),
    ).fetchall()

    agg: dict[str, dict[str, int]] = defaultdict(lambda: defaultdict(int))
    for r in rows:
        source, alert_type = classify_kind(str(r["kind"]))
        agg[source][alert_type] += int(r["n"] or 0)

    print(f"X tweet counts for last {args.hours}h (from {args.db})")
    print("")
    print("source  flow  whale  whale_cash  total")
    for source in ("poly", "kal"):
        flow = agg[source]["flow"]
        whale = agg[source]["whale"]
        whale_cash = agg[source]["whale cash"]
        total = flow + whale + whale_cash
        print(f"{source:<6} {flow:>4} {whale:>6} {whale_cash:>11} {total:>6}")

    print("")
    grand_flow = agg["poly"]["flow"] + agg["kal"]["flow"]
    grand_whale = agg["poly"]["whale"] + agg["kal"]["whale"]
    grand_cash = agg["poly"]["whale cash"] + agg["kal"]["whale cash"]
    grand_total = grand_flow + grand_whale + grand_cash
    print(f"TOTAL  {grand_flow:>4} {grand_whale:>6} {grand_cash:>11} {grand_total:>6}")


if __name__ == "__main__":
    main()

