from __future__ import annotations

import argparse
import json
import sqlite3
import time
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional, Tuple

from polymarket import fetch_market_metadata as fetch_pm_market_metadata
from storage import connect

try:
    from kalshi import (
        fetch_market_metadata as fetch_kalshi_market_metadata,
        extract_resolution_snapshot as extract_kalshi_resolution_snapshot,
    )
    KALSHI_IMPORT_ERR = ""
except Exception as e:  # pragma: no cover - depends on local env credentials
    fetch_kalshi_market_metadata = None  # type: ignore
    extract_kalshi_resolution_snapshot = None  # type: ignore
    KALSHI_IMPORT_ERR = repr(e)


PM_SOURCE = "PM"
KALSHI_SOURCE = "KALSHI"
DEFAULT_LOOKBACK_DAYS = 180
DEFAULT_EXIT_MIN = 25_000.0


def _to_ts(v: Any) -> Optional[int]:
    if v is None:
        return None
    if isinstance(v, (int, float)):
        iv = int(v)
        return iv if iv > 0 else None
    if isinstance(v, str):
        s = v.strip()
        if not s:
            return None
        if s.isdigit():
            iv = int(s)
            return iv if iv > 0 else None
        try:
            if s.endswith("Z"):
                s = s[:-1] + "+00:00"
            return int(datetime.fromisoformat(s).timestamp())
        except Exception:
            return None
    return None


def _yn(v: Any) -> Optional[str]:
    if v is None:
        return None
    s = str(v).strip().upper()
    if s in {"YES", "Y", "TRUE", "1"}:
        return "YES"
    if s in {"NO", "N", "FALSE", "0"}:
        return "NO"
    return None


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


def extract_pm_resolution_snapshot(meta: Dict[str, Any], fallback_cid: str) -> Dict[str, Any]:
    obj = meta.get("market") if isinstance(meta.get("market"), dict) else meta

    title = ""
    for k in ("title", "question", "name"):
        v = obj.get(k)
        if isinstance(v, str) and v.strip():
            title = v.strip()
            break
    if not title:
        title = fallback_cid

    slug = (obj.get("slug") or "").strip()
    event_slug = (obj.get("eventSlug") or obj.get("event_slug") or "").strip()
    market_url = ""
    for k in ("url", "marketUrl", "market_url"):
        v = obj.get(k)
        if isinstance(v, str) and v.strip():
            market_url = v.strip()
            break
    if not market_url and event_slug:
        market_url = f"https://polymarket.com/event/{event_slug}"
        if slug:
            market_url = f"{market_url}/{slug}"
    elif not market_url and slug:
        market_url = f"https://polymarket.com/event/{slug}"

    status = ""
    for k in ("status", "marketStatus", "state"):
        v = obj.get(k)
        if isinstance(v, str) and v.strip():
            status = v.strip().upper()
            break
    if not status:
        if obj.get("resolved") is True:
            status = "RESOLVED"
        elif obj.get("closed") is True or obj.get("active") is False:
            status = "CLOSED"
        else:
            status = "OPEN"

    closes_at_ts = None
    for k in (
        "endDate",
        "end_date_iso",
        "closeTime",
        "close_time",
        "closesAt",
        "closes_at",
    ):
        ts = _to_ts(obj.get(k))
        if ts:
            closes_at_ts = ts
            break

    resolved_ts = None
    for k in ("resolvedAt", "resolved_at", "resolutionDate", "resolution_date", "finalizedAt", "finalized_at"):
        ts = _to_ts(obj.get(k))
        if ts:
            resolved_ts = ts
            break

    winning_outcome = None
    for k in ("winningOutcome", "winning_outcome", "outcome", "result", "winner", "resolvedOutcome"):
        y = _yn(obj.get(k))
        if y:
            winning_outcome = y
            break

    final_yes_price = None
    for k in ("finalYesPrice", "final_yes_price", "settlement_yes_price"):
        v = obj.get(k)
        if v is None:
            continue
        try:
            final_yes_price = float(v)
            break
        except Exception:
            continue

    if final_yes_price is None and winning_outcome == "YES":
        final_yes_price = 1.0
    elif final_yes_price is None and winning_outcome == "NO":
        final_yes_price = 0.0

    if resolved_ts is None and winning_outcome in {"YES", "NO"}:
        resolved_ts = closes_at_ts

    return {
        "title": title,
        "market_url": market_url,
        "status": status,
        "closes_at_ts": closes_at_ts,
        "resolves_at_ts": resolved_ts,
        "resolved_ts": resolved_ts,
        "winning_outcome": winning_outcome,
        "final_yes_price": final_yes_price,
    }


def get_candidates(con: sqlite3.Connection, end_ts: int, lookback_days: int) -> List[Tuple[str, str]]:
    start_ts = end_ts - max(1, lookback_days) * 86400
    rows = con.execute(
        """
        SELECT DISTINCT source, condition_id
        FROM trades
        WHERE ts >= ? AND ts < ? AND source IN ('PM', 'KALSHI')
        """,
        (start_ts, end_ts),
    ).fetchall()
    return [(str(r[0]), str(r[1])) for r in rows]


def upsert_resolution(
    con: sqlite3.Connection,
    source: str,
    condition_id: str,
    snap: Dict[str, Any],
    raw_json: Dict[str, Any],
) -> None:
    now = int(time.time())
    con.execute(
        """
        INSERT INTO market_resolution(
            source, condition_id, title, market_url, status,
            closes_at_ts, resolves_at_ts, resolved_ts, winning_outcome, final_yes_price,
            raw_json, updated_at
        )
        VALUES(?,?,?,?,?,?,?,?,?,?,?,?)
        ON CONFLICT(source, condition_id) DO UPDATE SET
            title=excluded.title,
            market_url=excluded.market_url,
            status=excluded.status,
            closes_at_ts=excluded.closes_at_ts,
            resolves_at_ts=excluded.resolves_at_ts,
            resolved_ts=excluded.resolved_ts,
            winning_outcome=excluded.winning_outcome,
            final_yes_price=excluded.final_yes_price,
            raw_json=excluded.raw_json,
            updated_at=excluded.updated_at
        """,
        (
            source,
            condition_id,
            (snap.get("title") or "").strip(),
            (snap.get("market_url") or "").strip(),
            (snap.get("status") or "").strip(),
            snap.get("closes_at_ts"),
            snap.get("resolves_at_ts"),
            snap.get("resolved_ts"),
            (snap.get("winning_outcome") or "").strip() or None,
            snap.get("final_yes_price"),
            json.dumps(raw_json)[:5000],
            now,
        ),
    )


def refresh_resolution_rows(con: sqlite3.Connection, end_ts: int, lookback_days: int) -> Tuple[int, int]:
    markets = get_candidates(con, end_ts=end_ts, lookback_days=lookback_days)
    total = len(markets)
    ok_count = 0
    err_count = 0
    progress_every = 25

    print(f"Refreshing market resolution for {total} markets...", flush=True)

    for i, (source, cid) in enumerate(markets, start=1):
        try:
            if source == PM_SOURCE:
                meta = fetch_pm_market_metadata(cid)
                snap = extract_pm_resolution_snapshot(meta, fallback_cid=cid)
            elif source == KALSHI_SOURCE:
                if not fetch_kalshi_market_metadata or not extract_kalshi_resolution_snapshot:
                    raise RuntimeError(f"kalshi unavailable: {KALSHI_IMPORT_ERR}")
                meta = fetch_kalshi_market_metadata(cid)
                snap = extract_kalshi_resolution_snapshot(meta, fallback_ticker=cid)
            else:
                continue

            upsert_resolution(con, source=source, condition_id=cid, snap=snap, raw_json=meta)
            ok_count += 1
        except Exception:
            err_count += 1
            continue
        finally:
            if i % progress_every == 0 or i == total:
                print(
                    f"Refresh progress: {i}/{total} (ok={ok_count} err={err_count})",
                    flush=True,
                )

    con.commit()
    print(f"Refresh complete: {total}/{total} (ok={ok_count} err={err_count})", flush=True)
    return ok_count, err_count


def _result_from_prices(direction: str, entry_yes: float, exit_yes: Optional[float]) -> str:
    if exit_yes is None:
        return "UNKNOWN"
    if abs(exit_yes - entry_yes) < 0.0001:
        return "UNKNOWN"
    if direction == "YES":
        return "WIN" if exit_yes > entry_yes else "LOSS"
    return "WIN" if exit_yes < entry_yes else "LOSS"


def _initial_move(entry_yes: float, next_yes: Optional[float]) -> str:
    if next_yes is None:
        return "UNKNOWN"
    if abs(next_yes - entry_yes) < 0.002:
        return "FLAT"
    return "UP" if next_yes > entry_yes else "DOWN"


def build_story_for_market(
    con: sqlite3.Connection,
    story_date: str,
    source: str,
    condition_id: str,
    terminal_ts: int,
    resolved_ts: Optional[int],
    winning_outcome: Optional[str],
    final_yes_price: Optional[float],
    status: str,
    title: str,
    market_url: str,
    whale_exit_min: float,
) -> Optional[Dict[str, Any]]:
    entry = con.execute(
        """
        SELECT ts, outcome, side, price, notional_usd, title
        FROM trades
        WHERE source=? AND condition_id=? AND ts<=?
        ORDER BY notional_usd DESC, ts ASC
        LIMIT 1
        """,
        (source, condition_id, terminal_ts),
    ).fetchone()
    if not entry:
        return None

    entry_ts = int(entry["ts"])
    entry_outcome = (entry["outcome"] or "").strip().upper()
    entry_side = (entry["side"] or "").strip().upper()
    entry_yes = float(entry["price"] or 0.0)
    entry_notional = float(entry["notional_usd"] or 0.0)
    entry_direction = trade_direction(entry_outcome, entry_side)
    if source == KALSHI_SOURCE:
        entry_direction = entry_outcome if entry_outcome in {"YES", "NO"} else entry_direction

    rows = con.execute(
        """
        SELECT ts, price
        FROM trades
        WHERE source=? AND condition_id=? AND ts>=? AND ts<=?
        ORDER BY ts ASC
        """,
        (source, condition_id, entry_ts, terminal_ts),
    ).fetchall()
    prices = [float(r["price"]) for r in rows]
    next_yes = None
    for r in rows:
        if int(r["ts"]) > entry_ts:
            next_yes = float(r["price"])
            break

    peak_yes = max(prices) if prices else entry_yes
    trough_yes = min(prices) if prices else entry_yes
    initial_move = _initial_move(entry_yes, next_yes)

    if source == PM_SOURCE:
        exit_row = con.execute(
            """
            SELECT ts, notional_usd, price
            FROM trades
            WHERE source=? AND condition_id=? AND ts>? AND ts<=?
              AND side='SELL' AND notional_usd>=?
            ORDER BY notional_usd DESC, ts ASC
            LIMIT 1
            """,
            (source, condition_id, entry_ts, terminal_ts, whale_exit_min),
        ).fetchone()
    else:
        exit_row = con.execute(
            """
            SELECT ts, notional_usd, price
            FROM trades
            WHERE source=? AND condition_id=? AND ts>? AND ts<=?
              AND outcome='NO' AND notional_usd>=?
            ORDER BY notional_usd DESC, ts ASC
            LIMIT 1
            """,
            (source, condition_id, entry_ts, terminal_ts, whale_exit_min),
        ).fetchone()

    exit_ts = int(exit_row["ts"]) if exit_row else None
    exit_notional = float(exit_row["notional_usd"]) if exit_row else None
    exit_yes = float(exit_row["price"]) if exit_row else None

    result_label = "UNKNOWN"
    if winning_outcome in {"YES", "NO"}:
        result_label = "WIN" if entry_direction == winning_outcome else "LOSS"
    elif final_yes_price is not None:
        result_label = _result_from_prices(entry_direction, entry_yes, float(final_yes_price))

    terminal_state = "OPEN"
    if resolved_ts and resolved_ts <= terminal_ts:
        terminal_state = "RESOLVED"
    elif status in {"CLOSED", "FINALIZED", "EXPIRED"}:
        terminal_state = "CLOSED_UNRESOLVED"

    if exit_ts and (resolved_ts is None or exit_ts < resolved_ts):
        terminal_state = "SOLD_EARLY"
        if result_label == "UNKNOWN":
            result_label = _result_from_prices(entry_direction, entry_yes, exit_yes)

    story_title = (title or "").strip() or (entry["title"] or "").strip() or condition_id
    result_text = result_label.lower()
    summary = (
        f"${entry_notional:,.0f} {entry_direction} bet; initial move {initial_move.lower()}; "
        f"terminal state {terminal_state.lower()}; result {result_text}."
    )

    return {
        "story_date": story_date,
        "source": source,
        "condition_id": condition_id,
        "title": story_title,
        "market_url": market_url or "",
        "entry_ts": entry_ts,
        "entry_notional_usd": entry_notional,
        "entry_outcome": entry_outcome,
        "entry_side": entry_side,
        "entry_yes_price": entry_yes,
        "entry_direction": entry_direction,
        "initial_move": initial_move,
        "peak_yes_price": peak_yes,
        "trough_yes_price": trough_yes,
        "exit_ts": exit_ts,
        "exit_notional_usd": exit_notional,
        "terminal_ts": terminal_ts,
        "terminal_state": terminal_state,
        "result_label": result_label,
        "winning_outcome": winning_outcome,
        "summary": summary,
    }


def upsert_story(con: sqlite3.Connection, story: Dict[str, Any]) -> None:
    now = int(time.time())
    con.execute(
        """
        INSERT INTO daily_bet_stories(
            story_date, source, condition_id, title, market_url,
            entry_ts, entry_notional_usd, entry_outcome, entry_side, entry_yes_price, entry_direction,
            initial_move, peak_yes_price, trough_yes_price,
            exit_ts, exit_notional_usd, terminal_ts, terminal_state, result_label, winning_outcome,
            summary, created_at, updated_at
        )
        VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
        ON CONFLICT(story_date, source, condition_id) DO UPDATE SET
            title=excluded.title,
            market_url=excluded.market_url,
            entry_ts=excluded.entry_ts,
            entry_notional_usd=excluded.entry_notional_usd,
            entry_outcome=excluded.entry_outcome,
            entry_side=excluded.entry_side,
            entry_yes_price=excluded.entry_yes_price,
            entry_direction=excluded.entry_direction,
            initial_move=excluded.initial_move,
            peak_yes_price=excluded.peak_yes_price,
            trough_yes_price=excluded.trough_yes_price,
            exit_ts=excluded.exit_ts,
            exit_notional_usd=excluded.exit_notional_usd,
            terminal_ts=excluded.terminal_ts,
            terminal_state=excluded.terminal_state,
            result_label=excluded.result_label,
            winning_outcome=excluded.winning_outcome,
            summary=excluded.summary,
            updated_at=excluded.updated_at
        """,
        (
            story["story_date"],
            story["source"],
            story["condition_id"],
            story["title"],
            story["market_url"],
            story["entry_ts"],
            story["entry_notional_usd"],
            story["entry_outcome"],
            story["entry_side"],
            story["entry_yes_price"],
            story["entry_direction"],
            story["initial_move"],
            story["peak_yes_price"],
            story["trough_yes_price"],
            story["exit_ts"],
            story["exit_notional_usd"],
            story["terminal_ts"],
            story["terminal_state"],
            story["result_label"],
            story["winning_outcome"],
            story["summary"],
            now,
            now,
        ),
    )


def build_stories_for_day(
    con: sqlite3.Connection,
    story_date: str,
    start_ts: int,
    end_ts: int,
    whale_exit_min: float,
) -> int:
    rows = con.execute(
        """
        SELECT source, condition_id, title, market_url, status,
               closes_at_ts, resolved_ts, winning_outcome, final_yes_price
        FROM market_resolution
        WHERE (resolved_ts >= ? AND resolved_ts < ?)
           OR (resolved_ts IS NULL AND closes_at_ts >= ? AND closes_at_ts < ?)
        """,
        (start_ts, end_ts, start_ts, end_ts),
    ).fetchall()

    built = 0
    for r in rows:
        resolved_ts = int(r["resolved_ts"]) if r["resolved_ts"] is not None else None
        closes_at_ts = int(r["closes_at_ts"]) if r["closes_at_ts"] is not None else None
        terminal_ts = resolved_ts or closes_at_ts
        if not terminal_ts:
            continue

        winning_outcome = _yn(r["winning_outcome"])
        final_yes_price = float(r["final_yes_price"]) if r["final_yes_price"] is not None else None

        story = build_story_for_market(
            con=con,
            story_date=story_date,
            source=str(r["source"]),
            condition_id=str(r["condition_id"]),
            terminal_ts=int(terminal_ts),
            resolved_ts=resolved_ts,
            winning_outcome=winning_outcome,
            final_yes_price=final_yes_price,
            status=(r["status"] or "").strip().upper(),
            title=(r["title"] or "").strip(),
            market_url=(r["market_url"] or "").strip(),
            whale_exit_min=whale_exit_min,
        )
        if not story:
            continue

        upsert_story(con, story)
        built += 1

    con.commit()
    return built


def print_top_stories(con: sqlite3.Connection, story_date: str, top_n: int) -> None:
    rows = con.execute(
        """
        SELECT source, condition_id, title, market_url,
               entry_notional_usd, entry_direction, initial_move,
               terminal_state, result_label, winning_outcome, summary
        FROM daily_bet_stories
        WHERE story_date=?
        ORDER BY entry_notional_usd DESC
        LIMIT ?
        """,
        (story_date, top_n),
    ).fetchall()

    if not rows:
        print(f"No stories found for {story_date}")
        return

    print(f"Stories for {story_date} (top {len(rows)} by entry_notional_usd):")
    for i, r in enumerate(rows, start=1):
        print(
            f"{i}. [{r['source']}] ${float(r['entry_notional_usd']):,.0f} "
            f"{r['entry_direction']} | {r['terminal_state']} | {r['result_label']} "
            f"| {r['title']}"
        )
        if r["market_url"]:
            print(f"   {r['market_url']}")
        print(f"   {r['summary']}")


def main() -> None:
    ap = argparse.ArgumentParser(description="Build daily bet stories for TikTok-style recap content.")
    ap.add_argument("--db", default="detector.db", help="Path to sqlite DB (default: detector.db)")
    ap.add_argument("--date", default=None, help="Local day as YYYY-MM-DD (default: yesterday)")
    ap.add_argument("--lookback-days", type=int, default=DEFAULT_LOOKBACK_DAYS)
    ap.add_argument("--whale-exit-min", type=float, default=DEFAULT_EXIT_MIN)
    ap.add_argument("--skip-refresh", action="store_true", help="Skip source API resolution refresh")
    ap.add_argument("--top", type=int, default=10, help="Print top N stories by entry size")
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
    print(f"Built/updated stories: {built}")
    print_top_stories(con, story_date=story_date, top_n=max(1, int(args.top)))


if __name__ == "__main__":
    main()
