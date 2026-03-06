from __future__ import annotations

import json
import sqlite3
import time
from dataclasses import dataclass
from datetime import date, datetime, time as dtime, timedelta, timezone
from typing import Dict, List
from zoneinfo import ZoneInfo

from formatters import polymarket_market_url
from kalshi_formatters import kalshi_search_url
from publishers import OutboxPublisher
from storage import connect

DB_PATH = "detector.db"
SLEEP_SEC = 300
LOCAL_TZ = ZoneInfo("America/Los_Angeles")
PUBLISHER = OutboxPublisher(destination="X")
MIN_ABS_PNL_TO_POST = 25_000.0


@dataclass
class TradeResult:
    source: str
    condition_id: str
    title: str
    market_url: str
    user: str
    pnl_usd: float
    ts: int
    ref: str


def _day_bounds_utc(target_day: date) -> tuple[int, int]:
    start_local = datetime.combine(target_day, dtime.min, tzinfo=LOCAL_TZ)
    end_local = start_local + timedelta(days=1)
    return int(start_local.astimezone(timezone.utc).timestamp()), int(end_local.astimezone(timezone.utc).timestamp())


def _money(x: float) -> str:
    return f"${abs(float(x)):,.0f}"


def _pm_user_from_raw(raw_json: str) -> str:
    try:
        js = json.loads(raw_json or "{}")
    except Exception:
        js = {}
    for k in ("pseudonym", "name"):
        v = (js.get(k) or "").strip()
        if v:
            return v
    w = (js.get("proxyWallet") or "").strip().lower()
    if w.startswith("0x") and len(w) >= 10:
        return f"{w[:6]}...{w[-4:]}"
    return "unknown"


def _direction(outcome: str, side: str, source: str) -> str:
    o = (outcome or "").upper()
    s = (side or "").upper()
    if source == "PM":
        if o == "YES" and s == "BUY":
            return "YES"
        if o == "YES" and s == "SELL":
            return "NO"
        if o == "NO" and s == "BUY":
            return "NO"
        if o == "NO" and s == "SELL":
            return "YES"
    return "YES" if o == "YES" else "NO"


def _close_prices_by_market(
    con: sqlite3.Connection,
    source: str,
    start_ts: int,
    end_ts: int,
) -> Dict[str, float]:
    rows = con.execute(
        """
        SELECT condition_id, ts, price
        FROM trades
        WHERE source=? AND ts>=? AND ts<?
        ORDER BY condition_id, ts DESC, id DESC
        """,
        (source, start_ts, end_ts),
    ).fetchall()
    out: Dict[str, float] = {}
    for cid, _ts, px in rows:
        if cid not in out:
            out[str(cid)] = float(px or 0.0)
    return out


def _compute_results(con: sqlite3.Connection, source: str, target_day: date) -> List[TradeResult]:
    start_ts, end_ts = _day_bounds_utc(target_day)
    close_yes = _close_prices_by_market(con, source, start_ts, end_ts)
    if not close_yes:
        return []

    rows = con.execute(
        """
        SELECT condition_id, ts, outcome, side, size, price, tx_hash, title, slug, event_slug, raw_json
        FROM trades
        WHERE source=? AND ts>=? AND ts<?
        ORDER BY ts ASC, id ASC
        """,
        (source, start_ts, end_ts),
    ).fetchall()

    out: List[TradeResult] = []
    for cid, ts, outcome, side, size, yes_px, tx_hash, title, slug, event_slug, raw_json in rows:
        cid_s = str(cid)
        ts_i = int(ts or 0)
        side_s = (side or "").upper()
        if source == "PM" and side_s != "BUY":
            continue

        yes_entry = float(yes_px or 0.0)
        qty = float(size or 0.0)
        if qty <= 0:
            continue
        direction = _direction(str(outcome or ""), side_s, source)
        entry_side_px = yes_entry if direction == "YES" else (1.0 - yes_entry)
        close_side_px = close_yes.get(cid_s, yes_entry) if direction == "YES" else (1.0 - close_yes.get(cid_s, yes_entry))
        pnl = qty * (close_side_px - entry_side_px)

        title_s = (title or "").strip() or cid_s
        if source == "PM":
            url = polymarket_market_url((slug or "").strip() or None, (event_slug or "").strip() or None, title_s)
            user = _pm_user_from_raw(str(raw_json or ""))
        else:
            url = kalshi_search_url(title_s)
            user = ""

        out.append(
            TradeResult(
                source=source,
                condition_id=cid_s,
                title=title_s,
                market_url=url,
                user=user,
                pnl_usd=float(pnl),
                ts=ts_i,
                ref=str(tx_hash or ""),
            )
        )

    return out


def _already_posted(con: sqlite3.Connection, source: str, recap_kind: str, recap_date: str) -> bool:
    row = con.execute(
        "SELECT 1 FROM daily_recap_posts WHERE source=? AND recap_kind=? AND recap_date=?",
        (source, recap_kind, recap_date),
    ).fetchone()
    return row is not None


def _mark_posted(con: sqlite3.Connection, source: str, recap_kind: str, recap_date: str) -> None:
    con.execute(
        """
        INSERT OR IGNORE INTO daily_recap_posts(source, recap_kind, recap_date, created_ts)
        VALUES(?,?,?,?)
        """,
        (source, recap_kind, recap_date, int(time.time())),
    )


def _format_pm_sentence(r: TradeResult, target_day: date) -> str:
    verb = "won" if r.pnl_usd >= 0 else "lost"
    day_label = target_day.strftime("%B %-d, %Y")
    return f"{_money(r.pnl_usd)} {verb} by {r.user} on {r.title} on {day_label}."


def _queue_pm_daily(con: sqlite3.Connection, target_day: date) -> tuple[int, int]:
    day_s = target_day.isoformat()
    results = _compute_results(con, "PM", target_day)
    if not results:
        return 0, 0

    eligible = [r for r in results if abs(r.pnl_usd) >= MIN_ABS_PNL_TO_POST]
    winners = sorted((r for r in eligible if r.pnl_usd > 0), key=lambda r: r.pnl_usd, reverse=True)[:2]
    losers = sorted((r for r in eligible if r.pnl_usd < 0), key=lambda r: r.pnl_usd)[:2]

    qw = 0
    ql = 0
    for i, r in enumerate(winners, start=1):
        kind_key = f"WIN_{i}"
        if _already_posted(con, "PM", kind_key, day_s):
            continue
        txt = _format_pm_sentence(r, target_day)
        if PUBLISHER.publish(con, kind=f"DAILY_PM_WIN_{i}", text=txt):
            qw += 1
        _mark_posted(con, "PM", kind_key, day_s)

    for i, r in enumerate(losers, start=1):
        kind_key = f"LOSS_{i}"
        if _already_posted(con, "PM", kind_key, day_s):
            continue
        txt = _format_pm_sentence(r, target_day)
        if PUBLISHER.publish(con, kind=f"DAILY_PM_LOSS_{i}", text=txt):
            ql += 1
        _mark_posted(con, "PM", kind_key, day_s)

    con.commit()
    return qw, ql


def _print_kalshi_daily(con: sqlite3.Connection, target_day: date) -> tuple[int, int]:
    day_s = target_day.isoformat()
    results = _compute_results(con, "KALSHI", target_day)
    if not results:
        return 0, 0

    eligible = [r for r in results if abs(r.pnl_usd) >= MIN_ABS_PNL_TO_POST]
    winners = sorted((r for r in eligible if r.pnl_usd > 0), key=lambda r: r.pnl_usd, reverse=True)[:2]
    losers = sorted((r for r in eligible if r.pnl_usd < 0), key=lambda r: r.pnl_usd)[:2]

    pw = 0
    pl = 0
    for i, r in enumerate(winners, start=1):
        kind_key = f"PRINT_WIN_{i}"
        if _already_posted(con, "KALSHI", kind_key, day_s):
            continue
        print(
            f"[daily_movers] KALSHI WIN #{i} day={day_s} amount={_money(r.pnl_usd)} "
            f"title={r.title} cid={r.condition_id} ref={r.ref} url={r.market_url}",
            flush=True,
        )
        _mark_posted(con, "KALSHI", kind_key, day_s)
        pw += 1

    for i, r in enumerate(losers, start=1):
        kind_key = f"PRINT_LOSS_{i}"
        if _already_posted(con, "KALSHI", kind_key, day_s):
            continue
        print(
            f"[daily_movers] KALSHI LOSS #{i} day={day_s} amount={_money(r.pnl_usd)} "
            f"title={r.title} cid={r.condition_id} ref={r.ref} url={r.market_url}",
            flush=True,
        )
        _mark_posted(con, "KALSHI", kind_key, day_s)
        pl += 1

    con.commit()
    return pw, pl


def main() -> None:
    con = connect(DB_PATH)
    print("[daily_movers] starting...", flush=True)

    while True:
        now_local = datetime.now(LOCAL_TZ)
        target_day = now_local.date() - timedelta(days=1)

        pm_w, pm_l = _queue_pm_daily(con, target_day)
        ka_w, ka_l = _print_kalshi_daily(con, target_day)

        print(
            f"[{now_local.strftime('%H:%M:%S')}] daily run day={target_day.isoformat()} "
            f"pm_tweets(w={pm_w},l={pm_l}) kalshi_print(w={ka_w},l={ka_l})",
            flush=True,
        )
        time.sleep(SLEEP_SEC)


if __name__ == "__main__":
    main()
