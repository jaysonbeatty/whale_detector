# kalshi_formatters.py
from __future__ import annotations

from urllib.parse import quote_plus


def _money(x: float) -> str:
    try:
        return f"${float(x):,.0f}"
    except Exception:
        return "$0"


def _clean_title_for_search(title: str) -> str:
    """
    Keep searches clean: strip trailing punctuation that becomes ugly encoding.
    (e.g. "?" -> %3F)
    """
    t = (title or "").strip()
    while t and t[-1] in ["?", "!", ".", ":", ";"]:
        t = t[:-1].rstrip()
    return t


def kalshi_search_url(title: str) -> str:
    q = _clean_title_for_search(title)
    if not q:
        return "https://kalshi.com"
    return f"https://kalshi.com/search?q={quote_plus(q)}"


def kalshi_market_url(*, ticker: str = "", event_ticker: str = "", fallback_title: str = "") -> str:
    t = (ticker or "").strip()
    return kalshi_search_url(fallback_title or t)


def _payout(amount: float, yes_prob: float, direction: str) -> float:
    """
    Mirrors your Polymarket style: payout ~= amount / price.
    """
    p_yes = max(0.0, min(1.0, float(yes_prob or 0.0)))
    direction = (direction or "YES").upper()
    px = (1.0 - p_yes) if direction == "NO" else p_yes
    px = max(1e-6, px)
    amt = float(amount or 0.0)
    return (amt / px) if amt > 0 else 0.0


def format_kalshi_flow_post(
    *,
    direction: str,
    title: str,
    window_min: int = 15,
    ticker: str = "",
    event_ticker: str = "",
    market_url: str = "",
) -> str:
    direction = (direction or "YES").upper()
    url = (market_url or "").strip() or kalshi_market_url(
        ticker=ticker, event_ticker=event_ticker, fallback_title=title
    )
    return "\n".join(
        [
            f"🐋 High volume alert on {direction} for",
            f"“{title}”",
            "on Kalshi.",
            url,
        ]
    )


def format_kalshi_whale_post(
    *,
    amount: float,
    direction: str,
    title: str,
    yes_prob: float = 0.0,
    ticker: str = "",
    event_ticker: str = "",
    market_url: str = "",
) -> str:
    direction = (direction or "YES").upper()
    payout = _payout(float(amount or 0.0), float(yes_prob or 0.0), direction)
    url = (market_url or "").strip() or kalshi_market_url(
        ticker=ticker, event_ticker=event_ticker, fallback_title=title
    )
    return "\n".join(
        [
            f"{_money(amount)} whale bet to win {_money(payout)}",
            f"on {direction} for",
            f"“{title}”",
            "on Kalshi.",
            url,
        ]
    )


def format_kalshi_whale_exit_post(
    *,
    amount: float,
    title: str,
    ticker: str = "",
    event_ticker: str = "",
    market_url: str = "",
) -> str:
    """
    Kalshi EXIT proxy:
    We treat a large NO-side taker trade as a cash-out / de-risking proxy.
    """
    url = (market_url or "").strip() or kalshi_market_url(
        ticker=ticker, event_ticker=event_ticker, fallback_title=title
    )
    return "\n".join(
        [
            f"{_money(amount)} whale EXIT (NO-side proxy)",
            f"“{title}”",
            "on Kalshi.",
            url,
        ]
    )
