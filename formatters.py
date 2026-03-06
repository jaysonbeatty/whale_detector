# formatters.py
from __future__ import annotations

from typing import Optional
from urllib.parse import quote_plus


def _money(x: float) -> str:
    try:
        return f"${float(x):,.0f}"
    except Exception:
        return "$0"


def _clean_title_for_search(title: str) -> str:
    """
    Remove trailing punctuation that makes the search URL ugly (e.g. %3F from '?').
    """
    t = (title or "").strip()
    while t and t[-1] in ["?", "!", ".", ":", ";"]:
        t = t[:-1].rstrip()
    return t


def polymarket_search_url(title: str) -> str:
    q = _clean_title_for_search(title)
    if not q:
        return "https://polymarket.com"
    return f"https://polymarket.com/search?q={quote_plus(q)}"


def polymarket_event_url(event_slug: Optional[str], title_fallback: str) -> str:
    """
    SAFEST URL STRATEGY:
      - If event_slug exists: https://polymarket.com/event/<event_slug>
      - Else fallback to search
    """
    es = (event_slug or "").strip().strip("/")
    if es:
        return f"https://polymarket.com/event/{es}"
    return polymarket_search_url(title_fallback)


def polymarket_market_url(
    market_slug: Optional[str],
    event_slug: Optional[str],
    title_fallback: str,
) -> str:
    """
    Prefer direct market URL when available; fallback to event, then search.
    """
    ms = (market_slug or "").strip().strip("/")
    if ms:
        return f"https://polymarket.com/market/{ms}"
    return polymarket_event_url(event_slug, title_fallback)


def _payout(amount: float, yes_prob: float, direction: str) -> tuple[float, float]:
    p_yes = max(0.0, min(1.0, float(yes_prob or 0.0)))
    direction = (direction or "YES").upper()

    px = (1.0 - p_yes) if direction == "NO" else p_yes
    px = max(1e-6, px)

    amt = float(amount or 0.0)
    payout = amt / px if amt > 0 else 0.0
    profit = payout - amt
    return payout, profit


def format_flow_post(
    *,
    direction: str,
    title: str,
    source: str = "PM",
    window_min: int = 15,
    event_slug: Optional[str] = None,
    market_slug: Optional[str] = None,  # accepted for compatibility; unused
) -> str:
    direction = (direction or "YES").upper()
    src_label = "Polymarket" if source.upper() == "PM" else source

    url = polymarket_market_url(market_slug, event_slug, title)

    return "\n".join(
        [
            f"🐋 High volume alert on {direction} for",
            f"“{title}”",
            f"on {src_label}.",
            url,
        ]
    )


def format_whale_post(
    *,
    amount: float,
    direction: str,
    title: str,
    source: str = "PM",
    yes_prob: float = 0.0,
    event_slug: Optional[str] = None,
    market_slug: Optional[str] = None,  # accepted for compatibility; unused
) -> str:
    direction = (direction or "YES").upper()
    src_label = "Polymarket" if source.upper() == "PM" else source

    payout, _profit = _payout(float(amount or 0.0), float(yes_prob or 0.0), direction)
    url = polymarket_market_url(market_slug, event_slug, title)

    return "\n".join(
        [
            f"{_money(amount)} whale bet to win {_money(payout)}",
            f"on {direction} for",
            f"“{title}”",
            f"on {src_label}.",
            url,
        ]
    )


def format_whale_exit_post(
    *,
    amount: float,
    outcome: str,
    title: str,
    source: str = "PM",
    event_slug: Optional[str] = None,
    market_slug: Optional[str] = None,  # accepted for compatibility; unused
) -> str:
    """
    Whale 'cash out' proxy: a huge SELL trade.
    We show what outcome was sold (SELL YES / SELL NO) and include URL.
    """
    src_label = "Polymarket" if source.upper() == "PM" else source
    outcome = (outcome or "YES").upper()

    url = polymarket_market_url(market_slug, event_slug, title)

    return "\n".join(
        [
            f"{_money(amount)} whale EXIT (SELL {outcome})",
            f"“{title}”",
            f"on {src_label}.",
            url,
        ]
    )
