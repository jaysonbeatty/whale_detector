from __future__ import annotations

import time
from typing import Any, Dict, List, Optional

import requests

DATA = "https://data-api.polymarket.com"
GAMMA = "https://gamma-api.polymarket.com"
HTTP_TIMEOUT_SEC = 12
HTTP_RETRIES = 2


def _get_json(path: str, params: Optional[Dict[str, Any]] = None, timeout: int = HTTP_TIMEOUT_SEC) -> Any:
    # Simple retry for transient issues
    last_err = None
    for _ in range(HTTP_RETRIES):
        try:
            r = requests.get(f"{DATA}{path}", params=params, timeout=timeout)
            r.raise_for_status()
            return r.json()
        except Exception as e:
            last_err = e
            time.sleep(1.0)
    raise last_err  # type: ignore


def normalize_price_to_prob(px: Any) -> float:
    try:
        return float(px)
    except Exception:
        return 0.0


def build_watchlist_from_trades(limit: int) -> List[Dict[str, Any]]:
    # /markets is 404, so bootstrap from /trades
    trades = _get_json("/trades", {"limit": 2000})
    seen: Dict[str, Dict[str, Any]] = {}

    for t in trades:
        cid = t.get("conditionId")
        if not cid:
            continue
        if cid not in seen:
            seen[cid] = {
                "conditionId": cid,
                "title": (t.get("title") or "").strip(),
                "slug": (t.get("slug") or "").strip(),
            }
        if len(seen) >= limit:
            break

    return list(seen.values())


def fetch_trades_for_market(condition_id: str, limit: int, offset: int) -> List[Dict[str, Any]]:
    return _get_json("/trades", {"conditionId": condition_id, "limit": limit, "offset": offset})


def _gamma_get(path: str, params: Optional[Dict[str, Any]] = None, timeout: int = HTTP_TIMEOUT_SEC) -> Any:
    last_err = None
    for _ in range(HTTP_RETRIES):
        try:
            r = requests.get(f"{GAMMA}{path}", params=params, timeout=timeout)
            r.raise_for_status()
            return r.json()
        except Exception as e:
            last_err = e
            time.sleep(1.0)
    raise last_err  # type: ignore


def fetch_market_metadata(condition_id: str) -> Dict[str, Any]:
    """
    Best-effort metadata fetch for a single Polymarket condition.
    Gamma endpoint shapes vary, so we try multiple query patterns.
    """
    cid = (condition_id or "").strip()
    if not cid:
        raise ValueError("condition_id required")

    candidates = [
        ("/markets", {"condition_ids": cid}),
        ("/markets", {"conditionIds": cid}),
        ("/markets", {"conditionId": cid}),
        (f"/markets/{cid}", None),
    ]
    last_err: Optional[Exception] = None

    for path, params in candidates:
        try:
            js = _gamma_get(path, params=params)
            if isinstance(js, list) and js:
                return js[0]
            if isinstance(js, dict):
                if isinstance(js.get("data"), list) and js["data"]:
                    return js["data"][0]
                if isinstance(js.get("market"), dict):
                    return js["market"]
                return js
        except Exception as e:
            last_err = e
            continue

    raise last_err or RuntimeError(f"unable to fetch metadata for {cid}")
