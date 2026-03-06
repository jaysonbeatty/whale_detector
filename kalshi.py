# kalshi.py
from __future__ import annotations

import base64
import datetime as dt
import os
from typing import Any, Dict, Optional

import requests
from dotenv import load_dotenv
from cryptography.hazmat.primitives import serialization, hashes
from cryptography.hazmat.primitives.asymmetric import padding

load_dotenv(".env")

# Default to current public Kalshi API host; env can override if needed.
BASE_URL = os.getenv("KALSHI_BASE_URL", "https://api.elections.kalshi.com").rstrip("/")

KEY_ID = (os.getenv("KALSHI_API_KEY_ID") or "").strip()
KEY_PATH = (os.getenv("KALSHI_PRIVATE_KEY_PATH") or "").strip()

if not KEY_ID or not KEY_PATH:
    raise RuntimeError("Missing KALSHI_API_KEY_ID or KALSHI_PRIVATE_KEY_PATH in .env")

with open(KEY_PATH, "rb") as f:
    _PRIVATE_KEY = serialization.load_pem_private_key(f.read(), password=None)


def _now_ms() -> str:
    return str(int(dt.datetime.now(dt.timezone.utc).timestamp() * 1000))


def _sign(timestamp_ms: str, method: str, path: str) -> str:
    """
    Kalshi signature message = f"{timestamp_ms}{METHOD}{PATH_NO_QUERY}"
    """
    path_no_q = path.split("?")[0]
    msg = f"{timestamp_ms}{method.upper()}{path_no_q}".encode("utf-8")
    sig = _PRIVATE_KEY.sign(
        msg,
        padding.PSS(mgf=padding.MGF1(hashes.SHA256()), salt_length=padding.PSS.DIGEST_LENGTH),
        hashes.SHA256(),
    )
    return base64.b64encode(sig).decode("utf-8")


def build_headers(method: str, path: str) -> Dict[str, str]:
    ts = _now_ms()
    return {
        "KALSHI-ACCESS-KEY": KEY_ID,
        "KALSHI-ACCESS-TIMESTAMP": ts,
        "KALSHI-ACCESS-SIGNATURE": _sign(ts, method, path),
    }


def _request(method: str, path: str, *, params: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """
    Generic signed request helper.
    """
    headers = build_headers(method, path)
    url = BASE_URL + path
    r = requests.request(method.upper(), url, headers=headers, params=params, timeout=30)
    r.raise_for_status()
    return r.json()


def fetch_trades(limit: int = 1000, cursor: Optional[str] = None) -> Dict[str, Any]:
    """
    GET /trade-api/v2/markets/trades
    """
    path = "/trade-api/v2/markets/trades"
    params: Dict[str, Any] = {"limit": int(limit)}
    if cursor:
        params["cursor"] = cursor
    return _request("GET", path, params=params)


def fetch_market_metadata(ticker: str) -> Dict[str, Any]:
    """
    GET /trade-api/v2/markets/{ticker}
    """
    t = (ticker or "").strip()
    if not t:
        raise ValueError("ticker required")
    path = f"/trade-api/v2/markets/{t}"
    return _request("GET", path)


def extract_market_title(meta: Dict[str, Any], fallback: str) -> str:
    """
    Try hard to find the user-facing question/title from the market payload.
    Kalshi responses vary by endpoint/version, so we check several common keys.
    """
    if not isinstance(meta, dict):
        return fallback

    # common wrappers
    obj = meta.get("market") if isinstance(meta.get("market"), dict) else meta

    # common title fields
    for k in (
        "title",
        "question",
        "name",
        "subtitle",
        "market_title",
        "market_name",
    ):
        v = obj.get(k)
        if isinstance(v, str) and v.strip():
            return v.strip()

    # sometimes nested under event
    ev = obj.get("event")
    if isinstance(ev, dict):
        for k in ("title", "name", "event_title"):
            v = ev.get(k)
            if isinstance(v, str) and v.strip():
                return v.strip()

    return fallback


def extract_market_url(meta: Dict[str, Any], ticker: str) -> str:
    """
    Return canonical Kalshi market URL only when explicitly provided by metadata.
    Fallback order:
    1) explicit url-like field from payload
    2) empty string (caller should fallback to search URL)
    """
    if not isinstance(meta, dict):
        return ""

    obj = meta.get("market") if isinstance(meta.get("market"), dict) else meta

    for k in ("url", "market_url", "marketUrl"):
        v = obj.get(k)
        if isinstance(v, str) and v.strip():
            u = v.strip()
            if u.startswith("http://") or u.startswith("https://"):
                return u
            return f"https://kalshi.com/{u.lstrip('/')}"
    return ""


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
            return int(dt.datetime.fromisoformat(s).timestamp())
        except Exception:
            return None
    return None


def extract_resolution_snapshot(meta: Dict[str, Any], fallback_ticker: str) -> Dict[str, Any]:
    """
    Best-effort normalization of settlement/close fields from Kalshi market metadata.
    """
    obj = meta.get("market") if isinstance(meta.get("market"), dict) else meta

    title = extract_market_title(meta, fallback=fallback_ticker)
    market_url = extract_market_url(meta, ticker=fallback_ticker)

    status = ""
    for k in ("status", "market_status", "state"):
        v = obj.get(k)
        if isinstance(v, str) and v.strip():
            status = v.strip().upper()
            break

    closes_at_ts = None
    for k in ("close_time", "closeTime", "expiration_time", "expirationTime", "end_date", "endDate"):
        ts = _to_ts(obj.get(k))
        if ts:
            closes_at_ts = ts
            break

    resolved_ts = None
    for k in ("settlement_time", "settlementTime", "resolved_time", "resolvedTime", "finalized_time", "finalizedTime"):
        ts = _to_ts(obj.get(k))
        if ts:
            resolved_ts = ts
            break

    winning_outcome = None
    for k in ("result", "winning_outcome", "winningOutcome", "settlement_value", "settlementValue"):
        v = obj.get(k)
        if v is None:
            continue
        s = str(v).strip().upper()
        if s in {"YES", "NO"}:
            winning_outcome = s
            break
        if s in {"1", "TRUE"}:
            winning_outcome = "YES"
            break
        if s in {"0", "FALSE"}:
            winning_outcome = "NO"
            break

    final_yes_price = None
    if winning_outcome == "YES":
        final_yes_price = 1.0
    elif winning_outcome == "NO":
        final_yes_price = 0.0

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
