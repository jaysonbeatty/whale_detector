# kalshi_auth.py
from __future__ import annotations

import base64
import datetime as dt
import os
from typing import Dict

from dotenv import load_dotenv
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import padding


def _env(name: str) -> str:
    v = (os.getenv(name) or "").strip()
    if not v:
        raise RuntimeError(f"Missing env var: {name}")
    return v


class KalshiAuth:
    """
    Kalshi RSA-PSS request signing for trade-api/v2.
    """

    def __init__(self) -> None:
        load_dotenv(".env")
        self.base_url = (os.getenv("KALSHI_BASE_URL") or "https://api.elections.kalshi.com").rstrip("/")
        self.key_id = _env("KALSHI_API_KEY_ID")
        key_path = _env("KALSHI_PRIVATE_KEY_PATH")

        with open(key_path, "rb") as f:
            self.private_key = serialization.load_pem_private_key(f.read(), password=None)

    def sign_headers(self, method: str, path: str) -> Dict[str, str]:
        # Kalshi signs timestamp + METHOD + path(no querystring)
        path_no_q = path.split("?")[0]
        ts_ms = str(int(dt.datetime.now().timestamp() * 1000))
        msg = f"{ts_ms}{method.upper()}{path_no_q}".encode("utf-8")

        sig = self.private_key.sign(
            msg,
            padding.PSS(mgf=padding.MGF1(hashes.SHA256()), salt_length=padding.PSS.DIGEST_LENGTH),
            hashes.SHA256(),
        )
        sig_b64 = base64.b64encode(sig).decode("utf-8")

        return {
            "KALSHI-ACCESS-KEY": self.key_id,
            "KALSHI-ACCESS-TIMESTAMP": ts_ms,
            "KALSHI-ACCESS-SIGNATURE": sig_b64,
        }
