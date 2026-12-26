"""Webhook signatures (Standard Webhooks scheme) and at-rest encryption of signing secrets."""

import base64
import hashlib
import hmac
import secrets
import time
from collections.abc import Mapping
from functools import lru_cache

from cryptography.fernet import Fernet, MultiFernet

PREFIX = "whsec_"


def new_secret() -> str:
    return PREFIX + base64.b64encode(secrets.token_bytes(32)).decode()


def sign(secret: str, message_id: str, timestamp: int, body: bytes) -> str:
    key = base64.b64decode(secret.removeprefix(PREFIX))
    content = f"{message_id}.{timestamp}.".encode() + body
    return "v1," + base64.b64encode(hmac.new(key, content, hashlib.sha256).digest()).decode()


def signed_headers(signing_secrets: list[str], message_id: str, body: bytes) -> dict[str, str]:
    """During a secret rotation, one signature per active secret is sent, space separated."""
    ts = int(time.time())
    return {
        "webhook-id": message_id,
        "webhook-timestamp": str(ts),
        "webhook-signature": " ".join(sign(s, message_id, ts, body) for s in signing_secrets),
    }


def verify(secret: str, headers: Mapping[str, str], body: bytes, tolerance_s: int = 300) -> bool:
    """What a webhook consumer runs. Rejects bad signatures and stale (replayed) requests."""
    try:
        message_id = headers["webhook-id"]
        ts = int(headers["webhook-timestamp"])
        given = headers["webhook-signature"].split()
    except (KeyError, ValueError):
        return False
    if abs(time.time() - ts) > tolerance_s:
        return False
    expected = sign(secret, message_id, ts, body).encode()
    return any(hmac.compare_digest(expected, g.encode()) for g in given)


class SecretBox:
    def __init__(self, keys: str):
        self._fernet = MultiFernet([Fernet(k.strip()) for k in keys.split(",") if k.strip()])
        self._cached = lru_cache(maxsize=10_000)(self._decrypt)

    def encrypt(self, value: str) -> str:
        return self._fernet.encrypt(value.encode()).decode()

    def decrypt(self, token: str) -> str:
        return self._cached(token)

    def _decrypt(self, token: str) -> str:
        return self._fernet.decrypt(token.encode()).decode()
