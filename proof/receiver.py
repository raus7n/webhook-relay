"""The merchant's server in the proofs. Plain ASGI, so it is not the bottleneck.

It verifies every signature, deduplicates on webhook-id as a real consumer should, and keeps
its own tally, independent of the relay's database.
"""

import asyncio
import json
import os
import random
from collections import Counter

from relay.crypto import verify

ERROR_RATE = float(os.environ.get("RECEIVER_ERROR_RATE", 0))
LATENCY_S = float(os.environ.get("RECEIVER_LATENCY_S", 0))

secrets: dict[str, str] = {}  # path -> signing secret
acknowledged: Counter[str] = Counter()  # "path|webhook-id" -> number of 200s returned
tally = Counter()


async def app(scope, receive, send):
    if scope["type"] != "http":
        return
    body = b""
    while True:
        message = await receive()
        body += message.get("body", b"")
        if not message.get("more_body"):
            break

    path, status, out = scope["path"], 200, b"ok"
    if path == "/_secrets":
        secrets.update(json.loads(body))
    elif path == "/_report":
        out = json.dumps({"tally": tally, "acknowledged": acknowledged}).encode()
    elif path == "/_count":
        out = str(len(acknowledged)).encode()
    else:
        status = await webhook(path, scope["headers"], body)
    await send({"type": "http.response.start", "status": status, "headers": []})
    await send({"type": "http.response.body", "body": out})


async def webhook(path: str, raw_headers, body: bytes) -> int:
    tally["requests"] += 1
    headers = {k.decode(): v.decode() for k, v in raw_headers}
    if LATENCY_S:
        await asyncio.sleep(random.uniform(0.5, 1.5) * LATENCY_S)
    if not verify(secrets[path], headers, body):
        tally["bad_signature"] += 1
        return 401
    if ERROR_RATE and random.random() < ERROR_RATE:
        tally["errors_injected"] += 1
        return 500
    key = f"{path}|{headers['webhook-id']}"
    # First sighting is processed; a repeat is acknowledged but not processed again.
    tally["repeats_deduplicated" if key in acknowledged else "processed"] += 1
    acknowledged[key] += 1
    return 200
