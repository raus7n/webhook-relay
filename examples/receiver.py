"""A webhook consumer: check the signature, deduplicate on webhook-id, then do the work.

    WEBHOOK_SECRET=whsec_... uvicorn examples.receiver:app --port 9000

`seen` is in memory to keep this short. In production, insert the id into a table with a unique
constraint in the same transaction as your business change; that is what makes it exactly-once.
"""

import json
import os

from fastapi import FastAPI, HTTPException, Request

from relay.crypto import verify

app = FastAPI()
seen: set[str] = set()


@app.post("/webhooks")
async def webhook(request: Request) -> dict[str, str]:
    body = await request.body()  # the raw bytes; parsing and re-encoding would break the check
    if not verify(os.environ["WEBHOOK_SECRET"], request.headers, body):
        raise HTTPException(401, "bad signature")
    event_id = request.headers["webhook-id"]
    if event_id in seen:
        return {"status": "already processed"}
    event = json.loads(body)
    print("processing", event["type"], event["data"], flush=True)
    seen.add(event_id)
    return {"status": "processed"}
