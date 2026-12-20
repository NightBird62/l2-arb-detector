import asyncio
import json
from pathlib import Path
import websockets

URL = "wss://ws.okx.com:8443/ws/v5/public"
SUB = {
    "op": "subscribe",
    "args": [
        {"channel": "books", "instId": "BTC-USDC"},
        {"channel": "books", "instId": "ETH-USDC"},
    ],
}
TARGET = 50_000
OUT_PATH = Path("data/frames.ndjson")


async def record():
    OUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    count = 0

    with OUT_PATH.open("w", encoding="utf-8") as f:
        async with websockets.connect(URL) as ws:
            await ws.send(json.dumps(SUB))
            async for msg in ws:
                if '"data":' not in msg:
                    continue
                f.write(msg + "\n")
                count += 1
                if count % 5000 == 0:
                    print(f"Saved: {count}/{TARGET}")
                if count >= TARGET:
                    break

    print(f"Done! Saved {count} frames to {OUT_PATH}")


if __name__ == "__main__":
    asyncio.run(record())
