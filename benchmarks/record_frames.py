import argparse
import asyncio
import json
from pathlib import Path
import websockets

OKX_URL = "wss://ws.okx.com/ws/v5/public"
KRAKEN_URL = "wss://ws.kraken.com/v2"
KRAKEN_DEPTH = 100
DEFAULT_PAIRS = ["BTC-USDC", "ETH-USDC"]
ALL_PAIRS = [
    "BTC-EUR", "ETH-EUR", "SOL-EUR", "BTC-USDC", "ETH-USDC", "SOL-USDC", "XRP-EUR",
    "XRP-USDC", "LINK-EUR", "LINK-USDC", "ADA-EUR", "ADA-USDC", "SUI-EUR", "ARB-EUR",
]
DEFAULT_TARGET = 50_000


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Record OKX or Kraken L2 order book frames.")
    p.add_argument("exchange", nargs="?", choices=["okx", "kraken"], default="okx",
                   help="Exchange to record from (default: okx).")
    p.add_argument("--all-pairs", action="store_true",
                   help="Subscribe to all 14 canonical pairs from DOMAIN_SYMBOL_LIST.")
    p.add_argument("-n", "--target", type=int, default=DEFAULT_TARGET,
                   help=f"Number of data frames to record (default: {DEFAULT_TARGET}).")
    p.add_argument("-o", "--output", type=Path, default=None,
                   help="Output NDJSON path (default: data/<exchange>.ndjson).")
    return p.parse_args()


def is_book_frame(exchange: str, msg: str) -> bool:
    if exchange == "okx":
        return '"data":' in msg
    if '"book"' not in msg:
        return False
    try:
        data = json.loads(msg)
    except json.JSONDecodeError:
        return False
    return data.get("channel") == "book" and data.get("type") in ("snapshot", "update")


async def record(exchange: str, pairs: list[str], target: int, out_path: Path) -> None:
    if exchange == "okx":
        url = OKX_URL
        sub = {"op": "subscribe", "args": [{"channel": "books", "instId": p} for p in pairs]}
    else:
        url = KRAKEN_URL
        sub = {
            "method": "subscribe",
            "params": {"channel": "book", "symbol": [p.replace("-", "/") for p in pairs],
                       "depth": KRAKEN_DEPTH, "snapshot": True},
        }
    out_path.parent.mkdir(parents=True, exist_ok=True)
    count = 0
    with out_path.open("w", encoding="utf-8") as f:
        async with websockets.connect(url) as ws:
            await ws.send(json.dumps(sub))
            async for msg in ws:
                if not is_book_frame(exchange, msg):
                    continue
                f.write(msg + "\n")
                count += 1
                if count % 5000 == 0:
                    print(f"Saved: {count}/{target}")
                if count >= target:
                    break
    print(f"Done! Saved {count} frames ({exchange}, {len(pairs)} pairs) to {out_path}")


if __name__ == "__main__":
    args = parse_args()
    asyncio.run(record(args.exchange, ALL_PAIRS if args.all_pairs else DEFAULT_PAIRS,
                       args.target, args.output or Path(f"data/{args.exchange}.ndjson")))
