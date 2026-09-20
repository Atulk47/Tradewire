"""Demo: three bots trade against each other for 60 seconds (spec §10).

Each bot (alice, bob, carol) places random crossing limit orders across the demo
symbols through the Order API, so the book, tape and balances move — open the web
UI at http://localhost:5173 to watch. Run after ``make up && make seed``.

    uv run python bench/demo.py            # 60 seconds
    uv run python bench/demo.py --seconds 30
"""

from __future__ import annotations

import argparse
import json
import random
import threading
import time
import urllib.error
import urllib.request
import uuid

BOTS = ["demo-alice", "demo-bob", "demo-carol"]
SYMBOLS = ["INFY", "TCS", "HDFCBANK", "RELIANCE", "ICICIBANK", "SBIN"]


def _place(api: str, key: str, symbol: str, side: str, price: int, qty: int) -> bool:
    body = json.dumps({"symbol": symbol, "side": side, "type": "LIMIT",
                       "tif": "GTC", "qty": qty, "price": price}).encode()
    req = urllib.request.Request(f"{api}/v1/orders", data=body, method="POST", headers={
        "Authorization": f"Bearer {key}", "Content-Type": "application/json",
        "Idempotency-Key": uuid.uuid4().hex})
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            resp.read()
        return True
    except (urllib.error.HTTPError, OSError):
        return False


def _bot(api: str, key: str, deadline: float, seed: int, counts: dict[str, int]) -> None:
    rng = random.Random(seed)
    placed = 0
    while time.time() < deadline:
        symbol = rng.choice(SYMBOLS)
        side = rng.choice(["BUY", "SELL"])
        # Cluster prices around a mid so orders actually cross.
        price = (rng.randint(998, 1002)) * 25  # 24,950..25,050 paise, multiple of 25
        if _place(api, key, symbol, side, price, rng.randint(1, 4)):
            placed += 1
        time.sleep(rng.uniform(0.15, 0.4))
    counts[key] = placed


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seconds", type=int, default=60)
    parser.add_argument("--api", default="http://localhost:8000")
    args = parser.parse_args()

    print(f"three bots trading for {args.seconds}s — watch http://localhost:5173")
    deadline = time.time() + args.seconds
    counts: dict[str, int] = {}
    threads = [threading.Thread(target=_bot, args=(args.api, key, deadline, i, counts))
               for i, key in enumerate(BOTS)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    total = sum(counts.values())
    print(f"\ndone — {total} orders placed:")
    for key in BOTS:
        print(f"  {key:12s} {counts.get(key, 0)}")
    print("check balances/trades in the UI, or run `make reconcile`.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
