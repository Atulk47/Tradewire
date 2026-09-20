"""End-to-end latency and throughput benchmark against the running stack (spec §8).

Fires ``--n`` orders at the Order API from ``--concurrency`` worker threads
(alternating crossing buys and sells on one symbol so every pair trades), and
measures the API request latency (receive to response) and the achieved order
rate. It then reads the settlement-lag histogram from Prometheus for the
placement-to-settled latency. Results append to
``bench/results/end_to_end_latency.csv`` with the machine spec and git commit.

Requires the stack up (``make up``). Example:

    uv run python bench/end_to_end_latency.py --n 2000 --concurrency 16
"""

from __future__ import annotations

import argparse
import csv
import json
import platform
import statistics
import subprocess
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from pathlib import Path

RESULTS = Path(__file__).parent / "results" / "end_to_end_latency.csv"
KEYS = ["demo-alice", "demo-bob"]
SYMBOL = "INFY"
PRICE = 15000


def _place(api: str, key: str, side: str) -> tuple[str, float]:
    """Place one order. Returns (outcome, latency_seconds) where outcome is
    'ok' (accepted), 'rate_limited' (429) or 'error'."""
    body = json.dumps({"symbol": SYMBOL, "side": side, "type": "LIMIT",
                       "tif": "GTC", "qty": 1, "price": PRICE}).encode()
    req = urllib.request.Request(f"{api}/v1/orders", data=body, method="POST", headers={
        "Authorization": f"Bearer {key}", "Content-Type": "application/json",
        "Idempotency-Key": uuid.uuid4().hex})
    start = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            resp.read()
        return "ok", time.perf_counter() - start
    except urllib.error.HTTPError as exc:
        return ("rate_limited" if exc.code == 429 else "error"), time.perf_counter() - start
    except OSError:
        return "error", time.perf_counter() - start


def _prom_quantile(prom: str, q: float) -> float | None:
    """Settlement-lag quantile (seconds) from Prometheus, or None if unavailable."""
    expr = f"histogram_quantile({q}, sum(rate(settlement_lag_seconds_bucket[5m])) by (le))"
    url = f"{prom}/api/v1/query?query={urllib.parse.quote(expr)}"
    try:
        with urllib.request.urlopen(url, timeout=10) as resp:
            data = json.load(resp)
        result = data["data"]["result"]
        return float(result[0]["value"][1]) if result else None
    except (OSError, KeyError, ValueError):
        return None


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--n", type=int, default=1000)
    parser.add_argument("--concurrency", type=int, default=8)
    parser.add_argument("--api", default="http://localhost:8000")
    parser.add_argument("--prometheus", default="http://localhost:9090")
    args = parser.parse_args()

    sides = ["BUY" if i % 2 else "SELL" for i in range(args.n)]
    keys = [KEYS[i % len(KEYS)] for i in range(args.n)]

    print(f"placing {args.n} orders at concurrency {args.concurrency}...")
    start = time.perf_counter()
    with ThreadPoolExecutor(max_workers=args.concurrency) as pool:
        outcomes = list(pool.map(lambda a: _place(args.api, a[0], a[1]),
                                 zip(keys, sides, strict=True)))
    elapsed = time.perf_counter() - start

    accepted = sorted(lat for kind, lat in outcomes if kind == "ok")
    rate_limited = sum(1 for kind, _ in outcomes if kind == "rate_limited")
    errors = sum(1 for kind, _ in outcomes if kind == "error")
    throughput = len(accepted) / elapsed if elapsed else 0.0

    def pctile(frac: float) -> float:
        if not accepted:
            return 0.0
        return accepted[min(len(accepted) - 1, int(frac * len(accepted)))] * 1000

    p = pctile
    ok = accepted

    print("waiting for settlement to drain...")
    time.sleep(8)
    settle = {q: _prom_quantile(args.prometheus, q) for q in (0.5, 0.95, 0.99)}

    row = {
        "timestamp": datetime.now(UTC).isoformat(timespec="seconds"),
        "git_commit": subprocess.run(["git", "rev-parse", "--short", "HEAD"],
                                     capture_output=True, text=True).stdout.strip(),
        "machine": platform.platform(), "n_orders": args.n, "concurrency": args.concurrency,
        "orders_per_sec": round(throughput, 1),
        "api_p50_ms": round(p(0.50), 2), "api_p95_ms": round(p(0.95), 2),
        "api_p99_ms": round(p(0.99), 2),
        "api_mean_ms": round(statistics.mean(ok) * 1000, 2) if ok else 0,
        "accepted": len(accepted), "rate_limited": rate_limited, "errors": errors,
        "settle_p50_ms": round(settle[0.5] * 1000, 1) if settle[0.5] else "",
        "settle_p95_ms": round(settle[0.95] * 1000, 1) if settle[0.95] else "",
        "settle_p99_ms": round(settle[0.99] * 1000, 1) if settle[0.99] else "",
    }
    RESULTS.parent.mkdir(parents=True, exist_ok=True)
    write_header = not RESULTS.exists() or RESULTS.stat().st_size == 0
    with RESULTS.open("a", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(row))
        if write_header:
            w.writeheader()
        w.writerow(row)

    print(f"\naccepted/sec     : {row['orders_per_sec']:,}  ({len(accepted)} accepted, "
          f"{rate_limited} rate-limited, {errors} errors)")
    print(f"API latency p50  : {row['api_p50_ms']} ms")
    print(f"API latency p95  : {row['api_p95_ms']} ms")
    print(f"API latency p99  : {row['api_p99_ms']} ms")
    print(f"settle lag p95   : {row['settle_p95_ms']} ms")
    print(f"recorded to {RESULTS}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
