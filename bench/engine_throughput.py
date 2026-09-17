"""In-process throughput benchmark for the pure matching engine (spec §8).

Feeds a stream of random orders for a single symbol straight into
``MatchingEngine.apply`` — no Kafka, no I/O — and reports orders/sec and p50/p99
apply latency. Results are appended to ``bench/results/engine_core_throughput.csv``
with the machine spec and git commit, so numbers are always attributable.

    uv run python bench/engine_throughput.py            # default 1,000,000 orders
    uv run python bench/engine_throughput.py --n 200000 --seed 7
"""

from __future__ import annotations

import argparse
import csv
import platform
import random
import subprocess
import sys
import time
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from core.matching import MatchingEngine
from core.orders import OrderType, Side, SubmitCommand, TimeInForce

RESULTS = Path(__file__).parent / "results" / "engine_core_throughput.csv"
MID = 10_000  # reference price in paise
TICK = 5


def make_commands(n: int, seed: int) -> list[SubmitCommand]:
    """Aggressive two-sided flow around a fixed mid, so the book stays bounded.

    Buys are priced at or above the mid and sells at or below it, so an incoming
    order crosses any resting order on the opposite side. The book therefore holds
    only the transient side imbalance (hundreds of orders), and we measure steady-
    state matching throughput rather than unbounded memory growth.
    """
    rng = random.Random(seed)
    accounts = [f"acct-{i}" for i in range(8)]
    cmds: list[SubmitCommand] = []
    for i in range(n):
        if rng.random() < 0.5:
            side, price = Side.BUY, MID + rng.randint(0, 6) * TICK
        else:
            side, price = Side.SELL, MID - rng.randint(0, 6) * TICK
        tif = TimeInForce.IOC if rng.random() < 0.05 else TimeInForce.GTC
        cmds.append(SubmitCommand(
            command_id=f"c{i}", trace_id=f"t{i}", ts_ns=i + 1,
            order_id=f"o{i}", account_id=rng.choice(accounts),
            side=side, order_type=OrderType.LIMIT, tif=tif,
            qty=rng.randint(1, 10), price=price))
    return cmds


@dataclass
class Result:
    n: int
    seconds: float
    orders_per_sec: float
    p50_us: float
    p99_us: float
    final_book_size: int


def run(n: int, seed: int) -> Result:
    commands = make_commands(n, seed)
    perf = time.perf_counter_ns

    # Pass 1 — throughput: an untimed loop, so per-apply timing does not distort it.
    engine = MatchingEngine("BENCH", tick_size=TICK)
    start = perf()
    for cmd in commands:
        engine.apply(cmd)
    seconds = (perf() - start) / 1e9
    final_book_size = len(engine.book)

    # Pass 2 — latency: a fresh engine, timing each apply (this instrumentation
    # is why throughput is measured separately, above).
    lat_engine = MatchingEngine("BENCH", tick_size=TICK)
    latencies = [0.0] * n
    for i, cmd in enumerate(commands):
        t0 = perf()
        lat_engine.apply(cmd)
        latencies[i] = perf() - t0

    latencies.sort()
    p50 = latencies[int(n * 0.50)] / 1000.0
    p99 = latencies[int(n * 0.99)] / 1000.0
    return Result(n, seconds, n / seconds, p50, p99, final_book_size)


def git_commit() -> str:
    try:
        return subprocess.check_output(
            ["git", "rev-parse", "--short", "HEAD"], text=True).strip()
    except (subprocess.SubprocessError, OSError):
        return "unknown"


def record(result: Result) -> None:
    RESULTS.parent.mkdir(parents=True, exist_ok=True)
    new_file = not RESULTS.exists()
    with RESULTS.open("a", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        if new_file:
            w.writerow(["timestamp", "git_commit", "machine", "cpu", "python",
                        "n_orders", "orders_per_sec", "p50_us", "p99_us", "final_book_size"])
        w.writerow([
            datetime.now(UTC).isoformat(timespec="seconds"),
            git_commit(),
            platform.platform(),
            platform.processor() or "unknown",
            platform.python_version(),
            result.n,
            f"{result.orders_per_sec:.0f}",
            f"{result.p50_us:.2f}",
            f"{result.p99_us:.2f}",
            result.final_book_size,
        ])


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--n", type=int, default=1_000_000, help="number of orders")
    parser.add_argument("--seed", type=int, default=42, help="RNG seed")
    parser.add_argument("--no-record", action="store_true", help="do not append to the CSV")
    args = parser.parse_args(argv)

    result = run(args.n, args.seed)
    print(f"orders           : {result.n:,}")
    print(f"elapsed          : {result.seconds:.3f} s")
    print(f"throughput       : {result.orders_per_sec:,.0f} orders/sec")
    print(f"apply latency p50: {result.p50_us:.2f} us")
    print(f"apply latency p99: {result.p99_us:.2f} us")
    print(f"final book size  : {result.final_book_size:,} resting orders")
    if not args.no_record:
        record(result)
        print(f"recorded to {RESULTS}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
