"""Engine recovery-time benchmark (spec §8).

Recovery is dominated by *replay*: after a crash the engine restores its latest
snapshot and re-applies the commands since that snapshot's offset. This measures
exactly that — restore a snapshot taken ``gap`` commands ago, then replay ``gap``
commands — for a few gap sizes, in-process, so the number is a property of the
engine and not of the container/host I/O. (A full container restart adds a fixed
process-start cost on top; the replay is what snapshots bound.)

    uv run python bench/recovery_time.py

Appends to ``bench/results/recovery_time.csv`` with the machine spec and git commit.
"""

from __future__ import annotations

import csv
import platform
import random
import subprocess
import time
from datetime import UTC, datetime
from pathlib import Path

from core.matching import MatchingEngine
from core.orders import CancelCommand, OrderType, Side, SubmitCommand, TimeInForce
from core.snapshot import dump_state, load_state

RESULTS = Path(__file__).parent / "results" / "recovery_time.csv"
SYMBOL = "INFY"
TICK = 5
GAPS = [1_000, 5_000, 10_000]        # commands to replay (10k = the snapshot interval)
TOTAL = 100_000


def _session(seed: int, n: int) -> list[SubmitCommand | CancelCommand]:
    rng = random.Random(seed)
    accounts = [f"a{i}" for i in range(5)]
    recent: list[str] = []
    cmds: list[SubmitCommand | CancelCommand] = []
    for i in range(1, n + 1):
        if recent and rng.random() < 0.08:
            cmds.append(CancelCommand(
                command_id=f"c{i}", trace_id="t", ts_ns=i,
                order_id=rng.choice(recent), account_id=rng.choice(accounts)))
            continue
        cmds.append(SubmitCommand(
            command_id=f"c{i}", trace_id="t", ts_ns=i,
            order_id=f"o{i}", account_id=rng.choice(accounts), side=rng.choice(list(Side)),
            order_type=OrderType.LIMIT, tif=TimeInForce.GTC, qty=rng.randint(1, 25),
            price=rng.randrange(9800, 10200, TICK)))
        recent.append(f"o{i}")
        if len(recent) > 500:
            recent.pop(0)
    return cmds


def _measure(cmds: list[SubmitCommand | CancelCommand], gap: int) -> tuple[float, float, int]:
    """Return (snapshot_bytes, replay_seconds, events) for replaying the last `gap`."""
    split = len(cmds) - gap
    engine = MatchingEngine(SYMBOL, tick_size=TICK)
    for cmd in cmds[:split]:
        engine.apply(cmd)
    blob = dump_state(engine, set())

    restored, _ = load_state(blob, tick_size=TICK, collar_pct=5)
    start = time.perf_counter()
    events = 0
    for cmd in cmds[split:]:
        events += len(restored.apply(cmd))
    replay_s = time.perf_counter() - start
    return len(blob), replay_s, events


def main() -> int:
    print(f"building a {TOTAL:,}-command session...")
    cmds = _session(seed=20260920, n=TOTAL)
    commit = subprocess.run(["git", "rev-parse", "--short", "HEAD"],
                            capture_output=True, text=True).stdout.strip()
    machine = platform.platform()
    ts = datetime.now(UTC).isoformat(timespec="seconds")

    RESULTS.parent.mkdir(parents=True, exist_ok=True)
    write_header = not RESULTS.exists() or RESULTS.stat().st_size == 0
    with RESULTS.open("a", newline="") as f:
        w = csv.writer(f)
        if write_header:
            w.writerow(["timestamp", "git_commit", "machine", "gap_commands",
                        "snapshot_bytes", "replay_seconds", "commands_per_sec", "events"])
        print(f"\n{'gap':>8} {'snapshot':>10} {'replay':>9} {'cmds/sec':>10}")
        for gap in GAPS:
            snap_bytes, replay_s, events = _measure(cmds, gap)
            cps = gap / replay_s if replay_s else 0.0
            w.writerow([ts, commit, machine, gap, snap_bytes, round(replay_s, 4),
                        round(cps, 0), events])
            print(f"{gap:>8,} {snap_bytes / 1024:>7.0f} KB {replay_s:>7.3f}s {cps:>10,.0f}")
    print(f"\nrecorded to {RESULTS}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
