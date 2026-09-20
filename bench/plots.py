"""Render benchmark CSVs into PNG charts under docs/images/ (spec §8, §10).

    uv run python bench/plots.py

Reads the latest rows from bench/results/*.csv and writes:
- docs/images/recovery_time.png   — replay time vs snapshot gap
- docs/images/engine_throughput.png — core matching throughput and apply latency
"""

from __future__ import annotations

import csv
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

RESULTS = Path(__file__).parent / "results"
IMAGES = Path(__file__).parent.parent / "docs" / "images"
INK = "#1f2a37"
ACCENT = "#388bfd"
GREEN = "#2ea043"


def _rows(name: str) -> list[dict[str, str]]:
    path = RESULTS / name
    if not path.exists() or path.stat().st_size == 0:
        return []
    with path.open(newline="") as f:
        return list(csv.DictReader(f))


def recovery_chart() -> None:
    rows = _rows("recovery_time.csv")
    if not rows:
        return
    latest = rows[-1]["timestamp"]
    rows = [r for r in rows if r["timestamp"] == latest]
    gaps = [int(r["gap_commands"]) for r in rows]
    secs = [float(r["replay_seconds"]) for r in rows]

    fig, ax = plt.subplots(figsize=(6, 3.6), dpi=120)
    ax.plot(gaps, secs, "-o", color=ACCENT, linewidth=2, markersize=6)
    for g, s in zip(gaps, secs, strict=True):
        ax.annotate(f"{s:.2f}s", (g, s), textcoords="offset points", xytext=(0, 8),
                    ha="center", fontsize=9, color=INK)
    ax.set_title("Crash recovery: replay time vs snapshot gap", color=INK)
    ax.set_xlabel("commands replayed since snapshot")
    ax.set_ylabel("replay time (seconds)")
    ax.grid(True, alpha=0.3)
    ax.set_ylim(bottom=0)
    fig.tight_layout()
    fig.savefig(IMAGES / "recovery_time.png")
    plt.close(fig)
    print("wrote docs/images/recovery_time.png")


def throughput_chart() -> None:
    rows = _rows("engine_core_throughput.csv")
    if not rows:
        return
    r = max(rows, key=lambda x: int(x["n_orders"]))  # the biggest, most representative run
    ops = int(r["orders_per_sec"])
    p50, p99 = float(r["p50_us"]), float(r["p99_us"])

    fig, (a1, a2) = plt.subplots(1, 2, figsize=(7, 3.4), dpi=120)
    a1.bar(["orders/sec"], [ops], color=GREEN, width=0.5)
    a1.set_title("Engine core throughput", color=INK)
    a1.annotate(f"{ops:,}", (0, ops), textcoords="offset points", xytext=(0, 6),
                ha="center", fontsize=11, color=INK)
    a1.set_ylim(top=ops * 1.25)
    a2.bar(["p50", "p99"], [p50, p99], color=ACCENT, width=0.6)
    a2.set_title("Apply latency (µs)", color=INK)
    for i, v in enumerate([p50, p99]):
        a2.annotate(f"{v:.0f}", (i, v), textcoords="offset points", xytext=(0, 6),
                    ha="center", fontsize=10, color=INK)
    a2.set_ylim(top=p99 * 1.3)
    fig.suptitle(f"1,000,000 single-symbol orders, in-process ({r['machine'].split('-')[0]})",
                 fontsize=9, color=INK)
    fig.tight_layout()
    fig.savefig(IMAGES / "engine_throughput.png")
    plt.close(fig)
    print("wrote docs/images/engine_throughput.png")


def main() -> int:
    IMAGES.mkdir(parents=True, exist_ok=True)
    recovery_chart()
    throughput_chart()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
