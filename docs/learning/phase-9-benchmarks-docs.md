# Phase 9 — Benchmarks and documentation

## What was built

The last mile: honest measurements, a runnable demo, and the docs that let a recruiter
understand the project in two minutes and let the author defend every choice.

- **Benchmarks** (`bench/`): engine core throughput, engine recovery (replay) time, and
  end-to-end API latency — each writing a CSV to `bench/results/` tagged with the
  machine and git commit.
- **`make demo`**: three bots trade against each other for 60 seconds so the UI, book,
  tape and balances move.
- **`make plots`**: renders the CSVs into PNG charts under `docs/images/`.
- **Docs**: a results table and charts in the README, `docs/architecture.md`, a
  `00-reading-order.md`, and `docs/interview-guide.md` — all with the real numbers.

## Concepts from first principles

- **Measure the right layer.** The matching engine's throughput is a property of the
  *code*, so it's measured in-process (no Kafka, no network) — that number travels with
  the repo. End-to-end throughput is a property of the *deployment* (workers, I/O,
  broker), so it's reported with its caveats, not as the headline.

- **Recovery time is replay time.** What a user cares about after a crash is "how long
  until it's back." Snapshots bound that to replaying one snapshot interval, so the
  benchmark measures exactly that — restore a snapshot, replay the gap — which is both
  honest and environment-independent.

- **Percentiles, not averages.** Latency is reported as p50/p95/p99 because the tail is
  what hurts. An average hides the slow requests that a real user would notice.

- **Honesty is a feature.** Reporting a mediocre end-to-end number *with the reason*
  (single-worker dev container, Docker volume I/O) is more credible than a suspiciously
  round headline. An interviewer trusts numbers you can explain and reproduce.

## Code walkthrough (read in this order)

1. **[bench/engine_throughput.py](../../bench/engine_throughput.py)** — pure-core
   throughput and apply-latency percentiles.
2. **[bench/recovery_time.py](../../bench/recovery_time.py)** — snapshot restore +
   replay time vs gap size.
3. **[bench/end_to_end_latency.py](../../bench/end_to_end_latency.py)** — API latency
   and throughput under concurrency, plus settlement lag from Prometheus.
4. **[bench/demo.py](../../bench/demo.py)** and **[bench/plots.py](../../bench/plots.py)**.

## Design decisions and trade-offs

- **In-process where the number is a code property; live where it's a deployment
  property.** Engine and recovery are in-process; API latency is against the container.
- **Charts from CSVs, not screenshots.** `make plots` regenerates the PNGs from
  `bench/results/`, so the charts always match committed data.
- **Static badges.** The repo has no remote yet, so the README uses static shields
  (tests, coverage) rather than CI badges that would 404 — swap them for live badges
  once the repo is pushed.

## Try it yourself

```bash
make bench     # engine throughput + recovery time -> bench/results/*.csv
make plots     # -> docs/images/*.png
make up && make seed && make demo   # watch three bots trade at http://localhost:5173
```

Observed on 2026-09-20: engine ~13,000 orders/sec (p99 apply 332 µs); recovery replays a
10,000-command interval in ~0.34 s; a single order's API round-trip is ~80 ms.

## Interview questions

1. **Why report engine throughput in-process instead of end-to-end?** *Because it's a
   property of the matching code, not the deployment. In-process isolates the algorithm
   from Kafka, the network and disk, so the number is reproducible anywhere. End-to-end
   throughput depends on how many API workers and brokers you run, so I report it
   separately and with its caveats.*

2. **Your end-to-end number is modest. Why, and is that a problem?** *On the dev stack
   it's a single API worker and Docker Desktop volume I/O — an environment limit, not a
   design one. The design shards by account and symbol, so it scales out with more
   workers and instances. A single order is ~80 ms; the bottleneck is concurrency on one
   worker, not the pipeline.*

3. **What exactly does "recovery time" measure?** *The replay after a crash: restore the
   latest snapshot and re-apply the commands since its offset. That's what snapshots
   bound — ~0.34 s for a 10,000-command interval here. A full container restart adds a
   fixed process-start cost on top, but the replay is the part that scales with load.*

4. **How do you keep the reported numbers trustworthy?** *Every benchmark writes a CSV
   with the machine spec and git commit, and `make plots` renders charts straight from
   those CSVs — so the README's charts can't drift from the measured data.*
