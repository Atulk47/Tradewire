# Phase 8 — Reconciler, observability and chaos

## What was built

The parts that let you *trust* the exchange under stress: an independent watchdog
that re-checks the books, a dashboard to watch the system live, and scripts that
break things on purpose and prove nothing was lost.

- **Reconciler** — a service that runs every 30 s (and `make reconcile` on demand)
  and checks invariants I1–I8 against Postgres, one SQL query each, exporting
  `reconciliation_failures_total`.
- **Observability** — a Grafana dashboard (auto-provisioned) with panels for API
  rate/latency, 429s, outbox lag, engine apply latency, trades/sec per symbol,
  settlement lag, reconciliation failures and WebSocket connections; every log line
  already carries `trace_id`, `service` and (when known) `symbol`.
- **Chaos** — `kill_engine/settlement/relay.sh`, `pause_postgres.sh` and
  `duplicate_trades.py`, each ending in the reconciler + replay check.

```mermaid
flowchart LR
  PG[(Postgres)] --> REC[Reconciler\nI1-I8 in SQL] --> M[(reconciliation_failures_total)]
  subgraph chaos
    K[kill / pause / duplicate] --> V[verify.sh\nreconciler + replay]
  end
  SVC[every service] -->|/metrics| P[(Prometheus)] --> G[Grafana dashboard]
```

## Concepts from first principles

- **Defense in depth for correctness.** Constraints (trigger, CHECK, UNIQUE) stop
  bad writes at the door, but a bug or a manual change can still drift the data. An
  *independent* reader that recomputes the invariants is a second, out-of-band
  check — the same reason banks reconcile ledgers rather than trusting the app.

- **Invariants as queries.** Each invariant is a property of the whole dataset, so
  it's naturally a SQL aggregate: "every journal nets to zero," "every balance
  equals its postings." The query returns the *rows that break the rule*, which is
  both the test and the debugging output.

- **You can't claim resilience you didn't test.** "Kill any service and recover
  with no lost trades" is only credible if something injects the kill and then
  checks the result. Chaos engineering is exactly this: break it on purpose, then
  assert the invariants.

- **Observability = metrics + logs that correlate.** Metrics (Prometheus counters
  and histograms) tell you *what* is happening — rate, latency, lag. Correlated
  logs (a `trace_id` threaded from the API through settlement) tell you *why* a
  specific request behaved as it did. You need both.

- **RED/USE on a dashboard.** The panels follow the usual shape: Rate, Errors and
  Duration for the API; lag and latency for the pipeline; and the one number that
  matters most here — reconciliation failures, which should always be zero.

## Code walkthrough (read in this order)

1. **[services/reconciler/reconciler.py](../../services/reconciler/reconciler.py)**
   — the eight checks as SQL, `run_once` (report + metrics) and `run_forever`.
2. **[services/reconciler/__main__.py](../../services/reconciler/__main__.py)** —
   the loop, and `--once` (exit 1 on failure) used by `make reconcile` and chaos.
3. **[chaos/verify.sh](../../chaos/verify.sh)** — the shared gate: reconciler +
   replay.
4. **[chaos/duplicate_trades.py](../../chaos/duplicate_trades.py)** and the
   `kill_*` / `pause_postgres.sh` scripts.
5. **[infra/grafana/dashboards/tradewire.json](../../infra/grafana/dashboards/tradewire.json)**
   and **[infra/prometheus.yml](../../infra/prometheus.yml)** — the dashboard and
   scrape config.

## The bug this phase caught

This isn't hypothetical. The first time the reconciler ran under chaos load it
flagged **I4** (a balance no longer equalled the sum of its postings) and **I2**
(supply didn't net to zero), off by a fixed 75,075 paise. The cause was a classic
**lost update**: `post_journal` did `balance.amount += delta` — a read-modify-write
— so when the API placed a hold on a trader while settlement posted a trade on the
*same* balance, one update clobbered the other. It never showed in the low-load
tests; the concurrency of chaos load surfaced it in seconds. The fix was an atomic
`UPDATE balances SET amount = amount + :delta` ([ADR 0022](../decisions/0022-atomic-balance-increments.md)).
After it, **614 concurrent trades plus an engine kill leave all eight invariants
holding**. That is exactly why an independent reconciler earns its keep.

## Design decisions and trade-offs

- **Reconciler re-checks invariants in SQL** — [ADR 0020](../decisions/0020-reconciler-sql-invariant-checks.md).
- **Chaos gated by the reconciler and replay** — [ADR 0021](../decisions/0021-chaos-gated-by-reconciler-and-replay.md).
- **A couple of invariants (I5, I8) span asynchronously-updated tables**, so they
  are asserted at rest (when the chaos load stops), not mid-flight.
- **Kafka consumer-lag panel needs an exporter.** The dashboard includes the panel;
  it stays empty until a `kafka-lag-exporter` is scraped — a documented gap rather
  than a fake number.

## Try it yourself

Check the live books at any time:

```bash
make reconcile          # runs every I1-I8 check against Postgres; exit 1 on failure
```

Observed on the live stack (2026-09-20): `reconcile: all 8 invariants hold`.

Prove duplicate delivery is harmless (settlement dedupes; I7):

```bash
CHAOS_DUP_FRACTION=1.0 uv run python chaos/duplicate_trades.py
```

Observed: re-published every trade, the `TRADE_SETTLEMENT` journal count was
**unchanged**, and the reconciler + replay both passed — "all invariants hold after
duplicate delivery". Open Grafana at http://localhost:3000 for the dashboard.

For the kill/pause scripts, start load in one terminal and the script in another:

```bash
./chaos/load.sh &            # random orders through the API
ROUNDS=3 ./chaos/kill_engine.sh   # SIGKILL the engine 3×; ends by verifying invariants
```

## Interview questions

1. **Why a reconciler if the database already enforces some invariants?** *Because
   enforcement can be bypassed — a bug, a manual fix, a migration — and some
   invariants (conservation of supply, hold sufficiency, uncrossed book) aren't a
   single-row constraint. The reconciler is an independent reader that recomputes
   the invariants from committed state and alerts on drift.*

2. **How do you express an invariant as a check?** *As a SQL query that returns the
   rows violating it; empty means it holds. E.g. I4 groups postings per ledger
   account and finds any where the balance disagrees with the sum of postings.*

3. **What does a chaos script actually prove?** *That after injecting a failure —
   killing a service, pausing the DB, duplicating trades — every invariant still
   holds. Each script ends by running the reconciler (I1–I8) and the replay check
   (I9/I10), and fails loudly otherwise.*

4. **Duplicate trades are re-published. Why doesn't money move twice?** *Settlement
   is idempotent: a `processed_events` row per event id and a UNIQUE `trade_id` on
   the settlement journal (I7). Re-publishing every trade leaves the journal count
   unchanged — verified by the chaos script.*

5. **How would you debug a slow order end-to-end?** *Follow its `trace_id`. Every
   log line — API, engine, settlement — carries it, so you can reconstruct the
   whole path; the dashboard's latency and lag panels point you at the slow stage
   first.*

6. **Which invariants can't the reconciler check, and who does?** *I9 (byte-
   identical replay) and I10 (gap-free sequence) are properties of the Kafka log,
   not Postgres. The replay tests and the chaos replay check cover them; the
   property tests also assert I6 and I8 continuously.*

7. **What's the single most important panel here?** *Reconciliation failures. Rate
   and latency tell you about performance; a non-zero reconciliation failure means
   the books are wrong, which is the one thing this system must never be.*
