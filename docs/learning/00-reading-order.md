# Reading order

A guided path through Tradewire for someone seeing it for the first time. Each phase
note has the same six parts: what was built (with a diagram), the concepts from first
principles, a code walkthrough, the trade-offs, a try-it-yourself, and interview Q&A.

## Start here (30 minutes)

1. **[README](../../README.md)** — the pitch, the results, and the correctness table.
2. **[architecture.md](../architecture.md)** — the order lifecycle, the services, the
   topics, and where correctness comes from.
3. **[Phase 1 — Matching engine](phase-1-matching-engine.md)** — the deterministic
   price-time core (`core/matching.py`, `core/orderbook.py`). Everything else serves
   this.

## The write path (how an order becomes a settled trade)

4. **[Phase 2 — Ledger + database](phase-2-ledger-database.md)** — double-entry money,
   the schema, and the invariants the database enforces.
5. **[Phase 3 — Order API](phase-3-order-api.md)** — idempotent, transactional intake
   and the producer side of the outbox.
6. **[Phase 4 — Relay + engine service](phase-4-relay-and-engine.md)** — the outbox
   relay and the exactly-once matching-engine service.
7. **[Phase 5 — Settlement](phase-5-settlement.md)** — trades become ledger postings,
   exactly once.

## Resilience and the read side

8. **[Phase 6 — Snapshots, recovery & replay](phase-6-snapshots-recovery.md)** — how a
   killed engine recovers with zero lost or duplicated trades.
9. **[Phase 7 — Market data + web UI](phase-7-market-data-web.md)** — Redis views, the
   WebSocket fan-out, and the React UI.
10. **[Phase 8 — Reconciler, observability & chaos](phase-8-reconciler-observability-chaos.md)**
    — the independent invariant check, the dashboard, and the chaos scripts (and the
    real concurrency bug the reconciler caught).
11. **[Phase 9 — Benchmarks & docs](phase-9-benchmarks-docs.md)** — the numbers and how
    they were measured.

## Then

- **[interview-guide.md](../interview-guide.md)** — a 60-second pitch, a 5-minute
  walkthrough, and deep-dive answers with file references.
- **[decisions/](../decisions/)** — the ADRs, one per non-obvious choice.
- **[SPEC.md](../SPEC.md)** — the full specification the project was built from.

## Fastest way to see it run

```bash
make up && make seed && make demo     # three bots trade for 60s
# open http://localhost:5173 (UI) and http://localhost:3000 (Grafana, admin/admin)
make reconcile                        # confirm every invariant holds
```
