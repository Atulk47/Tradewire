# CLAUDE.md — working guide for Tradewire

Tradewire is a small but production-grade, **event-sourced stock exchange**. Clients place
orders over an API, a per-symbol matching engine pairs them, trades settle into a
double-entry ledger, and live market data streams to browsers. Every state change is a
Kafka event, so the whole exchange can be rebuilt by replaying its history.

The full specification lives in [docs/SPEC.md](docs/SPEC.md). Read it before making
non-trivial changes.

## Golden rules

- **Correctness first.** No money or shares are ever created, lost or double-counted —
  even under crashes, retries and duplicate delivery. The invariants (I1–I10 in the spec,
  §7) are checked by tests, the reconciler and chaos runs.
- **Integers only for money and quantities.** Cash is integer **paise** (₹1 = 100 paise);
  quantities are integer **shares**. Floats are forbidden in any money path.
- **Keep the core pure.** `core/` (matching, ledger, money, events) is plain Python with
  no I/O, so it is easy to test and to explain. All side effects live in `services/`.
- **Deterministic engine.** The same command sequence must always yield the same events
  and the same per-symbol sequence numbers. No randomness, no wall-clock in matching.
- **Ledger is the source of truth.** Balances are a derived projection; postings in a
  journal entry always sum to zero per asset.

## Workflow (one phase at a time)

Build proceeds through the 10 phases in §9 of the spec. For each phase:

1. Finish the phase and make **all its acceptance checks pass**.
2. Every business rule has a **unit test**; every service has an **integration test**.
   `make test` must pass before moving on.
3. Small, meaningful **conventional commits** (`feat(engine): add partial fills`) — never
   one giant commit per phase.
4. Record any non-obvious decision as a short ADR in `docs/decisions/`.
5. Write the phase **learning note** `docs/learning/phase-N-<name>.md` with the six parts
   from §2 of the spec (what was built + diagram, concepts from first principles, code
   walkthrough, trade-offs, try-it-yourself, interview Q&A).
6. Run it on the live stack (`make up`), capture output, then summarize and stop.

## Quality bar

- Python 3.12, full type hints. `mypy --strict` clean on `core/`; `ruff` clean everywhere.
- Structured JSON logs carrying a `trace_id` from API request through settlement.
- Every service exposes `/healthz` and `/metrics`.
- No secrets in the repo; config comes from env vars (`.env.example` is checked in).

## Common commands

```bash
make install      # sync the uv environment
make up           # start infra (Kafka, Postgres, Redis, Prometheus, Grafana), wait healthy
make down         # stop the stack
make lint         # ruff
make typecheck    # mypy
make test         # full test suite
```

On Windows without GNU Make, use `.\make.ps1 <target>` instead.

## Layout

- `core/` — pure domain: `money`, `orders`, `orderbook`, `matching`, `ledger`, `events`.
- `services/` — `api`, `outbox_relay`, `engine`, `settlement`, `marketdata`, `reconciler`.
- `shared/` — kafka/db/redis/logging/metrics helpers.
- `migrations/` — Alembic. `web/` — React UI. `infra/` — Prometheus + Grafana.
- `tests/` — `unit`, `property`, `integration`, `replay`.
- `bench/` — load generators + results. `chaos/` — failure injection.
- `docs/` — `SPEC.md`, `architecture.md`, `decisions/` (ADRs), `learning/` (per-phase notes).
