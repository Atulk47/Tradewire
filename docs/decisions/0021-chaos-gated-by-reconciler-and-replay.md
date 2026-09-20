# 21. Chaos scripts are gated by the reconciler and the replay check

Date: 2026-09-20

## Status

Accepted

## Context

"Any single service can be killed under load and the system recovers with no lost
or duplicated trades" is a headline claim (spec §1). A claim like that is only
worth anything if it is *checked* — injecting failure without verifying the
aftermath proves nothing. We need failure-injection scripts and a single, trusted
way to decide whether the system is still correct after them.

## Decision

The `chaos/` scripts inject one failure each and then **end by running the same
verification**: `chaos/verify.sh` runs the reconciler (`--once`) and the replay
check (`scripts.replay --verify`), and fails loudly (non-zero) if either does.

- `kill_engine.sh` / `kill_settlement.sh` / `kill_relay.sh` SIGKILL a container
  repeatedly; docker-compose's restart policy brings it back.
- `pause_postgres.sh` freezes the database for 10 s at a time.
- `duplicate_trades.py` re-publishes a fraction of `trades` (forced to 100% via
  `CHAOS_DUP_FRACTION` for a strong test).

`load.sh` supplies traffic to disrupt. Recovery correctness rests on properties
built in earlier phases: exactly-once engine transactions (ADR 0009), the outbox
(ADR 0010), settlement idempotency (ADR 0012), and snapshot replay (ADR 0016).

## Consequences

- Every chaos run answers one yes/no question — "do all invariants still hold?" —
  using the reconciler (I1–I8) plus replay (I9/I10), the same checks used
  everywhere else. No bespoke per-script assertions.
- Verified by construction: `duplicate_trades.py` at 100% re-publishes every trade
  and the settlement journal count is unchanged (I7), with reconciler + replay
  green.
- The kill/pause scripts need the live Docker stack and a load generator, so they
  are operational tools run by hand, not part of `pytest`; the duplicate-trades
  path is the one that runs unattended.
- The verifier is cross-checked two ways (database state *and* log replay), so a
  failure in either is caught.
