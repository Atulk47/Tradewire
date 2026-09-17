# Phase 4 — Outbox relay + engine service

## What was built

The moving parts that carry an order from the database into the matching engine
and back out as events. Three long-running services plus the Kafka topics they
use:

- **Outbox relay** — polls the `outbox` table and publishes each command to Kafka
  at-least-once, then marks it published.
- **Matching engine service** — consumes `orders.commands`, runs one pure
  `MatchingEngine` per symbol, and produces `orders.events` / `trades` in a single
  Kafka **read-process-write transaction** (exactly-once), deduplicating repeated
  commands.
- **Order-status projector** — consumes `orders.events` and folds them back into
  the `orders` table so the API's reads reflect matching.

Two integration tests on real infra (Testcontainers Postgres + Redis + Kafka)
prove the acceptance criteria.

```mermaid
flowchart LR
  D[(Postgres outbox)] -->|SKIP LOCKED batch| RELAY[Outbox relay]
  RELAY -->|orders.commands| K[(Kafka)]
  K --> ENG[Matching engine]
  ENG -->|orders.events / trades| K
  K --> PROJ[Projector]
  PROJ -->|status, filled_qty| O[(Postgres orders)]
```

## Concepts from first principles

- **Why an outbox and a relay at all.** The API must not lose the tie between "an
  order was committed" and "its command reached Kafka." It can't write to Postgres
  and Kafka in one transaction (no shared commit), so Phase 3 writes the command
  into an `outbox` row *in the order's transaction*, and Phase 4's relay ships that
  row to Kafka afterwards. The database is the single source of truth; Kafka is
  brought into sync by the relay.

- **At-least-once, and why that's fine.** The relay produces a row, waits for the
  broker ack, then marks it published. If it crashes in between, the row is still
  unpublished and gets sent again on restart — so a command can arrive twice. We
  accept that and remove duplicates downstream, which is far simpler than trying to
  make "send" and "mark sent" one atomic step.

- **`FOR UPDATE SKIP LOCKED`.** To let several relays share the work, each claims a
  batch of unpublished rows with `SELECT … FOR UPDATE SKIP LOCKED`: rows another
  relay has already locked are skipped rather than waited on, so two relays never
  grab the same row and never block each other.

- **Exactly-once in the engine (read-process-write).** The engine reads a command,
  produces events, and commits *the consumed offset together with those events in
  one Kafka transaction*. Either both are visible or neither is. A consumer reading
  `read_committed` never sees events from a transaction that aborted. This is what
  keeps the per-symbol sequence numbers exactly right even across crashes.

- **Idempotency has levels.** The relay is at-least-once; the engine dedupes
  commands by `command_id`; the projector makes *absolute* writes (it sets
  `filled_qty`, never adds), so replaying an event changes nothing. Each stage
  assumes the one before it may repeat itself.

## Code walkthrough (read in this order)

1. **[shared/wire.py](../../shared/wire.py)** — the command/event envelope shape
   (from Phase 3) that everything here serializes.
2. **[shared/codec.py](../../shared/codec.py)** — `parse_command` (envelope →
   domain command) and `serialize_event` (event → topic + key + bytes).
3. **[services/outbox_relay/relay.py](../../services/outbox_relay/relay.py)** —
   `publish_batch`: claim with SKIP LOCKED, produce, flush, mark published.
4. **[services/engine/engine_runner.py](../../services/engine/engine_runner.py)** —
   `EngineRunner.process_one`: the Kafka transaction around apply + produce +
   offset commit, and the `command_id` dedup.
5. **[services/projector/projector.py](../../services/projector/projector.py)** —
   `apply_event` and the offset-after-DB-commit loop.
6. **[scripts/create_topics.py](../../scripts/create_topics.py)** — the topics
   (commands/events/trades/settlement + DLQs), partitions and retention.
7. **[shared/kafka.py](../../shared/kafka.py)** / **[shared/opsserver.py](../../shared/opsserver.py)**
   — producer/consumer factories and the `/healthz` + `/metrics` server.

## Design decisions and trade-offs

- **Exactly-once matching engine via Kafka transactions** — [ADR 0009](../decisions/0009-exactly-once-matching-engine.md).
- **Outbox relay delivery (SKIP LOCKED, at-least-once, dedupe downstream)** — [ADR 0010](../decisions/0010-outbox-relay-delivery.md).
- **Projector idempotency (offset-after-commit, absolute writes)** — [ADR 0011](../decisions/0011-projector-idempotency.md).
- **In-memory engine state.** The per-symbol books and the dedup set live in
  memory this phase; snapshots and restore-and-replay come in Phase 6.
- **Not yet in `docker-compose`.** The three services are runnable
  (`python -m services.<name>`) and fully covered by the integration test, but the
  compose wiring for a one-command live stack is deferred to a later pass.

## Try it yourself

The whole pipeline is exercised by the integration test against real Kafka,
Postgres and Redis (spun up by Testcontainers — Docker must be running):

```bash
make test-integration        # or: uv run pytest tests/integration/test_pipeline.py -v
```

Observed on 2026-09-18 (real infra):

```text
tests/integration/test_pipeline.py::test_order_flows_through_kafka_to_events_and_trades PASSED
tests/integration/test_pipeline.py::test_duplicate_command_produces_no_duplicate_events PASSED
2 passed in 74.37s
```

To watch it by hand, start the infra and API (`make up`), create the topics
(`make topics`), then run each service in its own terminal against the stack:

```bash
uv run python -m services.outbox_relay
uv run python -m services.engine
uv run python -m services.projector
```

Place two crossing orders via the API (see the Phase 3 note) and watch them turn
into `orders.events` and `trades`, with the `orders` rows moving to `FILLED`.

**Deliberate thing to observe:** the second test publishes the *same* command
twice through the relay path and asserts the engine emits the order's events only
once — the exactly-once guarantee in action.

## Interview questions

1. **Why not have the API publish to Kafka directly?** *Because a crash could
   commit the order but never send the event (or vice-versa). Writing an `outbox`
   row in the order's own transaction ties them together; the relay ships the
   outbox to Kafka afterwards. Postgres stays the source of truth.*

2. **What does `FOR UPDATE SKIP LOCKED` buy you?** *It lets multiple relay
   instances each claim a different batch of unpublished rows without blocking on
   or double-sending rows another relay already holds — horizontal scaling of the
   relay with no coordination.*

3. **The relay is at-least-once — how do you avoid duplicate trades?** *Duplicates
   are removed downstream. Each command carries a `command_id`; the engine skips a
   command it has already applied, so a re-published command produces no new
   events. Correctness doesn't depend on the relay being exactly-once.*

4. **Explain the engine's exactly-once processing.** *The engine uses a Kafka
   transaction that includes both the produced events and the consumed offset
   (`send_offsets_to_transaction` + `commit_transaction`). They commit atomically,
   so events and progress never diverge, and `read_committed` consumers never see
   the output of an aborted attempt.*

5. **Why is the projector safe if it re-reads an event?** *Its writes are absolute
   — it sets `filled_qty` and `status` to the event's values rather than
   incrementing — and it commits the Kafka offset only after the database commit.
   Redelivery just re-applies the same absolute values, a no-op.*

6. **Where does strict per-symbol ordering come from?** *Not the relay. Events and
   commands are keyed by symbol, so one symbol maps to one partition, and a single
   engine consumes that partition in order. The matching engine is single-threaded
   and deterministic per symbol.*

7. **What's still in memory, and why does that matter?** *The order books and the
   command-dedup set. The offset commit prevents re-reading committed commands
   after a restart, but durable dedup and instant recovery need the state
   persisted — that's Phase 6's snapshots and replay.*

8. **How would you observe relay health in production?** *The relay exports
   `outbox_lag_rows` (unpublished backlog) and `outbox_oldest_unpublished_seconds`
   (age of the oldest unsent row). A rising lag or age means the relay is behind or
   Kafka is unreachable, and every service exposes `/healthz` and `/metrics`.*
