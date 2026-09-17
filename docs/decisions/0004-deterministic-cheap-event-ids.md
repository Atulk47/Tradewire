# 4. Deterministic, cheap event ids; mutable event objects

Date: 2026-09-17

## Status

Accepted

## Context

The event envelope (§5) has a UUID `event_id`. Replay (I9) requires that
re-running the same commands produces **byte-identical** events, so `event_id`
must be a deterministic function of the event, not random. The first
implementation used `uuid.uuid5(namespace, f"{symbol}:{sequence}")`, which is
deterministic — but profiling the engine benchmark showed `uuid5` (a SHA-1 hash
plus UUID formatting) consuming ~50% of runtime, since the engine emits ~3
events per order. Frozen dataclasses added further cost: `frozen=True` sets each
field through `object.__setattr__`, making construction ~2.7× slower than a
plain slotted dataclass, and the engine builds two objects (envelope + payload)
per event.

## Decision

- Derive `event_id` from a per-symbol 48-bit tag (hashed once per symbol and
  cached) placed in the leading UUID groups, with the `sequence` formatted into
  the trailing groups. No per-event hashing. The engine precomputes the symbol
  prefix once and formats only the sequence per event.
- Make `Event` and the payload dataclasses **slotted but mutable** (not frozen).
  They are treated as immutable by convention; dropping `frozen` is purely for
  construction speed on the hot path.

## Consequences

- Engine throughput roughly doubled (from ~7.5k to ~13k orders/sec in the
  single-symbol in-process benchmark on the dev machine).
- `event_id` stays deterministic and unique per `(symbol, sequence)`, so replay
  remains byte-identical. The id is UUID-shaped but not an RFC-4122
  version/variant UUID; nothing depends on those bits.
- Immutability is now a convention rather than enforced. Given the events are
  produced in one place (the engine) and only read downstream, the risk is low
  and the speed-up is worth it. Pure-Python engine speed remains a known
  limitation; the spec's stretch goal is a Rust rewrite of `core/matching`.
