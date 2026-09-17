# 8. Rate limiting with a Redis token bucket in Lua

Date: 2026-09-17

## Status

Accepted

## Context

The API must cap load per account — 50 requests/second, burst 100 (spec §6.1) —
across many API instances that share nothing but Redis. Checking a counter and
then decrementing it in two round-trips would race: two requests could both read
"one token left" and both proceed.

## Decision

A **token bucket** stored in Redis, refilled at 50 tokens/second up to 100,
evaluated by a single **Lua script**. Redis runs the script atomically, so the
read-refill-consume happens with no interleaving. Over the limit returns **429**
with a `Retry-After` header. The current time is passed in from the caller, which
keeps the script deterministic and lets tests drive it at a fixed instant.

## Consequences

- One Redis round-trip per limited request; correct under concurrency and across
  instances.
- The bucket state is disposable — if Redis is unavailable the limiter can fail
  open (a later hardening), consistent with "Redis holds only derived or
  disposable state" (spec §7).
- Tested deterministically: 150 calls at one instant yield exactly 100 allowed
  then 50 × 429, independent of wall-clock timing.
