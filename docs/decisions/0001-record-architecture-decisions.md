# 1. Record architecture decisions

Date: 2026-09-17

## Status

Accepted

## Context

Tradewire makes several non-obvious engineering choices (transactional outbox, single-
threaded matching, at-least-once + idempotency, double-entry ledger). Future readers —
including the author preparing for interviews — need to know *why* each choice was made,
not just *what* the code does.

## Decision

We keep short Architecture Decision Records (ADRs) in `docs/decisions/`, one file per
decision, numbered sequentially. Each ADR states the **context**, the **decision**, and
the **consequences**. Any non-obvious decision made while building a phase gets an ADR
before that phase is considered done.

## Consequences

- The reasoning behind the system is captured next to the code, in version control.
- The README's "Design decisions" section links to these ADRs.
- ADRs are immutable once accepted; a later change supersedes rather than edits them.
