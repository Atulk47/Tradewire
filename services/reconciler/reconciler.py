# =============================================================================
# services/reconciler/reconciler.py  ·  SERVICE 7 of 7: the Reconciler (auditor)
# WHAT: An independent watchdog. Every 30s it runs SQL checks for invariants
#       I1-I8 (e.g. "do all postings sum to zero?", "is any balance negative?",
#       "is every trade settled exactly once?"). Each query returns the OFFENDING
#       rows; empty = healthy. Failures are logged and counted as metrics.
# WHY SEPARATE: it trusts no service's own claim of correctness — it checks the
#       database directly. It actually caught a real lost-update bug once.
# BULLET: #3 (keeps balances consistent independently of application code).
# =============================================================================
"""The reconciler: checks the correctness invariants against Postgres (spec §6.6).

Runs every 30 seconds (and on demand via ``make reconcile``) and verifies the
invariants from §7 that are checkable in the database, I1 through I8. Each check is a SQL
query that returns the *offending rows*; an empty result means the invariant holds.
Failures increment ``reconciliation_failures_total{check=...}`` and are logged with
the exact rows so an operator can see what broke.

I9 (byte-identical replay) and I10 (gap-free sequence) live in the Kafka log, not
Postgres, so they are covered by the replay tests and the chaos replay check rather
than here.
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import Any

from prometheus_client import Counter, Gauge
from sqlalchemy import text
from sqlalchemy.orm import Session, sessionmaker

from shared.logging import get_logger

log = get_logger("reconciler")

reconciliation_failures_total = Counter(
    "reconciliation_failures_total", "Invariant check failures", ["check"])
reconciliation_last_run = Gauge(
    "reconciliation_last_run_timestamp", "Unix time of the last reconciliation run")
reconciliation_ok = Gauge(
    "reconciliation_ok", "1 if the last run passed every check, else 0")


@dataclass(frozen=True, slots=True)
class Check:
    invariant: str
    description: str
    sql: str


# Each query returns the rows that VIOLATE the invariant (empty = healthy).
CHECKS: list[Check] = [
    Check("I1", "journal postings sum to zero per asset", """
        SELECT p.journal_id, la.asset, SUM(p.amount) AS total
        FROM postings p JOIN ledger_accounts la ON p.ledger_account_id = la.id
        GROUP BY p.journal_id, la.asset
        HAVING SUM(p.amount) <> 0
    """),
    Check("I2", "total supply of each asset is conserved (nets to zero)", """
        SELECT la.asset, SUM(b.amount) AS total
        FROM balances b JOIN ledger_accounts la ON b.ledger_account_id = la.id
        GROUP BY la.asset
        HAVING SUM(b.amount) <> 0
    """),
    Check("I3", "no AVAILABLE/HELD balance is negative", """
        SELECT b.ledger_account_id, la.asset, la.kind, b.amount
        FROM balances b JOIN ledger_accounts la ON b.ledger_account_id = la.id
        WHERE la.kind <> 'EXCHANGE' AND b.amount < 0
    """),
    Check("I4", "each balance equals the sum of its postings", """
        SELECT b.ledger_account_id, b.amount AS balance, COALESCE(SUM(p.amount), 0) AS posted
        FROM balances b LEFT JOIN postings p ON p.ledger_account_id = b.ledger_account_id
        GROUP BY b.ledger_account_id, b.amount
        HAVING b.amount <> COALESCE(SUM(p.amount), 0)
    """),
    Check("I5", "every open order's hold covers what it can still consume", """
        SELECT o.id, o.side, o.price, o.qty, o.filled_qty, h.amount_remaining
        FROM orders o JOIN holds h ON h.order_id = o.id
        WHERE o.status IN ('PENDING', 'OPEN', 'PARTIALLY_FILLED') AND o.price IS NOT NULL
          AND h.amount_remaining < (
            CASE WHEN o.side = 'BUY' THEN (o.qty - o.filled_qty) * o.price
                 ELSE (o.qty - o.filled_qty) END)
    """),
    Check("I6", "filled_qty never exceeds qty", """
        SELECT id, symbol, qty, filled_qty FROM orders WHERE filled_qty > qty
    """),
    Check("I7", "each trade is settled at most once", """
        SELECT trade_id, COUNT(*) AS settlements
        FROM journal_entries
        WHERE kind = 'TRADE_SETTLEMENT' AND trade_id IS NOT NULL
        GROUP BY trade_id HAVING COUNT(*) > 1
    """),
    Check("I8", "no symbol's book rests crossed (best bid >= best ask)", """
        SELECT bid.symbol, MAX(bid.price) AS best_bid, MIN(ask.price) AS best_ask
        FROM orders bid JOIN orders ask ON ask.symbol = bid.symbol
        WHERE bid.side = 'BUY' AND ask.side = 'SELL'
          AND bid.status IN ('OPEN', 'PARTIALLY_FILLED')
          AND ask.status IN ('OPEN', 'PARTIALLY_FILLED')
          AND bid.price IS NOT NULL AND ask.price IS NOT NULL
        GROUP BY bid.symbol HAVING MAX(bid.price) >= MIN(ask.price)
    """),
]


@dataclass(slots=True)
class Report:
    passed: bool = True
    violations: dict[str, list[dict[str, Any]]] = field(default_factory=dict)

    def summary(self) -> str:
        if self.passed:
            return f"all {len(CHECKS)} invariants hold"
        broken = ", ".join(f"{k}({len(v)})" for k, v in self.violations.items())
        return f"FAILED: {broken}"


def run_once(session: Session) -> Report:
    """Run every check once; return a report of any violations."""
    report = Report()
    for check in CHECKS:
        rows = [dict(r._mapping) for r in session.execute(text(check.sql))]
        if rows:
            report.passed = False
            report.violations[check.invariant] = rows
            reconciliation_failures_total.labels(check.invariant).inc()
            log.error("reconcile.violation", invariant=check.invariant,
                      description=check.description, count=len(rows), rows=rows[:20])
    reconciliation_last_run.set(time.time())
    reconciliation_ok.set(1 if report.passed else 0)
    log.info("reconcile.done", result=report.summary())
    return report


def run_forever(factory: sessionmaker[Session], *, interval: float = 30.0) -> None:
    """Reconcile on a fixed interval forever."""
    log.info("reconciler.started", interval=interval)
    while True:
        with factory() as session:
            run_once(session)
        time.sleep(interval)
