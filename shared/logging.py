"""Structured JSON logging with a trace id (spec quality bar §2).

Every service calls :func:`configure_logging` once at startup and uses
:func:`get_logger`. A ``trace_id`` bound with :func:`bind_trace_id` is carried on
every log line for that request, so a single order can be followed from the API
through settlement.
"""

from __future__ import annotations

import logging
from typing import Any

import structlog


def configure_logging(level: str = "INFO") -> None:
    logging.basicConfig(format="%(message)s", level=getattr(logging, level.upper(), logging.INFO))
    structlog.configure(
        processors=[
            structlog.contextvars.merge_contextvars,
            structlog.processors.add_log_level,
            structlog.processors.TimeStamper(fmt="iso"),
            structlog.processors.StackInfoRenderer(),
            structlog.processors.format_exc_info,
            structlog.processors.JSONRenderer(),
        ],
        wrapper_class=structlog.make_filtering_bound_logger(
            getattr(logging, level.upper(), logging.INFO)),
        cache_logger_on_first_use=True,
    )


def get_logger(name: str | None = None) -> Any:
    return structlog.get_logger(name)


def bind_trace_id(trace_id: str, **extra: str) -> None:
    """Bind trace_id (and any extra context) to all logs on this task/request."""
    structlog.contextvars.bind_contextvars(trace_id=trace_id, **extra)


def clear_context() -> None:
    structlog.contextvars.clear_contextvars()
