# =============================================================================
# shared/metrics.py  ·  LAYER: shared infrastructure
# WHAT: Prometheus counters/histograms every service exposes at GET /metrics.
#       Prometheus scrapes them; Grafana dashboards chart request rate, latency,
#       trades, settlement lag and Kafka consumer lag.
# BULLET: #2 (throughput/latency/consumer-lag metrics on Grafana).
# =============================================================================
"""Prometheus metrics helpers shared by services (spec §8).

Each service exposes ``GET /metrics`` via :func:`metrics_response`. Metric
objects are defined next to the code that updates them; the common HTTP ones live
here so every FastAPI service reports request rate and latency the same way.
"""

from __future__ import annotations

from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest

http_requests_total = Counter(
    "http_requests_total", "HTTP requests", ["service", "method", "route", "status"])

http_request_seconds = Histogram(
    "http_request_seconds", "HTTP request latency (seconds)", ["service", "method", "route"])


def metrics_bytes() -> bytes:
    return generate_latest()


CONTENT_TYPE = CONTENT_TYPE_LATEST
