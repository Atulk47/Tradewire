# =============================================================================
# shared/redis.py  ·  LAYER: shared infrastructure
# WHAT: One-liner factory for an async Redis client. Redis is used two ways:
#       (1) the API's rate limiter, and (2) market data's live projections +
#       pub/sub channels that fan out to WebSocket clients.
# BULLET: #2 (Redis pub/sub → WebSockets).
# =============================================================================
"""Async Redis client factory."""

from __future__ import annotations

from redis.asyncio import Redis

from shared.config import settings


def make_redis(url: str | None = None) -> Redis:
    """Create an async Redis client (string responses)."""
    return Redis.from_url(url or settings.redis_url, decode_responses=True)
