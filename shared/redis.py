"""Async Redis client factory."""

from __future__ import annotations

from redis.asyncio import Redis

from shared.config import settings


def make_redis(url: str | None = None) -> Redis:
    """Create an async Redis client (string responses)."""
    return Redis.from_url(url or settings.redis_url, decode_responses=True)
