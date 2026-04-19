"""Redis connection helper for caching and rate limiting."""

from __future__ import annotations

import redis.asyncio as aioredis

from .config import RedisSettings
from .logging import get_logger

logger = get_logger(__name__)


async def create_redis_pool(settings: RedisSettings) -> aioredis.Redis:
    """Create an async Redis connection pool."""
    pool = aioredis.from_url(
        settings.url,
        decode_responses=True,
        max_connections=50,
        socket_timeout=5.0,
        socket_connect_timeout=5.0,
        retry_on_timeout=True,
    )
    # Verify connectivity
    await pool.ping()
    logger.info("redis_connected", host=settings.redis_host)
    return pool
