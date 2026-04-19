"""Redis-backed sliding-window rate limiter."""

from __future__ import annotations

import time
from typing import Annotated

from fastapi import Depends, HTTPException, Request, status
import redis.asyncio as aioredis

from .config import settings


async def get_redis(request: Request) -> aioredis.Redis:
    """Retrieve the Redis pool from app state."""
    return request.app.state.redis


async def rate_limit(
    request: Request,
    redis_pool: Annotated[aioredis.Redis, Depends(get_redis)],
) -> None:
    """Enforce per-IP sliding-window rate limit."""
    client_ip = request.client.host if request.client else "unknown"
    window = settings.rate_limit_window_seconds
    limit = settings.rate_limit_per_user
    key = f"rate:{client_ip}"

    now = time.time()
    pipe = redis_pool.pipeline()
    pipe.zremrangebyscore(key, 0, now - window)
    pipe.zadd(key, {str(now): now})
    pipe.zcard(key)
    pipe.expire(key, window)
    results = await pipe.execute()
    request_count = results[2]

    if request_count > limit:
        raise HTTPException(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            detail=f"Rate limit exceeded: {limit} requests per {window}s",
        )
