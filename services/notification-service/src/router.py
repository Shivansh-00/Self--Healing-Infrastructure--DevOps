"""Notification router — severity-based routing with deduplication."""

from __future__ import annotations

import hashlib
import time
from typing import Any

import redis.asyncio as aioredis

from shared.logging import get_logger

from .channels import CHANNELS, NotificationChannel
from .config import settings

logger = get_logger(__name__)

# Default severity -> channel routing
ROUTING_RULES: list[dict[str, Any]] = [
    {
        "severity": "critical",
        "channels": ["pagerduty", "slack"],
        "dedup_window": 300,  # 5 min
    },
    {
        "severity": "warning",
        "channels": ["slack"],
        "dedup_window": 900,  # 15 min
    },
    {
        "severity": "info",
        "channels": ["email"],
        "dedup_window": 3600,  # 1 hour (batched)
    },
]


def _build_dedup_key(payload: dict[str, Any]) -> str:
    """Generate a dedup key from anomaly type + service + severity."""
    parts = [
        payload.get("anomaly_type", ""),
        payload.get("service", ""),
        payload.get("severity", ""),
    ]
    raw = ":".join(parts)
    return hashlib.sha256(raw.encode()).hexdigest()[:16]


class NotificationRouter:
    """Routes notifications to the correct channels based on severity."""

    def __init__(self, redis_pool: aioredis.Redis | None = None):
        self._redis = redis_pool
        self._in_memory_dedup: dict[str, float] = {}

    async def route(self, payload: dict[str, Any]) -> list[str]:
        """
        Route a notification payload to the appropriate channels.

        Returns:
            List of channel names that were successfully sent.
        """
        severity = payload.get("severity", "info")
        dedup_key = _build_dedup_key(payload)
        payload["dedup_key"] = dedup_key

        # Find matching routing rule
        rule = next(
            (r for r in ROUTING_RULES if r["severity"] == severity),
            ROUTING_RULES[-1],  # fallback to info
        )

        dedup_window = rule.get("dedup_window", settings.dedup_window_seconds)

        # Check dedup
        if await self._is_duplicate(dedup_key, dedup_window):
            logger.debug(
                "notification_deduped",
                dedup_key=dedup_key,
                severity=severity,
            )
            return []

        # Build notification title
        payload.setdefault(
            "title",
            f"{payload.get('anomaly_type', 'Alert')} on {payload.get('service', 'unknown')}",
        )
        payload.setdefault(
            "message",
            f"Detected {payload.get('anomaly_type', 'anomaly')} "
            f"with confidence {payload.get('confidence', 0):.1%}. "
            f"Current value: {payload.get('current_value', 'N/A')}",
        )

        # Send to channels
        sent: list[str] = []
        channel_names = rule.get("channels", ["slack"])
        for ch_name in channel_names:
            channel = CHANNELS.get(ch_name)
            if channel is None:
                logger.warning("unknown_channel", channel=ch_name)
                continue
            success = await channel.send(payload)
            if success:
                sent.append(ch_name)

        # Mark as sent for dedup
        await self._mark_sent(dedup_key, dedup_window)

        logger.info(
            "notification_routed",
            severity=severity,
            channels=sent,
            dedup_key=dedup_key,
        )
        return sent

    async def _is_duplicate(self, key: str, window: int) -> bool:
        """Check if a notification was already sent within the dedup window."""
        redis_key = f"notif:dedup:{key}"

        if self._redis:
            try:
                existing = await self._redis.get(redis_key)
                return existing is not None
            except Exception:
                pass

        # Fallback to in-memory
        last_sent = self._in_memory_dedup.get(key, 0)
        return (time.time() - last_sent) < window

    async def _mark_sent(self, key: str, window: int) -> None:
        """Mark a notification as sent for dedup."""
        redis_key = f"notif:dedup:{key}"

        if self._redis:
            try:
                await self._redis.setex(redis_key, window, "1")
                return
            except Exception:
                pass

        self._in_memory_dedup[key] = time.time()
