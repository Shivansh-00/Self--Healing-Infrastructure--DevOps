"""Tests for the Notification Service."""

from __future__ import annotations

import hashlib
import os
import sys
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

_service_root = str(Path(__file__).resolve().parent.parent)
_project_root = str(Path(__file__).resolve().parent.parent.parent.parent)
for p in [_service_root, _project_root]:
    if p not in sys.path:
        sys.path.insert(0, p)

os.environ.setdefault("DATABASE_URL", "postgresql+asyncpg://test:test@localhost/test")
os.environ.setdefault("REDIS_HOST", "localhost")

from src.router import (
    ROUTING_RULES,
    NotificationRouter,
    _build_dedup_key,
)


# ── Dedup Key Tests ──────────────────────────────────────────


class TestDedupKey:
    def test_consistent_key(self):
        payload = {
            "anomaly_type": "HIGH_CPU",
            "service": "api-gateway",
            "severity": "critical",
        }
        k1 = _build_dedup_key(payload)
        k2 = _build_dedup_key(payload)
        assert k1 == k2

    def test_different_payloads_different_keys(self):
        p1 = {"anomaly_type": "HIGH_CPU", "service": "svc1", "severity": "critical"}
        p2 = {"anomaly_type": "HIGH_MEMORY", "service": "svc1", "severity": "critical"}
        assert _build_dedup_key(p1) != _build_dedup_key(p2)

    def test_key_length(self):
        payload = {"anomaly_type": "X", "service": "Y", "severity": "Z"}
        key = _build_dedup_key(payload)
        assert len(key) == 16  # SHA256 truncated to 16 chars


# ── Routing Rules Tests ──────────────────────────────────────


class TestRoutingRules:
    def test_critical_routes_to_pagerduty_and_slack(self):
        rule = next(r for r in ROUTING_RULES if r["severity"] == "critical")
        assert "pagerduty" in rule["channels"]
        assert "slack" in rule["channels"]
        assert rule["dedup_window"] == 300

    def test_warning_routes_to_slack(self):
        rule = next(r for r in ROUTING_RULES if r["severity"] == "warning")
        assert "slack" in rule["channels"]
        assert rule["dedup_window"] == 900

    def test_info_routes_to_email(self):
        rule = next(r for r in ROUTING_RULES if r["severity"] == "info")
        assert "email" in rule["channels"]
        assert rule["dedup_window"] == 3600


# ── Router Tests ─────────────────────────────────────────────


class TestNotificationRouter:
    @pytest.mark.asyncio
    async def test_route_sends_to_correct_channels(self):
        """Critical notification should hit pagerduty and slack channels."""
        router = NotificationRouter(redis_pool=None)

        payload = {
            "severity": "critical",
            "anomaly_type": "HIGH_CPU",
            "service": "api-gw",
            "message": "CPU spike",
        }

        # Mock channels to track sends
        mock_pagerduty = AsyncMock()
        mock_pagerduty.send = AsyncMock(return_value=True)
        mock_slack = AsyncMock()
        mock_slack.send = AsyncMock(return_value=True)

        with patch.dict(
            "src.router.CHANNELS",
            {"pagerduty": mock_pagerduty, "slack": mock_slack},
        ):
            sent = await router.route(payload)
            assert "pagerduty" in sent
            assert "slack" in sent

    @pytest.mark.asyncio
    async def test_dedup_blocks_second_notification(self):
        """Same payload within dedup window should be skipped."""
        router = NotificationRouter(redis_pool=None)

        payload = {
            "severity": "warning",
            "anomaly_type": "HIGH_CPU",
            "service": "svc",
            "message": "test",
        }

        mock_slack = AsyncMock()
        mock_slack.send = AsyncMock(return_value=True)

        with patch.dict(
            "src.router.CHANNELS",
            {"slack": mock_slack},
        ):
            # First call should send
            sent1 = await router.route(payload)
            assert "slack" in sent1

            # Second call (within dedup window) should be deduped
            sent2 = await router.route(payload)
            assert sent2 == []
