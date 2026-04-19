"""Tests for the auto-scaling engine."""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.autoscaler import (
    AutoScalingEngine,
    ScaleDirection,
    ScalingDecision,
    ScalingPolicy,
)


@pytest.fixture
def engine():
    policies = [
        ScalingPolicy(
            service_name="test-svc",
            min_replicas=1,
            max_replicas=10,
            target_cpu_percent=70.0,
            target_rps_per_replica=100.0,
            target_p99_latency_ms=200.0,
        ),
    ]
    return AutoScalingEngine(policies=policies)


class TestScalingPolicy:
    def test_default_deployment_name(self):
        p = ScalingPolicy(service_name="my-svc")
        assert p.deployment_name == "my-svc"

    def test_custom_deployment_name(self):
        p = ScalingPolicy(service_name="my-svc", deployment_name="custom")
        assert p.deployment_name == "custom"

    def test_default_values(self):
        p = ScalingPolicy(service_name="svc")
        assert p.min_replicas == 1
        assert p.max_replicas == 20
        assert p.cooldown_up_seconds == 60
        assert p.cooldown_down_seconds == 300


class TestScalingDecision:
    def test_decision_fields(self):
        d = ScalingDecision(
            service_name="svc",
            direction=ScaleDirection.UP,
            current_replicas=2,
            desired_replicas=4,
            reason="high CPU",
        )
        assert d.applied is False
        assert d.direction == ScaleDirection.UP


class TestAutoScalingEngine:
    def test_get_policy(self, engine):
        p = engine.get_policy("test-svc")
        assert p is not None
        assert p.service_name == "test-svc"

    def test_get_policy_missing(self, engine):
        assert engine.get_policy("nonexistent") is None

    def test_update_policy(self, engine):
        new_policy = ScalingPolicy(service_name="test-svc", max_replicas=5)
        engine.update_policy(new_policy)
        assert engine.get_policy("test-svc").max_replicas == 5

    def test_desired_from_cpu(self, engine):
        policy = engine.get_policy("test-svc")
        # CPU at 140% of target → should need ~2x replicas
        result = engine._desired_from_cpu(policy, 2, 140.0)
        assert result == 4  # ceil(2 * 140/70)

    def test_desired_from_cpu_zero(self, engine):
        policy = engine.get_policy("test-svc")
        result = engine._desired_from_cpu(policy, 2, 0.0)
        assert result == 2  # No change when CPU is 0

    def test_desired_from_rps(self, engine):
        policy = engine.get_policy("test-svc")
        result = engine._desired_from_rps(policy, 350.0)
        assert result == 4  # ceil(350/100)

    def test_desired_from_rps_zero(self, engine):
        policy = engine.get_policy("test-svc")
        result = engine._desired_from_rps(policy, 0.0)
        assert result == 1

    def test_desired_from_latency_ok(self, engine):
        policy = engine.get_policy("test-svc")
        result = engine._desired_from_latency(policy, 3, 150.0)
        assert result == 3  # Under target, no change

    def test_desired_from_latency_high(self, engine):
        policy = engine.get_policy("test-svc")
        result = engine._desired_from_latency(policy, 3, 600.0)
        assert result == 9  # ceil(3 * 600/200)

    @pytest.mark.asyncio
    async def test_can_scale_no_cooldown(self, engine):
        d = ScalingDecision(
            service_name="test-svc",
            direction=ScaleDirection.UP,
            current_replicas=2,
            desired_replicas=4,
            reason="test",
        )
        assert await engine.can_scale(d) is True

    @pytest.mark.asyncio
    async def test_can_scale_within_cooldown(self, engine):
        d = ScalingDecision(
            service_name="test-svc",
            direction=ScaleDirection.UP,
            current_replicas=2,
            desired_replicas=4,
            reason="test",
        )
        engine.record_applied(d)
        # Immediately after → should be in cooldown
        assert await engine.can_scale(d) is False

    def test_record_applied(self, engine):
        d = ScalingDecision(
            service_name="test-svc",
            direction=ScaleDirection.UP,
            current_replicas=2,
            desired_replicas=4,
            reason="test",
        )
        engine.record_applied(d)
        assert d.applied is True
        assert "test-svc" in engine._last_scale_up

    def test_history(self, engine):
        assert engine.get_history() == []
