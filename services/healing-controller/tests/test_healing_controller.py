"""Tests for the Healing Controller service."""

from __future__ import annotations

import os
import sys
import time
from pathlib import Path
from unittest.mock import patch

import pytest

_service_root = str(Path(__file__).resolve().parent.parent)
_project_root = str(Path(__file__).resolve().parent.parent.parent.parent)
for p in [_service_root, _project_root]:
    if p not in sys.path:
        sys.path.insert(0, p)

os.environ.setdefault("DATABASE_URL", "postgresql+asyncpg://test:test@localhost/test")
os.environ.setdefault("REDIS_HOST", "localhost")

from src.safety import SafetyEngine
from src.policies import PolicyEngine

from shared.schemas import AnomalyEvent, AnomalyType, Severity


# ── Safety Engine Tests ──────────────────────────────────────


class TestSafetyEngine:
    def setup_method(self):
        self.engine = SafetyEngine()

    def test_allows_first_action(self):
        """First action should be allowed."""
        allowed, reason = self.engine.check("test-action")
        assert allowed is True or reason == "Dry-run mode — action would be executed"

    @patch("src.safety.settings")
    def test_allows_when_not_dry_run(self, mock_settings):
        mock_settings.circuit_breaker_threshold = 3
        mock_settings.default_cooldown_seconds = 0
        mock_settings.max_actions_per_hour = 100
        mock_settings.dry_run = False

        engine = SafetyEngine()
        allowed, reason = engine.check("test-action")
        assert allowed is True
        assert reason == "OK"

    @patch("src.safety.settings")
    def test_dry_run_blocks(self, mock_settings):
        mock_settings.circuit_breaker_threshold = 3
        mock_settings.default_cooldown_seconds = 0
        mock_settings.max_actions_per_hour = 100
        mock_settings.dry_run = True

        engine = SafetyEngine()
        allowed, reason = engine.check("test-action")
        assert allowed is False
        assert "Dry-run" in reason

    @patch("src.safety.settings")
    def test_circuit_breaker_opens_after_threshold(self, mock_settings):
        mock_settings.circuit_breaker_threshold = 2
        mock_settings.default_cooldown_seconds = 0
        mock_settings.max_actions_per_hour = 100
        mock_settings.dry_run = False

        engine = SafetyEngine()
        engine.record_failure("svc-restart")
        engine.record_failure("svc-restart")

        allowed, reason = engine.check("svc-restart")
        assert allowed is False
        assert "Circuit breaker" in reason

    @patch("src.safety.settings")
    def test_circuit_breaker_resets(self, mock_settings):
        mock_settings.circuit_breaker_threshold = 1
        mock_settings.default_cooldown_seconds = 0
        mock_settings.max_actions_per_hour = 100
        mock_settings.dry_run = False

        engine = SafetyEngine()
        engine.record_failure("key")

        allowed, _ = engine.check("key")
        assert allowed is False

        engine.reset_circuit("key")
        allowed, reason = engine.check("key")
        assert allowed is True

    @patch("src.safety.settings")
    def test_rate_limit_enforcement(self, mock_settings):
        mock_settings.circuit_breaker_threshold = 100
        mock_settings.default_cooldown_seconds = 0
        mock_settings.max_actions_per_hour = 2
        mock_settings.dry_run = False

        engine = SafetyEngine()
        engine.record_success("rate-key")
        engine.record_success("rate-key")

        allowed, reason = engine.check("rate-key")
        assert allowed is False
        assert "Rate limit" in reason

    @patch("src.safety.settings")
    def test_cooldown_enforcement(self, mock_settings):
        mock_settings.circuit_breaker_threshold = 100
        mock_settings.default_cooldown_seconds = 9999
        mock_settings.max_actions_per_hour = 100
        mock_settings.dry_run = False

        engine = SafetyEngine()
        engine.record_success("cool-key")

        allowed, reason = engine.check("cool-key")
        assert allowed is False
        assert "Cooldown" in reason


# ── Policy Engine Tests ──────────────────────────────────────


class TestPolicyEngine:
    def setup_method(self):
        self.engine = PolicyEngine()
        self.engine.load_policies([
            {
                "name": "test-policy",
                "enabled": True,
                "priority": 100,
                "trigger": {
                    "anomalyType": "HIGH_CPU",
                    "severity": ["critical", "warning"],
                    "targetServices": ["*"],
                    "minConfidence": 0.5,
                },
                "action": {"type": "restart_pod"},
                "safety": {},
            },
            {
                "name": "low-priority",
                "enabled": True,
                "priority": 200,
                "trigger": {
                    "anomalyType": "HIGH_CPU",
                    "severity": ["critical"],
                    "targetServices": ["*"],
                    "minConfidence": 0.0,
                },
                "action": {"type": "scale_up"},
                "safety": {},
            },
        ])

    def _make_event(self, **kwargs):
        defaults = {
            "anomaly_type": AnomalyType.HIGH_CPU,
            "severity": Severity.CRITICAL,
            "source_metric": "cpu",
            "target_service": "svc",
            "detection_model": "if",
            "confidence": 0.9,
            "raw_value": 95.0,
        }
        defaults.update(kwargs)
        return AnomalyEvent(**defaults)

    def test_matches_correct_policy(self):
        event = self._make_event()
        policy = self.engine.match(event)
        assert policy is not None
        assert policy["name"] == "test-policy"

    def test_priority_ordering(self):
        """Higher priority (lower number) should match first."""
        event = self._make_event(severity=Severity.CRITICAL)
        policy = self.engine.match(event)
        assert policy["name"] == "test-policy"  # priority 100 < 200

    def test_no_match_wrong_type(self):
        event = self._make_event(anomaly_type=AnomalyType.DISK_PRESSURE)
        policy = self.engine.match(event)
        assert policy is None

    def test_confidence_threshold(self):
        event = self._make_event(confidence=0.1)
        policy = self.engine.match(event)
        assert policy is None  # min confidence 0.5

    def test_disabled_policy_skipped(self):
        self.engine.load_policies([{
            "name": "disabled",
            "enabled": False,
            "priority": 1,
            "trigger": {"anomalyType": "HIGH_CPU", "severity": ["critical"]},
        }])
        event = self._make_event()
        assert self.engine.match(event) is None

    def test_add_and_remove_policy(self):
        self.engine.add_policy({
            "name": "dynamic",
            "enabled": True,
            "priority": 50,
            "trigger": {"anomalyType": "HIGH_MEMORY", "severity": ["critical"]},
        })
        assert len(self.engine.policies) == 3

        removed = self.engine.remove_policy("dynamic")
        assert removed is True
        assert len(self.engine.policies) == 2
