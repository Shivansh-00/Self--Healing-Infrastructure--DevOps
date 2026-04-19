"""Policy engine — matches anomalies to healing policies."""

from __future__ import annotations

from typing import Any

from shared.logging import get_logger
from shared.schemas import AnomalyEvent, AnomalyType, Severity

logger = get_logger(__name__)


class PolicyEngine:
    """Evaluates healing policies against incoming anomaly events."""

    def __init__(self):
        self._policies: list[dict[str, Any]] = []

    def load_policies(self, policies: list[dict[str, Any]]) -> None:
        """Load and sort policies by priority (ascending = higher priority first)."""
        self._policies = sorted(policies, key=lambda p: p.get("priority", 100))
        logger.info("policies_loaded", count=len(self._policies))

    def add_policy(self, policy: dict[str, Any]) -> None:
        """Add a single policy and re-sort."""
        self._policies.append(policy)
        self._policies.sort(key=lambda p: p.get("priority", 100))

    def remove_policy(self, name: str) -> bool:
        """Remove a policy by name."""
        before = len(self._policies)
        self._policies = [p for p in self._policies if p.get("name") != name]
        return len(self._policies) < before

    def match(self, event: AnomalyEvent) -> dict[str, Any] | None:
        """
        Find the highest-priority policy matching the anomaly event.

        Returns the matched policy dict, or None if no match.
        """
        for policy in self._policies:
            if not policy.get("enabled", True):
                continue
            if self._matches(policy, event):
                logger.info(
                    "policy_matched",
                    policy=policy.get("name"),
                    anomaly_type=event.anomaly_type.value,
                    severity=event.severity.value,
                )
                return policy
        return None

    def _matches(self, policy: dict[str, Any], event: AnomalyEvent) -> bool:
        """Check all trigger conditions of a policy against the event."""
        trigger = policy.get("trigger", {})

        # Anomaly type match
        required_type = trigger.get("anomalyType")
        if required_type and required_type != event.anomaly_type.value:
            return False

        # Severity match
        severities = trigger.get("severity", [])
        if severities and event.severity.value not in severities:
            return False

        # Service match
        target_services = trigger.get("targetServices", ["*"])
        if "*" not in target_services and event.target_service not in target_services:
            return False

        # Minimum confidence threshold
        min_confidence = trigger.get("minConfidence", 0.0)
        if event.confidence < min_confidence:
            return False

        return True

    @property
    def policies(self) -> list[dict[str, Any]]:
        return list(self._policies)


# Default built-in policies
DEFAULT_POLICIES: list[dict[str, Any]] = [
    {
        "name": "high-error-rate-rollback",
        "description": "Rollback deployment on high error rate",
        "enabled": True,
        "priority": 100,
        "trigger": {
            "anomalyType": "HIGH_ERROR_RATE",
            "severity": ["critical", "warning"],
            "targetServices": ["*"],
            "minConfidence": 0.8,
        },
        "action": {
            "type": "rollback",
            "params": {"revisions": 1, "waitForReady": True, "readyTimeout": "5m"},
        },
        "safety": {
            "maxActionsPerHour": 3,
            "cooldownPeriod": "10m",
            "blastRadiusPercent": 25,
        },
    },
    {
        "name": "high-cpu-scale-up",
        "description": "Scale up when CPU is critically high",
        "enabled": True,
        "priority": 200,
        "trigger": {
            "anomalyType": "HIGH_CPU",
            "severity": ["critical"],
            "targetServices": ["*"],
            "minConfidence": 0.7,
        },
        "action": {
            "type": "scale_up",
            "params": {"delta": 2},
        },
        "safety": {
            "maxActionsPerHour": 5,
            "cooldownPeriod": "5m",
        },
    },
    {
        "name": "high-memory-restart",
        "description": "Restart pods with excessive memory usage",
        "enabled": True,
        "priority": 300,
        "trigger": {
            "anomalyType": "HIGH_MEMORY",
            "severity": ["critical"],
            "targetServices": ["*"],
            "minConfidence": 0.85,
        },
        "action": {
            "type": "restart_pod",
            "params": {},
        },
        "safety": {
            "maxActionsPerHour": 6,
            "cooldownPeriod": "5m",
        },
    },
    {
        "name": "oom-predicted-scale",
        "description": "Pre-emptive scale-up when OOM is predicted",
        "enabled": True,
        "priority": 50,
        "trigger": {
            "anomalyType": "OOM_PREDICTED",
            "severity": ["critical", "warning"],
            "targetServices": ["*"],
            "minConfidence": 0.7,
        },
        "action": {
            "type": "scale_up",
            "params": {"delta": 3},
        },
        "safety": {
            "maxActionsPerHour": 3,
            "cooldownPeriod": "15m",
        },
    },
]
