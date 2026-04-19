"""HealingPolicy CRD — Pydantic models matching the v1alpha1 CRD schema.

These models provide strongly-typed Python representations of the
``HealingPolicy`` custom resource, enabling safe conversion between
Kubernetes API dicts and internal policy engine format.
"""

from __future__ import annotations

from datetime import datetime, timezone
from enum import Enum
from typing import Any

from pydantic import BaseModel, Field, field_validator

from shared.schemas import ActionType, AnomalyType, Severity


# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

CRD_GROUP = "selfhealing.io"
CRD_VERSION = "v1alpha1"
CRD_PLURAL = "healingpolicies"
CRD_KIND = "HealingPolicy"
CRD_API_VERSION = f"{CRD_GROUP}/{CRD_VERSION}"


# ---------------------------------------------------------------------------
# Status phase
# ---------------------------------------------------------------------------

class PolicyPhase(str, Enum):
    PENDING = "Pending"
    DRY_RUN = "DryRun"
    ACTIVE = "Active"
    DISABLED = "Disabled"
    ERROR = "Error"


# ---------------------------------------------------------------------------
# Spec sub-models
# ---------------------------------------------------------------------------

class TriggerSpec(BaseModel):
    """Conditions under which the healing policy fires."""

    anomaly_type: str = Field(..., alias="anomalyType")
    severity: list[str] = Field(default_factory=list)
    target_services: list[str] = Field(default_factory=lambda: ["*"], alias="targetServices")
    min_confidence: float = Field(0.7, ge=0.0, le=1.0, alias="minConfidence")

    model_config = {"populate_by_name": True}

    @field_validator("anomaly_type")
    @classmethod
    def _validate_anomaly_type(cls, v: str) -> str:
        valid = {t.value for t in AnomalyType}
        if v not in valid:
            raise ValueError(f"Invalid anomalyType: {v}. Must be one of {valid}")
        return v

    @field_validator("severity")
    @classmethod
    def _validate_severity(cls, v: list[str]) -> list[str]:
        valid = {s.value for s in Severity}
        for s in v:
            if s not in valid:
                raise ValueError(f"Invalid severity: {s}. Must be one of {valid}")
        return v


class ActionSpec(BaseModel):
    """Remediation action definition."""

    type: str
    params: dict[str, Any] = Field(default_factory=dict)
    runbook: str | None = None

    @field_validator("type")
    @classmethod
    def _validate_action_type(cls, v: str) -> str:
        valid = {t.value for t in ActionType}
        if v not in valid:
            raise ValueError(f"Invalid action type: {v}. Must be one of {valid}")
        return v


class SafetySpec(BaseModel):
    """Safety constraints."""

    max_actions_per_hour: int = Field(5, ge=1, le=100, alias="maxActionsPerHour")
    cooldown_period: str = Field("5m", alias="cooldownPeriod")
    blast_radius_percent: int = Field(25, ge=1, le=100, alias="blastRadiusPercent")
    circuit_breaker_threshold: int = Field(3, ge=1, le=50, alias="circuitBreakerThreshold")
    require_approval: bool = Field(False, alias="requireApproval")

    model_config = {"populate_by_name": True}


class HealingPolicySpec(BaseModel):
    """Full spec of a HealingPolicy CRD."""

    description: str = ""
    enabled: bool = True
    priority: int = Field(500, ge=1, le=1000)
    dry_run: bool = Field(False, alias="dryRun")
    dry_run_until: datetime | None = Field(None, alias="dryRunUntil")
    trigger: TriggerSpec
    action: ActionSpec
    safety: SafetySpec = Field(default_factory=SafetySpec)

    model_config = {"populate_by_name": True}


# ---------------------------------------------------------------------------
# Status sub-model
# ---------------------------------------------------------------------------

class HealingPolicyStatus(BaseModel):
    """Operator-managed status fields."""

    phase: PolicyPhase = PolicyPhase.PENDING
    last_evaluated: datetime | None = Field(None, alias="lastEvaluated")
    last_triggered: datetime | None = Field(None, alias="lastTriggered")
    total_executions: int = Field(0, alias="totalExecutions")
    success_count: int = Field(0, alias="successCount")
    failure_count: int = Field(0, alias="failureCount")
    circuit_breaker_open: bool = Field(False, alias="circuitBreakerOpen")
    message: str = ""
    observed_generation: int = Field(0, alias="observedGeneration")

    model_config = {"populate_by_name": True}


# ---------------------------------------------------------------------------
# Full CRD model
# ---------------------------------------------------------------------------

class HealingPolicyCRD(BaseModel):
    """Python representation of a HealingPolicy Kubernetes custom resource."""

    api_version: str = Field(CRD_API_VERSION, alias="apiVersion")
    kind: str = CRD_KIND
    name: str = ""
    namespace: str = "default"
    generation: int = 1
    uid: str = ""
    labels: dict[str, str] = Field(default_factory=dict)
    annotations: dict[str, str] = Field(default_factory=dict)
    spec: HealingPolicySpec
    status: HealingPolicyStatus = Field(default_factory=HealingPolicyStatus)

    model_config = {"populate_by_name": True}

    # -- Factories --------------------------------------------------------

    @classmethod
    def from_k8s_object(cls, obj: dict[str, Any]) -> HealingPolicyCRD:
        """Parse a raw Kubernetes API response dict into a typed model."""
        meta = obj.get("metadata", {})
        return cls(
            api_version=obj.get("apiVersion", CRD_API_VERSION),
            kind=obj.get("kind", CRD_KIND),
            name=meta.get("name", ""),
            namespace=meta.get("namespace", "default"),
            generation=meta.get("generation", 1),
            uid=meta.get("uid", ""),
            labels=meta.get("labels", {}),
            annotations=meta.get("annotations", {}),
            spec=HealingPolicySpec(**obj.get("spec", {})),
            status=HealingPolicyStatus(**obj.get("status", {})),
        )

    def to_policy_engine_dict(self) -> dict[str, Any]:
        """Convert to the dict format consumed by PolicyEngine.add_policy()."""
        spec = self.spec
        trigger = spec.trigger

        # Determine effective dry-run state
        effective_dry_run = spec.dry_run
        if spec.dry_run_until and datetime.now(timezone.utc) >= spec.dry_run_until:
            effective_dry_run = False

        return {
            "name": self.name,
            "description": spec.description,
            "enabled": spec.enabled,
            "priority": spec.priority,
            "trigger": {
                "anomalyType": trigger.anomaly_type,
                "severity": trigger.severity,
                "targetServices": trigger.target_services,
                "minConfidence": trigger.min_confidence,
            },
            "action": {
                "type": spec.action.type,
                "params": spec.action.params,
                **({"runbook": spec.action.runbook} if spec.action.runbook else {}),
            },
            "safety": {
                "maxActionsPerHour": spec.safety.max_actions_per_hour,
                "cooldownPeriod": spec.safety.cooldown_period,
                "blastRadiusPercent": spec.safety.blast_radius_percent,
                "circuitBreakerThreshold": spec.safety.circuit_breaker_threshold,
                "requireApproval": spec.safety.require_approval,
                "dryRun": effective_dry_run,
            },
            # Operator-internal metadata
            "_crd_uid": self.uid,
            "_crd_generation": self.generation,
            "_crd_namespace": self.namespace,
        }

    def to_k8s_status_patch(self) -> dict[str, Any]:
        """Build a JSON patch payload for the /status sub-resource."""
        s = self.status
        return {
            "status": {
                "phase": s.phase.value,
                "lastEvaluated": s.last_evaluated.isoformat() if s.last_evaluated else None,
                "lastTriggered": s.last_triggered.isoformat() if s.last_triggered else None,
                "totalExecutions": s.total_executions,
                "successCount": s.success_count,
                "failureCount": s.failure_count,
                "circuitBreakerOpen": s.circuit_breaker_open,
                "message": s.message,
                "observedGeneration": s.observed_generation,
            }
        }
