"""Shared Pydantic schemas used across multiple services."""

from __future__ import annotations

from datetime import datetime, timezone
from enum import Enum
from typing import Any
from uuid import UUID, uuid4

from pydantic import BaseModel, Field


# --- Enums ---

class Severity(str, Enum):
    CRITICAL = "critical"
    WARNING = "warning"
    INFO = "info"


class AnomalyType(str, Enum):
    HIGH_ERROR_RATE = "HIGH_ERROR_RATE"
    HIGH_LATENCY = "HIGH_LATENCY"
    HIGH_CPU = "HIGH_CPU"
    HIGH_MEMORY = "HIGH_MEMORY"
    DISK_PRESSURE = "DISK_PRESSURE"
    CONNECTION_SPIKE = "CONNECTION_SPIKE"
    TRAFFIC_ANOMALY = "TRAFFIC_ANOMALY"
    OOM_PREDICTED = "OOM_PREDICTED"
    CUSTOM = "CUSTOM"


class ActionType(str, Enum):
    RESTART_POD = "restart_pod"
    ROLLBACK = "rollback"
    SCALE_UP = "scale_up"
    SCALE_DOWN = "scale_down"
    DRAIN_NODE = "drain_node"
    TOGGLE_FEATURE = "toggle_feature"
    NOTIFY = "notify"


class ActionStatus(str, Enum):
    QUEUED = "queued"
    EXECUTING = "executing"
    SUCCESS = "success"
    FAILED = "failed"
    ROLLED_BACK = "rolled_back"


# --- Metrics ---

class MetricEvent(BaseModel):
    """Normalized metric published to Kafka metrics.raw topic."""
    timestamp: datetime
    source: str
    metric_name: str
    labels: dict[str, str] = {}
    value: float
    metric_type: str = "gauge"
    unit: str = ""


# --- Anomalies ---

class PredictionInfo(BaseModel):
    will_breach_slo: bool = False
    estimated_time_to_breach: str | None = None


class AnomalyEvent(BaseModel):
    """Anomaly event published to Kafka anomalies.detected topic."""
    event_id: UUID = Field(default_factory=uuid4)
    timestamp: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    anomaly_type: AnomalyType
    severity: Severity
    source_metric: str
    target_service: str
    target_namespace: str = "default"
    detection_model: str
    confidence: float = Field(ge=0.0, le=1.0)
    current_value: float
    expected_range: dict[str, float] = {}
    context: dict[str, Any] = {}
    prediction: PredictionInfo = PredictionInfo()


# --- Healing Actions ---

class HealingActionRequest(BaseModel):
    """Request to execute a healing action."""
    action_type: ActionType
    target: str
    params: dict[str, Any] = {}


class HealingActionRecord(BaseModel):
    """Audit log of an executed healing action."""
    action_id: UUID = Field(default_factory=uuid4)
    timestamp: datetime
    anomaly_event_id: UUID | None = None
    policy_name: str | None = None
    action_type: ActionType
    target: str
    params: dict[str, Any] = {}
    status: ActionStatus = ActionStatus.QUEUED
    result_message: str | None = None
    duration_ms: float | None = None
    executed_by: str = "system"


# --- Pagination ---

class PaginatedResponse(BaseModel):
    items: list[Any]
    total: int
    page: int
    page_size: int
