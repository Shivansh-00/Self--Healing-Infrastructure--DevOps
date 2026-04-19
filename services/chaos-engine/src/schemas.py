"""Chaos Engine — Pydantic schemas for experiments, results, and GameDays."""

from __future__ import annotations

from datetime import datetime, timezone
from enum import Enum
from typing import Any
from uuid import UUID, uuid4

from pydantic import BaseModel, Field


# ── Enums ────────────────────────────────────────────────────

class ChaosExperimentType(str, Enum):
    POD_KILL = "pod_kill"
    POD_FAILURE = "pod_failure"
    NETWORK_DELAY = "network_delay"
    NETWORK_PARTITION = "network_partition"
    NETWORK_LOSS = "network_loss"
    CPU_STRESS = "cpu_stress"
    MEMORY_STRESS = "memory_stress"
    DNS_CHAOS = "dns_chaos"
    HTTP_FAULT = "http_fault"
    CASCADE_FAILURE = "cascade_failure"


class ExperimentStatus(str, Enum):
    PENDING = "pending"
    RUNNING = "running"
    PAUSED = "paused"
    COMPLETED = "completed"
    FAILED = "failed"
    ABORTED = "aborted"


class SteadyStateResult(str, Enum):
    PASSED = "passed"
    FAILED = "failed"
    SKIPPED = "skipped"
    ERROR = "error"


class GameDayStatus(str, Enum):
    PLANNED = "planned"
    RUNNING = "running"
    COMPLETED = "completed"
    ABORTED = "aborted"
    FAILED = "failed"


class ResilienceGrade(str, Enum):
    A = "A"   # >= 90
    B = "B"   # >= 75
    C = "C"   # >= 60
    D = "D"   # >= 40
    F = "F"   # < 40


# ── Steady-State Probes ─────────────────────────────────────

class ProbeType(str, Enum):
    HTTP = "http"
    PROMETHEUS = "prometheus"
    KUBERNETES = "kubernetes"
    CUSTOM = "custom"


class SteadyStateProbe(BaseModel):
    """Defines a single health/steady-state check."""
    name: str
    probe_type: ProbeType
    target: str  # URL, PromQL query, or resource spec
    expected: Any  # Expected condition
    tolerance: float = 0.1  # Acceptable deviation
    timeout_seconds: int = 10


class SteadyStateHypothesis(BaseModel):
    """Collection of probes that define 'normal' system state."""
    description: str
    probes: list[SteadyStateProbe]


class ProbeResult(BaseModel):
    """Result of executing a single steady-state probe."""
    probe_name: str
    result: SteadyStateResult
    actual_value: Any = None
    expected_value: Any = None
    message: str = ""
    duration_ms: float = 0


class SteadyStateCheckResult(BaseModel):
    """Aggregate result of all probes in a hypothesis."""
    hypothesis: str
    overall: SteadyStateResult
    probe_results: list[ProbeResult]
    checked_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))


# ── Experiment Definitions ───────────────────────────────────

class ExperimentDefinition(BaseModel):
    """Full definition of a chaos experiment."""
    name: str
    experiment_type: ChaosExperimentType
    description: str = ""
    target_services: list[str] = []
    target_namespace: str = "self-healing"
    duration: str = "60s"
    chaos_manifest: str = ""  # YAML manifest name or inline
    steady_state: SteadyStateHypothesis | None = None
    rollback_on_failure: bool = True
    tags: dict[str, str] = {}


class ExperimentRun(BaseModel):
    """Runtime state of an experiment execution."""
    run_id: UUID = Field(default_factory=uuid4)
    experiment_name: str
    experiment_type: ChaosExperimentType
    status: ExperimentStatus = ExperimentStatus.PENDING
    started_at: datetime | None = None
    completed_at: datetime | None = None
    pre_check: SteadyStateCheckResult | None = None
    post_check: SteadyStateCheckResult | None = None
    mid_checks: list[SteadyStateCheckResult] = []
    chaos_resource_name: str | None = None
    chaos_resource_namespace: str | None = None
    error: str | None = None
    metrics: dict[str, Any] = {}


# ── Resilience Scoring ───────────────────────────────────────

class DetectionMetrics(BaseModel):
    anomaly_detected: bool = False
    detection_time_seconds: float | None = None
    anomaly_type_correct: bool = False
    false_positives: int = 0


class RecoveryMetrics(BaseModel):
    healing_triggered: bool = False
    recovery_time_seconds: float | None = None
    healing_action_correct: bool = False
    manual_intervention_required: bool = False


class AvailabilityMetrics(BaseModel):
    uptime_during_chaos: float = 0.0  # 0.0 - 1.0
    error_rate_during_chaos: float = 0.0
    latency_p99_during_chaos_ms: float = 0.0
    requests_dropped: int = 0


class DataIntegrityMetrics(BaseModel):
    data_loss_detected: bool = False
    message_ordering_preserved: bool = True
    duplicate_messages: int = 0


class ResilienceScore(BaseModel):
    """Computed resilience score for an experiment run."""
    overall_score: float = 0.0  # 0–100
    grade: ResilienceGrade = ResilienceGrade.F
    detection: DetectionMetrics = DetectionMetrics()
    recovery: RecoveryMetrics = RecoveryMetrics()
    availability: AvailabilityMetrics = AvailabilityMetrics()
    data_integrity: DataIntegrityMetrics = DataIntegrityMetrics()
    component_scores: dict[str, float] = {}
    recommendations: list[str] = []


# ── Experiment Result ────────────────────────────────────────

class ExperimentResult(BaseModel):
    """Full result of a chaos experiment run."""
    run: ExperimentRun
    score: ResilienceScore
    timeline: list[dict[str, Any]] = []
    created_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))


# ── GameDay ──────────────────────────────────────────────────

class GameDayExperiment(BaseModel):
    """Single experiment within a GameDay plan."""
    experiment_name: str
    delay_before_seconds: int = 0
    abort_gameday_on_failure: bool = False


class GameDayPlan(BaseModel):
    """Orchestrated sequence of chaos experiments."""
    name: str
    description: str = ""
    experiments: list[GameDayExperiment]
    parallel: bool = False
    abort_on_steady_state_failure: bool = True
    tags: dict[str, str] = {}


class GameDayRun(BaseModel):
    """Runtime state of a GameDay execution."""
    gameday_id: UUID = Field(default_factory=uuid4)
    plan_name: str
    status: GameDayStatus = GameDayStatus.PLANNED
    started_at: datetime | None = None
    completed_at: datetime | None = None
    experiment_results: list[ExperimentResult] = []
    aggregate_score: ResilienceScore | None = None
    error: str | None = None


# ── API Request/Response ─────────────────────────────────────

class StartExperimentRequest(BaseModel):
    experiment_name: str
    overrides: dict[str, Any] = {}


class StartGameDayRequest(BaseModel):
    plan_name: str
    overrides: dict[str, Any] = {}


class ExperimentListResponse(BaseModel):
    experiments: list[ExperimentDefinition]
    total: int


class GameDayListResponse(BaseModel):
    plans: list[GameDayPlan]
    total: int
