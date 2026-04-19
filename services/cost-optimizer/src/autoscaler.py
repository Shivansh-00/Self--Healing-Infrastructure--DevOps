"""Auto-Scaling Engine — Predictive and reactive scaling for Kubernetes workloads."""

from __future__ import annotations

import asyncio
import math
from datetime import datetime, timedelta, timezone
from enum import Enum
from typing import Any

import httpx
from prometheus_client import Counter, Gauge, Histogram
from pydantic import BaseModel, Field

from shared.logging import get_logger

from .config import settings

logger = get_logger(__name__)

# ── Prometheus Metrics ───────────────────────────────────────

SCALING_DECISIONS = Counter(
    "autoscaler_decisions_total", "Total scaling decisions", ["service", "direction"],
)
SCALING_APPLIED = Counter(
    "autoscaler_applied_total", "Scaling decisions applied", ["service", "direction"],
)
PREDICTED_LOAD = Gauge(
    "autoscaler_predicted_load", "Predicted load metric", ["service"],
)
CURRENT_REPLICAS = Gauge(
    "autoscaler_current_replicas", "Current replica count", ["service"],
)
DESIRED_REPLICAS = Gauge(
    "autoscaler_desired_replicas", "Desired replica count", ["service"],
)
SCALING_LATENCY = Histogram(
    "autoscaler_decision_latency_seconds", "Time to make scaling decision",
    buckets=[0.1, 0.5, 1, 2, 5],
)


class ScaleDirection(str, Enum):
    UP = "up"
    DOWN = "down"
    NONE = "none"


class ScalingPolicy(BaseModel):
    """Per-service scaling policy."""
    service_name: str
    namespace: str = "self-healing"
    deployment_name: str = ""
    min_replicas: int = 1
    max_replicas: int = 20
    target_cpu_percent: float = 70.0
    target_rps_per_replica: float = 100.0
    target_p99_latency_ms: float = 500.0
    scale_up_threshold: float = 0.8  # 80% of target triggers scale-up
    scale_down_threshold: float = 0.3  # 30% of target triggers scale-down
    cooldown_up_seconds: int = 60
    cooldown_down_seconds: int = 300
    scale_up_step: int = 2
    scale_down_step: int = 1
    predictive_enabled: bool = True
    prediction_window_minutes: int = 15

    def __init__(self, **data):
        super().__init__(**data)
        if not self.deployment_name:
            self.deployment_name = self.service_name


class ScalingDecision(BaseModel):
    """A scaling decision made by the engine."""
    service_name: str
    direction: ScaleDirection
    current_replicas: int
    desired_replicas: int
    reason: str
    metrics: dict[str, float] = {}
    timestamp: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    applied: bool = False


# Default policies for all platform services
DEFAULT_POLICIES: list[ScalingPolicy] = [
    ScalingPolicy(
        service_name="api-gateway",
        max_replicas=10,
        target_cpu_percent=60.0,
        target_rps_per_replica=200.0,
        target_p99_latency_ms=200.0,
    ),
    ScalingPolicy(
        service_name="metrics-collector",
        max_replicas=8,
        target_cpu_percent=70.0,
        target_rps_per_replica=500.0,
    ),
    ScalingPolicy(
        service_name="anomaly-detector",
        min_replicas=2,
        max_replicas=6,
        target_cpu_percent=75.0,
        target_rps_per_replica=50.0,
        target_p99_latency_ms=100.0,
    ),
    ScalingPolicy(
        service_name="healing-controller",
        min_replicas=2,
        max_replicas=4,
        target_cpu_percent=50.0,
        scale_down_step=1,
    ),
    ScalingPolicy(
        service_name="notification-service",
        max_replicas=4,
        target_cpu_percent=60.0,
    ),
    ScalingPolicy(
        service_name="cost-optimizer",
        min_replicas=1,
        max_replicas=2,
        predictive_enabled=False,
    ),
]


class AutoScalingEngine:
    """Predictive + reactive auto-scaling engine using Prometheus metrics."""

    def __init__(self, policies: list[ScalingPolicy] | None = None):
        self._policies: dict[str, ScalingPolicy] = {
            p.service_name: p for p in (policies or DEFAULT_POLICIES)
        }
        self._last_scale_up: dict[str, datetime] = {}
        self._last_scale_down: dict[str, datetime] = {}
        self._decision_history: list[ScalingDecision] = []
        self._client: httpx.AsyncClient | None = None

    async def start(self) -> None:
        self._client = httpx.AsyncClient(
            base_url=settings.prometheus_url,
            timeout=15.0,
        )
        logger.info("autoscaler_started", policies=len(self._policies))

    async def stop(self) -> None:
        if self._client:
            await self._client.aclose()

    async def evaluate_all(self) -> list[ScalingDecision]:
        """Evaluate scaling for all services and return decisions."""
        decisions = []
        tasks = [
            self._evaluate_service(policy)
            for policy in self._policies.values()
        ]
        results = await asyncio.gather(*tasks, return_exceptions=True)
        for result in results:
            if isinstance(result, ScalingDecision):
                decisions.append(result)
            elif isinstance(result, Exception):
                logger.error("scaling_evaluation_error", error=str(result))
        return decisions

    async def _evaluate_service(self, policy: ScalingPolicy) -> ScalingDecision:
        """Evaluate scaling for a single service."""
        with SCALING_LATENCY.time():
            current = await self._get_current_replicas(policy)
            CURRENT_REPLICAS.labels(service=policy.service_name).set(current)

            # Collect metrics
            cpu_util = await self._query_cpu(policy)
            rps = await self._query_rps(policy)
            p99 = await self._query_p99_latency(policy)

            metrics = {
                "cpu_percent": cpu_util,
                "rps": rps,
                "p99_latency_ms": p99,
                "current_replicas": current,
            }

            # Predictive component
            predicted_rps = rps
            if policy.predictive_enabled:
                predicted_rps = await self._predict_load(policy, rps)
                PREDICTED_LOAD.labels(service=policy.service_name).set(predicted_rps)
                metrics["predicted_rps"] = predicted_rps

            # Compute desired replicas from each signal
            desired_by_cpu = self._desired_from_cpu(policy, current, cpu_util)
            desired_by_rps = self._desired_from_rps(policy, predicted_rps)
            desired_by_latency = self._desired_from_latency(policy, current, p99)

            # Take the max — scale to meet the most constrained dimension
            desired = max(desired_by_cpu, desired_by_rps, desired_by_latency)
            desired = max(policy.min_replicas, min(policy.max_replicas, desired))

            direction = ScaleDirection.NONE
            reason = "within target thresholds"

            if desired > current:
                direction = ScaleDirection.UP
                reason = self._build_reason(policy, metrics, "scale-up")
                desired = min(current + policy.scale_up_step, desired)
                desired = min(desired, policy.max_replicas)
            elif desired < current:
                direction = ScaleDirection.DOWN
                reason = self._build_reason(policy, metrics, "scale-down")
                desired = max(current - policy.scale_down_step, desired)
                desired = max(desired, policy.min_replicas)
            else:
                desired = current

            DESIRED_REPLICAS.labels(service=policy.service_name).set(desired)

            decision = ScalingDecision(
                service_name=policy.service_name,
                direction=direction,
                current_replicas=current,
                desired_replicas=desired,
                reason=reason,
                metrics=metrics,
            )

            if direction != ScaleDirection.NONE:
                SCALING_DECISIONS.labels(
                    service=policy.service_name, direction=direction.value,
                ).inc()
                self._decision_history.append(decision)

            return decision

    def _desired_from_cpu(self, policy: ScalingPolicy, current: int, cpu: float) -> int:
        if cpu <= 0:
            return current
        ratio = cpu / policy.target_cpu_percent
        return max(1, math.ceil(current * ratio))

    def _desired_from_rps(self, policy: ScalingPolicy, rps: float) -> int:
        if rps <= 0:
            return 1
        return max(1, math.ceil(rps / policy.target_rps_per_replica))

    def _desired_from_latency(self, policy: ScalingPolicy, current: int, p99: float) -> int:
        if p99 <= 0 or p99 <= policy.target_p99_latency_ms:
            return current
        # Latency is high — scale up proportionally
        ratio = p99 / policy.target_p99_latency_ms
        return max(1, math.ceil(current * ratio))

    async def _predict_load(self, policy: ScalingPolicy, current_rps: float) -> float:
        """Predict future load using linear regression on recent Prometheus data."""
        window = policy.prediction_window_minutes
        query = (
            f'predict_linear('
            f'rate(http_requests_total{{service="{policy.service_name}"}}[5m])'
            f'[30m:1m], {window * 60})'
        )
        try:
            result = await self._prometheus_query(query)
            if result:
                predicted = float(result[0]["value"][1])
                return max(predicted, current_rps)
        except Exception:
            pass
        # Fallback: assume 20% growth
        return current_rps * 1.2

    async def can_scale(self, decision: ScalingDecision) -> bool:
        """Check cooldown before applying a scaling decision."""
        now = datetime.now(timezone.utc)
        svc = decision.service_name

        if decision.direction == ScaleDirection.UP:
            last = self._last_scale_up.get(svc)
            policy = self._policies[svc]
            if last and (now - last).total_seconds() < policy.cooldown_up_seconds:
                return False
        elif decision.direction == ScaleDirection.DOWN:
            last = self._last_scale_down.get(svc)
            policy = self._policies[svc]
            if last and (now - last).total_seconds() < policy.cooldown_down_seconds:
                return False
        return True

    def record_applied(self, decision: ScalingDecision) -> None:
        """Record that a scaling decision was applied (update cooldown timestamps)."""
        now = datetime.now(timezone.utc)
        decision.applied = True
        if decision.direction == ScaleDirection.UP:
            self._last_scale_up[decision.service_name] = now
        elif decision.direction == ScaleDirection.DOWN:
            self._last_scale_down[decision.service_name] = now
        SCALING_APPLIED.labels(
            service=decision.service_name, direction=decision.direction.value,
        ).inc()

    def get_history(self, limit: int = 50) -> list[ScalingDecision]:
        return list(reversed(self._decision_history[-limit:]))

    def get_policy(self, service: str) -> ScalingPolicy | None:
        return self._policies.get(service)

    def update_policy(self, policy: ScalingPolicy) -> None:
        self._policies[policy.service_name] = policy

    # ── Prometheus queries ───────────────────────────────

    async def _get_current_replicas(self, policy: ScalingPolicy) -> int:
        query = (
            f'kube_deployment_spec_replicas{{'
            f'deployment="{policy.deployment_name}",'
            f'namespace="{policy.namespace}"}}'
        )
        try:
            result = await self._prometheus_query(query)
            if result:
                return int(float(result[0]["value"][1]))
        except Exception:
            pass
        return policy.min_replicas

    async def _query_cpu(self, policy: ScalingPolicy) -> float:
        query = (
            f'avg(rate(container_cpu_usage_seconds_total{{'
            f'namespace="{policy.namespace}",'
            f'pod=~"{policy.deployment_name}-.*"}}[5m])) * 100'
        )
        try:
            result = await self._prometheus_query(query)
            if result:
                return float(result[0]["value"][1])
        except Exception:
            pass
        return 0.0

    async def _query_rps(self, policy: ScalingPolicy) -> float:
        query = (
            f'sum(rate(http_requests_total{{'
            f'service="{policy.service_name}"}}[5m]))'
        )
        try:
            result = await self._prometheus_query(query)
            if result:
                return float(result[0]["value"][1])
        except Exception:
            pass
        return 0.0

    async def _query_p99_latency(self, policy: ScalingPolicy) -> float:
        query = (
            f'histogram_quantile(0.99, rate(http_request_duration_seconds_bucket{{'
            f'service="{policy.service_name}"}}[5m])) * 1000'
        )
        try:
            result = await self._prometheus_query(query)
            if result:
                val = float(result[0]["value"][1])
                return val if not math.isnan(val) else 0.0
        except Exception:
            pass
        return 0.0

    async def _prometheus_query(self, query: str) -> list[dict[str, Any]]:
        if not self._client:
            return []
        resp = await self._client.get("/api/v1/query", params={"query": query})
        resp.raise_for_status()
        data = resp.json()
        return data.get("data", {}).get("result", [])

    def _build_reason(
        self, policy: ScalingPolicy, metrics: dict[str, float], action: str,
    ) -> str:
        parts = [action]
        cpu = metrics.get("cpu_percent", 0)
        if cpu > policy.target_cpu_percent * policy.scale_up_threshold:
            parts.append(f"CPU={cpu:.1f}%(target={policy.target_cpu_percent}%)")
        rps = metrics.get("rps", 0)
        if rps > 0:
            parts.append(f"RPS={rps:.0f}")
        p99 = metrics.get("p99_latency_ms", 0)
        if p99 > policy.target_p99_latency_ms:
            parts.append(f"p99={p99:.0f}ms(target={policy.target_p99_latency_ms}ms)")
        return "; ".join(parts)
