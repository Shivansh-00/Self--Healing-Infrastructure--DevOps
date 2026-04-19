"""Resource Optimizer — Right-sizing and efficiency recommendations."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Any

import httpx
from prometheus_client import Counter, Gauge

from shared.logging import get_logger

from .config import settings

logger = get_logger(__name__)

RECOMMENDATIONS_GENERATED = Counter(
    "resource_optimizer_recommendations_total",
    "Recommendations generated",
    ["resource_type", "action"],
)
POTENTIAL_SAVINGS = Gauge(
    "resource_optimizer_savings_estimate",
    "Estimated monthly savings from recommendations ($)",
)


class ResourceType(str, Enum):
    CPU = "cpu"
    MEMORY = "memory"
    STORAGE = "storage"
    NETWORK = "network"


class ActionType(str, Enum):
    DOWNSIZE = "downsize"
    UPSIZE = "upsize"
    TERMINATE = "terminate"
    RIGHT_SIZE = "right-size"
    SPOT_CONVERT = "spot-convert"
    CONSOLIDATE = "consolidate"


@dataclass
class ResourceUsage:
    service: str
    resource_type: ResourceType
    requested: float
    actual_avg: float
    actual_p95: float
    unit: str = ""
    utilization_pct: float = 0.0

    def __post_init__(self):
        if self.requested > 0:
            self.utilization_pct = (self.actual_avg / self.requested) * 100


@dataclass
class Recommendation:
    service: str
    resource_type: ResourceType
    action: ActionType
    current_value: str
    recommended_value: str
    reason: str
    estimated_monthly_savings: float = 0.0
    confidence: float = 0.0
    timestamp: datetime = field(default_factory=lambda: datetime.now(timezone.utc))


class ResourceOptimizer:
    """Analyzes resource usage from Prometheus and generates right-sizing recommendations."""

    # Thresholds
    OVER_PROVISIONED_PCT = 30.0  # utilization < 30% → recommend downsize
    UNDER_PROVISIONED_PCT = 85.0  # utilization > 85% → recommend upsize
    SPOT_ELIGIBLE_CPU_PCT = 60.0  # low-criticality with CPU < 60% → suggest spot

    # Kubernetes resource brackets for right-sizing
    CPU_BRACKETS = [50, 100, 250, 500, 1000, 2000, 4000]  # millicores
    MEMORY_BRACKETS = [64, 128, 256, 512, 1024, 2048, 4096]  # MiB

    SPOT_ELIGIBLE_SERVICES = {"metrics-collector", "notification-service", "cost-optimizer"}

    def __init__(self):
        self._client: httpx.AsyncClient | None = None

    async def start(self) -> None:
        self._client = httpx.AsyncClient(
            base_url=settings.prometheus_url,
            timeout=15.0,
        )
        logger.info("resource_optimizer_started")

    async def stop(self) -> None:
        if self._client:
            await self._client.aclose()

    async def analyze(self) -> list[Recommendation]:
        """Run full resource analysis and return recommendations."""
        recommendations: list[Recommendation] = []

        cpu_usage = await self._get_cpu_usage()
        mem_usage = await self._get_memory_usage()

        for usage in cpu_usage:
            rec = self._evaluate_usage(usage)
            if rec:
                recommendations.append(rec)

        for usage in mem_usage:
            rec = self._evaluate_usage(usage)
            if rec:
                recommendations.append(rec)

        # Spot instance suggestions
        recommendations.extend(self._spot_recommendations(cpu_usage))

        # Consolidation suggestions
        recommendations.extend(await self._consolidation_check())

        total_savings = sum(r.estimated_monthly_savings for r in recommendations)
        POTENTIAL_SAVINGS.set(total_savings)

        for rec in recommendations:
            RECOMMENDATIONS_GENERATED.labels(
                resource_type=rec.resource_type.value, action=rec.action.value,
            ).inc()

        logger.info(
            "resource_analysis_complete",
            recommendations=len(recommendations),
            estimated_savings=total_savings,
        )
        return recommendations

    def _evaluate_usage(self, usage: ResourceUsage) -> Recommendation | None:
        if usage.requested <= 0:
            return None

        if usage.utilization_pct < self.OVER_PROVISIONED_PCT:
            # Over-provisioned → downsize
            new_val = self._next_bracket_down(usage)
            savings = self._estimate_savings(usage, new_val)
            return Recommendation(
                service=usage.service,
                resource_type=usage.resource_type,
                action=ActionType.DOWNSIZE,
                current_value=f"{usage.requested:.0f}{usage.unit}",
                recommended_value=f"{new_val:.0f}{usage.unit}",
                reason=(
                    f"Avg utilization {usage.utilization_pct:.1f}% "
                    f"(p95={usage.actual_p95:.0f}{usage.unit}); "
                    f"request can be reduced"
                ),
                estimated_monthly_savings=savings,
                confidence=min(0.95, 1 - (usage.utilization_pct / 100)),
            )

        if usage.utilization_pct > self.UNDER_PROVISIONED_PCT:
            new_val = self._next_bracket_up(usage)
            return Recommendation(
                service=usage.service,
                resource_type=usage.resource_type,
                action=ActionType.UPSIZE,
                current_value=f"{usage.requested:.0f}{usage.unit}",
                recommended_value=f"{new_val:.0f}{usage.unit}",
                reason=(
                    f"Avg utilization {usage.utilization_pct:.1f}% "
                    f"(p95={usage.actual_p95:.0f}{usage.unit}); "
                    f"risk of OOM/throttling"
                ),
                confidence=min(0.95, usage.utilization_pct / 100),
            )

        return None

    def _next_bracket_down(self, usage: ResourceUsage) -> float:
        brackets = (
            self.CPU_BRACKETS
            if usage.resource_type == ResourceType.CPU
            else self.MEMORY_BRACKETS
        )
        # Find the smallest bracket that fits p95
        target = usage.actual_p95 * 1.25  # 25% headroom over p95
        for b in brackets:
            if b >= target:
                return float(b)
        return usage.requested

    def _next_bracket_up(self, usage: ResourceUsage) -> float:
        brackets = (
            self.CPU_BRACKETS
            if usage.resource_type == ResourceType.CPU
            else self.MEMORY_BRACKETS
        )
        for b in brackets:
            if b > usage.requested:
                return float(b)
        return usage.requested * 1.5

    def _estimate_savings(self, usage: ResourceUsage, new_val: float) -> float:
        """Rough cost estimate: $0.03/vCPU-hr, $0.004/GiB-hr."""
        diff = usage.requested - new_val
        if diff <= 0:
            return 0.0
        hours_per_month = 730
        if usage.resource_type == ResourceType.CPU:
            return (diff / 1000) * 0.03 * hours_per_month
        elif usage.resource_type == ResourceType.MEMORY:
            return (diff / 1024) * 0.004 * hours_per_month
        return 0.0

    def _spot_recommendations(self, cpu_usage: list[ResourceUsage]) -> list[Recommendation]:
        recs = []
        for usage in cpu_usage:
            if (
                usage.service in self.SPOT_ELIGIBLE_SERVICES
                and usage.utilization_pct < self.SPOT_ELIGIBLE_CPU_PCT
            ):
                recs.append(
                    Recommendation(
                        service=usage.service,
                        resource_type=ResourceType.CPU,
                        action=ActionType.SPOT_CONVERT,
                        current_value="on-demand",
                        recommended_value="spot/preemptible",
                        reason=(
                            f"Low-criticality service with {usage.utilization_pct:.0f}% "
                            f"CPU utilization — eligible for ~70% spot savings"
                        ),
                        estimated_monthly_savings=usage.requested / 1000 * 0.03 * 730 * 0.6,
                        confidence=0.75,
                    )
                )
        return recs

    async def _consolidation_check(self) -> list[Recommendation]:
        """Suggest consolidating under-utilized pods on fewer nodes."""
        query = (
            'sum by (node) (kube_pod_container_resource_requests{resource="cpu",'
            'namespace="self-healing"}) '
            '/ on(node) kube_node_status_allocatable{resource="cpu"}'
        )
        recs = []
        try:
            result = await self._prometheus_query(query)
            low_nodes = [
                r for r in result
                if float(r["value"][1]) < 0.25  # <25% allocated
            ]
            if len(low_nodes) >= 2:
                recs.append(
                    Recommendation(
                        service="cluster",
                        resource_type=ResourceType.CPU,
                        action=ActionType.CONSOLIDATE,
                        current_value=f"{len(low_nodes)} under-utilized nodes",
                        recommended_value="consolidate to fewer nodes",
                        reason=(
                            f"{len(low_nodes)} nodes at <25% allocation; "
                            f"consider node pool downscale"
                        ),
                        estimated_monthly_savings=len(low_nodes) * 50.0,
                        confidence=0.7,
                    )
                )
        except Exception:
            pass
        return recs

    # ── Prometheus helpers ───────────────────────────────

    async def _get_cpu_usage(self) -> list[ResourceUsage]:
        requested_q = (
            'sum by (container) (kube_pod_container_resource_requests{'
            'resource="cpu", namespace="self-healing"}) * 1000'
        )
        actual_avg_q = (
            'sum by (container) (rate(container_cpu_usage_seconds_total{'
            'namespace="self-healing"}[1h])) * 1000'
        )
        actual_p95_q = (
            'quantile by (container) (0.95, rate(container_cpu_usage_seconds_total{'
            'namespace="self-healing"}[1h])) * 1000'
        )
        return await self._build_usage(
            ResourceType.CPU, "m", requested_q, actual_avg_q, actual_p95_q,
        )

    async def _get_memory_usage(self) -> list[ResourceUsage]:
        requested_q = (
            'sum by (container) (kube_pod_container_resource_requests{'
            'resource="memory", namespace="self-healing"}) / 1048576'
        )
        actual_avg_q = (
            'sum by (container) (avg_over_time(container_memory_working_set_bytes{'
            'namespace="self-healing"}[1h])) / 1048576'
        )
        actual_p95_q = (
            'sum by (container) (quantile_over_time(0.95, '
            'container_memory_working_set_bytes{namespace="self-healing"}[1h])) / 1048576'
        )
        return await self._build_usage(
            ResourceType.MEMORY, "Mi", requested_q, actual_avg_q, actual_p95_q,
        )

    async def _build_usage(
        self,
        resource_type: ResourceType,
        unit: str,
        requested_q: str,
        avg_q: str,
        p95_q: str,
    ) -> list[ResourceUsage]:
        requested_r, avg_r, p95_r = await asyncio.gather(
            self._prometheus_query(requested_q),
            self._prometheus_query(avg_q),
            self._prometheus_query(p95_q),
        )

        req_map = {r["metric"].get("container", ""): float(r["value"][1]) for r in requested_r}
        avg_map = {r["metric"].get("container", ""): float(r["value"][1]) for r in avg_r}
        p95_map = {r["metric"].get("container", ""): float(r["value"][1]) for r in p95_r}

        usages = []
        for svc, req in req_map.items():
            if not svc or svc.startswith("POD"):
                continue
            usages.append(
                ResourceUsage(
                    service=svc,
                    resource_type=resource_type,
                    requested=req,
                    actual_avg=avg_map.get(svc, 0),
                    actual_p95=p95_map.get(svc, 0),
                    unit=unit,
                )
            )
        return usages

    async def _prometheus_query(self, query: str) -> list[dict[str, Any]]:
        if not self._client:
            return []
        resp = await self._client.get("/api/v1/query", params={"query": query})
        resp.raise_for_status()
        data = resp.json()
        return data.get("data", {}).get("result", [])
