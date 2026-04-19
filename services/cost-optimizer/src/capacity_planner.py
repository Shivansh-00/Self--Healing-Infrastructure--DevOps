"""Capacity Planner — Forecasting and runway estimation for infrastructure capacity."""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any

import httpx
from prometheus_client import Gauge

from shared.logging import get_logger

from .config import settings

logger = get_logger(__name__)

CAPACITY_RUNWAY_DAYS = Gauge(
    "capacity_runway_days", "Estimated days until capacity exhaustion", ["resource", "scope"],
)
UTILIZATION_TREND = Gauge(
    "capacity_utilization_trend", "Current utilization trend (% per day)", ["resource", "scope"],
)


@dataclass
class DataPoint:
    timestamp: float  # epoch seconds
    value: float


@dataclass
class CapacityForecast:
    resource: str
    scope: str  # e.g. "cluster", "namespace/self-healing", service name
    current_utilization_pct: float
    capacity_limit: float
    growth_rate_per_day: float  # absolute units/day
    runway_days: float  # days until limit
    confidence: float
    forecast_points: list[tuple[str, float]] = field(default_factory=list)
    recommendation: str = ""
    timestamp: datetime = field(default_factory=lambda: datetime.now(timezone.utc))


@dataclass
class CapacityReport:
    generated_at: datetime
    forecasts: list[CapacityForecast]
    summary: str


class CapacityPlanner:
    """Forecasts resource exhaustion using linear regression on Prometheus time-series."""

    LOOKBACK_HOURS = 168  # 7 days of history
    FORECAST_DAYS = 90
    STEP_INTERVAL = "1h"

    RESOURCE_QUERIES: dict[str, dict[str, str]] = {
        "cluster_cpu": {
            "used": 'sum(rate(container_cpu_usage_seconds_total{namespace="self-healing"}[5m]))',
            "total": 'sum(kube_node_status_allocatable{resource="cpu"})',
        },
        "cluster_memory": {
            "used": (
                'sum(container_memory_working_set_bytes{namespace="self-healing"}) / 1073741824'
            ),
            "total": (
                'sum(kube_node_status_allocatable{resource="memory"}) / 1073741824'
            ),
        },
        "cluster_storage": {
            "used": 'sum(kubelet_volume_stats_used_bytes{namespace="self-healing"}) / 1073741824',
            "total": (
                'sum(kubelet_volume_stats_capacity_bytes{namespace="self-healing"}) / 1073741824'
            ),
        },
        "kafka_disk": {
            "used": 'sum(kafka_log_size_bytes) / 1073741824',
            "total": 'sum(kubelet_volume_stats_capacity_bytes{persistentvolumeclaim=~"data-kafka.*"}) / 1073741824',
        },
    }

    def __init__(self):
        self._client: httpx.AsyncClient | None = None

    async def start(self) -> None:
        self._client = httpx.AsyncClient(
            base_url=settings.prometheus_url,
            timeout=20.0,
        )
        logger.info("capacity_planner_started")

    async def stop(self) -> None:
        if self._client:
            await self._client.aclose()

    async def generate_report(self) -> CapacityReport:
        """Generate a full capacity forecast report."""
        forecasts: list[CapacityForecast] = []

        for resource_name, queries in self.RESOURCE_QUERIES.items():
            try:
                forecast = await self._forecast_resource(resource_name, queries)
                if forecast:
                    forecasts.append(forecast)
                    CAPACITY_RUNWAY_DAYS.labels(
                        resource=forecast.resource, scope=forecast.scope,
                    ).set(forecast.runway_days if forecast.runway_days < 9999 else 9999)
                    UTILIZATION_TREND.labels(
                        resource=forecast.resource, scope=forecast.scope,
                    ).set(forecast.growth_rate_per_day)
            except Exception as e:
                logger.error("capacity_forecast_error", resource=resource_name, error=str(e))

        # Per-service PVC forecasts
        svc_forecasts = await self._per_service_storage()
        forecasts.extend(svc_forecasts)

        summary = self._build_summary(forecasts)

        report = CapacityReport(
            generated_at=datetime.now(timezone.utc),
            forecasts=forecasts,
            summary=summary,
        )

        logger.info(
            "capacity_report_generated",
            forecasts=len(forecasts),
            critical=[f.resource for f in forecasts if f.runway_days < 14],
        )
        return report

    async def _forecast_resource(
        self, name: str, queries: dict[str, str],
    ) -> CapacityForecast | None:
        used_series = await self._query_range(queries["used"])
        total_result = await self._query_instant(queries["total"])

        if not used_series or total_result is None:
            return None

        total_capacity = total_result

        # Linear regression on used_series
        slope, intercept, r_squared = self._linear_regression(used_series)

        current_used = used_series[-1].value if used_series else intercept
        utilization_pct = (current_used / total_capacity * 100) if total_capacity > 0 else 0

        growth_per_day = slope * 86400  # slope is per-second → per-day

        # Runway: when will usage hit total_capacity?
        if growth_per_day > 0:
            remaining = total_capacity - current_used
            runway = remaining / growth_per_day
        else:
            runway = float("inf")

        runway_capped = min(runway, 9999)

        # Forecast points for charting
        forecast_points = []
        for day in range(0, self.FORECAST_DAYS + 1, 7):
            projected = current_used + growth_per_day * day
            date_str = (datetime.now(timezone.utc) + timedelta(days=day)).strftime("%Y-%m-%d")
            forecast_points.append((date_str, min(projected, total_capacity * 1.2)))

        resource_type, scope = name.rsplit("_", 1) if "_" in name else (name, "cluster")

        recommendation = self._make_recommendation(
            utilization_pct, runway_capped, growth_per_day, scope,
        )

        return CapacityForecast(
            resource=scope,
            scope=resource_type,
            current_utilization_pct=round(utilization_pct, 1),
            capacity_limit=round(total_capacity, 2),
            growth_rate_per_day=round(growth_per_day, 4),
            runway_days=round(runway_capped, 1),
            confidence=round(r_squared, 2),
            forecast_points=forecast_points,
            recommendation=recommendation,
        )

    async def _per_service_storage(self) -> list[CapacityForecast]:
        """Forecast PVC usage per service."""
        forecasts = []
        pvcs_q = (
            'kubelet_volume_stats_used_bytes{namespace="self-healing"} '
            '/ kubelet_volume_stats_capacity_bytes{namespace="self-healing"}'
        )
        try:
            result = await self._prometheus_query_instant(pvcs_q)
            for r in result:
                pvc = r["metric"].get("persistentvolumeclaim", "unknown")
                util = float(r["value"][1]) * 100
                if util > 70:
                    forecasts.append(
                        CapacityForecast(
                            resource=pvc,
                            scope="pvc",
                            current_utilization_pct=round(util, 1),
                            capacity_limit=100.0,
                            growth_rate_per_day=0,
                            runway_days=(100 - util) / max(0.1, (util - 70) / 7),
                            confidence=0.5,
                            recommendation=f"PVC {pvc} at {util:.0f}% — consider expanding volume",
                        )
                    )
        except Exception:
            pass
        return forecasts

    # ── Math helpers ─────────────────────────────────

    @staticmethod
    def _linear_regression(series: list[DataPoint]) -> tuple[float, float, float]:
        """Simple least-squares linear regression. Returns (slope, intercept, r²)."""
        n = len(series)
        if n < 2:
            return 0.0, series[0].value if series else 0.0, 0.0

        # Normalize timestamps to avoid floating point issues
        t0 = series[0].timestamp
        xs = [dp.timestamp - t0 for dp in series]
        ys = [dp.value for dp in series]

        sum_x = sum(xs)
        sum_y = sum(ys)
        sum_xy = sum(x * y for x, y in zip(xs, ys))
        sum_x2 = sum(x * x for x in xs)
        sum_y2 = sum(y * y for y in ys)

        denom = n * sum_x2 - sum_x * sum_x
        if denom == 0:
            return 0.0, sum_y / n, 0.0

        slope = (n * sum_xy - sum_x * sum_y) / denom
        intercept = (sum_y - slope * sum_x) / n

        # R-squared
        ss_res = sum((y - (slope * x + intercept)) ** 2 for x, y in zip(xs, ys))
        mean_y = sum_y / n
        ss_tot = sum((y - mean_y) ** 2 for y in ys)

        r_squared = 1 - (ss_res / ss_tot) if ss_tot > 0 else 0.0

        return slope, intercept, max(0.0, r_squared)

    def _make_recommendation(
        self, util_pct: float, runway_days: float, growth_per_day: float, scope: str,
    ) -> str:
        if runway_days < 7:
            return f"CRITICAL: {scope} capacity exhaustion in <7 days. Immediate expansion required."
        if runway_days < 30:
            return f"WARNING: {scope} capacity exhaustion in ~{runway_days:.0f} days. Plan expansion."
        if util_pct > 75:
            return f"WATCH: {scope} utilization at {util_pct:.0f}%. Monitor growth trend."
        if growth_per_day <= 0:
            return f"STABLE: {scope} utilization at {util_pct:.0f}% with no growth trend."
        return f"HEALTHY: {scope} at {util_pct:.0f}% with ~{runway_days:.0f} days runway."

    def _build_summary(self, forecasts: list[CapacityForecast]) -> str:
        critical = [f for f in forecasts if f.runway_days < 14]
        warning = [f for f in forecasts if 14 <= f.runway_days < 60]
        healthy = [f for f in forecasts if f.runway_days >= 60]

        parts = [f"Capacity Report: {len(forecasts)} resources analyzed."]
        if critical:
            parts.append(
                f"🔴 CRITICAL ({len(critical)}): "
                + ", ".join(f"{f.resource} ({f.runway_days:.0f}d)" for f in critical)
            )
        if warning:
            parts.append(
                f"🟡 WARNING ({len(warning)}): "
                + ", ".join(f"{f.resource} ({f.runway_days:.0f}d)" for f in warning)
            )
        parts.append(f"🟢 HEALTHY: {len(healthy)} resources with >60 days runway.")
        return " | ".join(parts)

    # ── Prometheus helpers ───────────────────────────────

    async def _query_range(self, query: str) -> list[DataPoint]:
        if not self._client:
            return []
        end = datetime.now(timezone.utc)
        start = end - timedelta(hours=self.LOOKBACK_HOURS)
        resp = await self._client.get(
            "/api/v1/query_range",
            params={
                "query": query,
                "start": start.isoformat(),
                "end": end.isoformat(),
                "step": self.STEP_INTERVAL,
            },
        )
        resp.raise_for_status()
        data = resp.json()
        results = data.get("data", {}).get("result", [])
        if not results:
            return []
        values = results[0].get("values", [])
        return [DataPoint(timestamp=float(v[0]), value=float(v[1])) for v in values]

    async def _query_instant(self, query: str) -> float | None:
        if not self._client:
            return None
        resp = await self._client.get("/api/v1/query", params={"query": query})
        resp.raise_for_status()
        data = resp.json()
        results = data.get("data", {}).get("result", [])
        if results:
            return float(results[0]["value"][1])
        return None

    async def _prometheus_query_instant(self, query: str) -> list[dict[str, Any]]:
        if not self._client:
            return []
        resp = await self._client.get("/api/v1/query", params={"query": query})
        resp.raise_for_status()
        data = resp.json()
        return data.get("data", {}).get("result", [])
