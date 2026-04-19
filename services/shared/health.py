"""Standardized health check endpoints for all services."""

from __future__ import annotations

from enum import Enum
from typing import Any

from fastapi import APIRouter
from pydantic import BaseModel

router = APIRouter(tags=["health"])


class HealthStatus(str, Enum):
    HEALTHY = "healthy"
    DEGRADED = "degraded"
    UNHEALTHY = "unhealthy"


class ComponentHealth(BaseModel):
    name: str
    status: HealthStatus
    latency_ms: float | None = None
    message: str | None = None


class HealthResponse(BaseModel):
    status: HealthStatus
    service: str
    version: str
    components: list[ComponentHealth] = []


# Registry for health check functions
_health_checks: list[Any] = []


def register_health_check(fn):
    """Register an async function that returns ComponentHealth."""
    _health_checks.append(fn)
    return fn


@router.get("/healthz", response_model=HealthResponse)
async def liveness():
    """Kubernetes liveness probe — returns 200 if process is alive."""
    return HealthResponse(
        status=HealthStatus.HEALTHY,
        service="unknown",
        version="1.0.0",
    )


@router.get("/readyz", response_model=HealthResponse)
async def readiness():
    """Kubernetes readiness probe — checks all dependencies."""
    components: list[ComponentHealth] = []
    overall = HealthStatus.HEALTHY

    for check_fn in _health_checks:
        try:
            result = await check_fn()
            components.append(result)
            if result.status == HealthStatus.UNHEALTHY:
                overall = HealthStatus.UNHEALTHY
            elif result.status == HealthStatus.DEGRADED and overall != HealthStatus.UNHEALTHY:
                overall = HealthStatus.DEGRADED
        except Exception as exc:
            components.append(
                ComponentHealth(
                    name=check_fn.__name__,
                    status=HealthStatus.UNHEALTHY,
                    message=str(exc),
                )
            )
            overall = HealthStatus.UNHEALTHY

    return HealthResponse(
        status=overall,
        service="unknown",
        version="1.0.0",
        components=components,
    )
