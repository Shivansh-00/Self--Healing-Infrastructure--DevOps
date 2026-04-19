"""Health and system status endpoints."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Annotated, Any

from fastapi import APIRouter, Depends
from pydantic import BaseModel

from ..auth import UserContext, get_current_user

router = APIRouter(prefix="/api/v1", tags=["health"])


class ComponentStatus(BaseModel):
    name: str
    status: str
    latency_ms: float | None = None


class SystemHealthResponse(BaseModel):
    status: str
    timestamp: datetime
    components: list[ComponentStatus]


@router.get("/health", response_model=SystemHealthResponse)
async def system_health(
    user: Annotated[UserContext, Depends(get_current_user)],
):
    """Aggregate health status of all system components."""
    import httpx

    from ..config import settings

    components: list[ComponentStatus] = []
    overall = "healthy"

    service_urls = {
        "metrics-collector": f"{settings.metrics_collector_url}/healthz",
        "anomaly-detector": f"{settings.anomaly_detector_url}/healthz",
        "healing-controller": f"{settings.healing_controller_url}/healthz",
    }

    async with httpx.AsyncClient(timeout=5.0) as client:
        for name, url in service_urls.items():
            try:
                resp = await client.get(url)
                components.append(
                    ComponentStatus(
                        name=name,
                        status="healthy" if resp.status_code == 200 else "unhealthy",
                        latency_ms=resp.elapsed.total_seconds() * 1000,
                    )
                )
                if resp.status_code != 200:
                    overall = "degraded"
            except Exception:
                components.append(
                    ComponentStatus(name=name, status="unhealthy")
                )
                overall = "degraded"

    return SystemHealthResponse(
        status=overall,
        timestamp=datetime.now(timezone.utc),
        components=components,
    )
