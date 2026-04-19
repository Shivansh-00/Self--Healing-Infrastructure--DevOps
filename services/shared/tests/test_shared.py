"""Tests for the shared library package."""

from __future__ import annotations

import time
from datetime import datetime, timezone
from uuid import UUID

import pytest
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient
from pydantic import ValidationError

from shared.health import HealthResponse, HealthStatus, register_health_check, router
from shared.middleware import RequestIdMiddleware, TimingMiddleware
from shared.schemas import (
    ActionStatus,
    ActionType,
    AnomalyEvent,
    AnomalyType,
    HealingActionRecord,
    HealingActionRequest,
    MetricEvent,
    PredictionInfo,
    Severity,
)


# ── Schema Tests ────────────────────────────────────────────


class TestEnums:
    def test_severity_values(self):
        assert Severity.CRITICAL.value == "critical"
        assert Severity.WARNING.value == "warning"
        assert Severity.INFO.value == "info"

    def test_anomaly_type_values(self):
        assert AnomalyType.HIGH_CPU.value == "HIGH_CPU"
        assert len(AnomalyType) == 9

    def test_action_type_values(self):
        assert ActionType.RESTART_POD.value == "restart_pod"
        assert ActionType.ROLLBACK.value == "rollback"
        assert len(ActionType) == 7

    def test_action_status_values(self):
        assert ActionStatus.SUCCESS.value == "success"
        assert len(ActionStatus) == 5


class TestMetricEvent:
    def test_valid_metric_event(self):
        evt = MetricEvent(
            timestamp=datetime.now(timezone.utc),
            source="prometheus",
            metric_name="cpu_utilization",
            value=72.5,
            labels={"instance": "node-1"},
        )
        assert evt.value == 72.5
        assert evt.source == "prometheus"
        assert evt.metric_type == "gauge"

    def test_default_fields(self):
        evt = MetricEvent(
            timestamp=datetime.now(timezone.utc),
            source="cw",
            metric_name="mem",
            value=0.0,
        )
        assert evt.labels == {}
        assert evt.unit == ""


class TestAnomalyEvent:
    def test_auto_uuid_and_timestamp(self):
        evt = AnomalyEvent(
            anomaly_type=AnomalyType.HIGH_CPU,
            severity=Severity.WARNING,
            source_metric="container_cpu_usage",
            target_service="api-gateway",
            detection_model="isolation_forest",
            confidence=0.85,
            raw_value=95.0,
        )
        assert isinstance(evt.event_id, UUID)
        assert evt.timestamp <= datetime.now(timezone.utc)
        assert evt.confidence == 0.85

    def test_custom_fields(self):
        evt = AnomalyEvent(
            anomaly_type=AnomalyType.OOM_PREDICTED,
            severity=Severity.CRITICAL,
            source_metric="memory",
            target_service="svc",
            detection_model="lstm",
            confidence=0.95,
            raw_value=1024.0,
            prediction=PredictionInfo(
                will_breach_slo=True, estimated_time_to_breach="15m"
            ),
        )
        assert evt.prediction.will_breach_slo is True


class TestHealingActionRequest:
    def test_valid_request(self):
        req = HealingActionRequest(
            action_type=ActionType.RESTART_POD,
            target_service="my-service",
            parameters={"pod": "my-pod-xyz"},
        )
        assert req.action_type == ActionType.RESTART_POD


# ── Health Endpoint Tests ────────────────────────────────────


@pytest.fixture
def health_app():
    app = FastAPI()
    app.include_router(router)
    return app


@pytest.mark.asyncio
async def test_liveness(health_app):
    transport = ASGITransport(app=health_app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        resp = await client.get("/healthz")
        assert resp.status_code == 200
        body = resp.json()
        assert body["status"] == "healthy"


@pytest.mark.asyncio
async def test_readiness(health_app):
    transport = ASGITransport(app=health_app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        resp = await client.get("/readyz")
        assert resp.status_code == 200


# ── Middleware Tests ─────────────────────────────────────────


@pytest.fixture
def middleware_app():
    app = FastAPI()
    app.add_middleware(TimingMiddleware)
    app.add_middleware(RequestIdMiddleware)

    @app.get("/ping")
    async def ping():
        return {"ok": True}

    return app


@pytest.mark.asyncio
async def test_request_id_middleware(middleware_app):
    transport = ASGITransport(app=middleware_app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        resp = await client.get("/ping")
        assert "x-request-id" in resp.headers


@pytest.mark.asyncio
async def test_custom_request_id_passthrough(middleware_app):
    transport = ASGITransport(app=middleware_app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        resp = await client.get("/ping", headers={"X-Request-ID": "my-id-123"})
        assert resp.headers["x-request-id"] == "my-id-123"


@pytest.mark.asyncio
async def test_timing_middleware(middleware_app):
    transport = ASGITransport(app=middleware_app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        resp = await client.get("/ping")
        assert "x-process-time-ms" in resp.headers
        elapsed = float(resp.headers["x-process-time-ms"])
        assert elapsed >= 0
