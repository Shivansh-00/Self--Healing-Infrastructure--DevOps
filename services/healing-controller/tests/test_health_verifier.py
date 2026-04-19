"""Tests for the HealthVerifier — multi-strategy health check engine."""

from __future__ import annotations

import asyncio
import os
import sys
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, PropertyMock, patch

import pytest

_service_root = str(Path(__file__).resolve().parent.parent)
_project_root = str(Path(__file__).resolve().parent.parent.parent.parent)
for p in [_service_root, _project_root]:
    if p not in sys.path:
        sys.path.insert(0, p)

os.environ.setdefault("DATABASE_URL", "postgresql+asyncpg://test:test@localhost/test")
os.environ.setdefault("REDIS_HOST", "localhost")

from src.health_verifier import HealthVerifier


# ── Helpers ──────────────────────────────────────────────────


def _mock_k8s_client():
    return MagicMock()


def _make_deployment_status(available=3, desired=3, updated=3, unavailable=0):
    """Create a mock deployment with configurable replica status."""
    deploy = MagicMock()
    deploy.status.available_replicas = available
    deploy.status.updated_replicas = updated
    deploy.status.unavailable_replicas = unavailable
    deploy.spec.replicas = desired
    return deploy


def _make_pod_status(phase="Running", containers_ready=True):
    """Create a mock pod with configurable status."""
    pod = MagicMock()
    pod.status.phase = phase
    container = MagicMock()
    container.ready = containers_ready
    pod.status.container_statuses = [container]
    return pod


# ── HealthVerifier Tests ─────────────────────────────────────


class TestHealthVerifierDeploymentReady:
    """Tests for check_type = deployment_ready."""

    def setup_method(self):
        self.verifier = HealthVerifier()

    @pytest.mark.asyncio
    @patch("src.health_verifier.k8s.client.AppsV1Api")
    async def test_deployment_ready_success(self, mock_apps_cls):
        mock_api = AsyncMock()
        mock_apps_cls.return_value = mock_api
        mock_api.read_namespaced_deployment.return_value = _make_deployment_status(
            available=3, desired=3, updated=3, unavailable=0,
        )

        result = await self.verifier.verify(
            target="my-deploy",
            namespace="default",
            check_config={"type": "deployment_ready", "timeout": "1s", "interval": "0.1s"},
            k8s_client=_mock_k8s_client(),
        )
        assert result is True

    @pytest.mark.asyncio
    @patch("src.health_verifier.k8s.client.AppsV1Api")
    async def test_deployment_not_ready_unavailable_replicas(self, mock_apps_cls):
        mock_api = AsyncMock()
        mock_apps_cls.return_value = mock_api
        mock_api.read_namespaced_deployment.return_value = _make_deployment_status(
            available=1, desired=3, updated=1, unavailable=2,
        )

        result = await self.verifier.verify(
            target="my-deploy",
            namespace="default",
            check_config={"type": "deployment_ready", "timeout": "0.3s", "interval": "0.1s"},
            k8s_client=_mock_k8s_client(),
        )
        assert result is False


class TestHealthVerifierPodRunning:
    """Tests for check_type = pod_running."""

    def setup_method(self):
        self.verifier = HealthVerifier()

    @pytest.mark.asyncio
    @patch("src.health_verifier.k8s.client.CoreV1Api")
    async def test_pod_running_healthy(self, mock_core_cls):
        mock_api = AsyncMock()
        mock_core_cls.return_value = mock_api
        mock_api.read_namespaced_pod.return_value = _make_pod_status(
            phase="Running", containers_ready=True,
        )

        result = await self.verifier.verify(
            target="my-pod-abc12",
            namespace="default",
            check_config={"type": "pod_running", "timeout": "1s", "interval": "0.1s"},
            k8s_client=_mock_k8s_client(),
        )
        assert result is True

    @pytest.mark.asyncio
    @patch("src.health_verifier.k8s.client.CoreV1Api")
    async def test_pod_not_running(self, mock_core_cls):
        mock_api = AsyncMock()
        mock_core_cls.return_value = mock_api
        mock_api.read_namespaced_pod.return_value = _make_pod_status(
            phase="Pending", containers_ready=False,
        )

        result = await self.verifier.verify(
            target="my-pod-abc12",
            namespace="default",
            check_config={"type": "pod_running", "timeout": "0.3s", "interval": "0.1s"},
            k8s_client=_mock_k8s_client(),
        )
        assert result is False


class TestHealthVerifierHttpProbe:
    """Tests for check_type = http_probe."""

    def setup_method(self):
        self.verifier = HealthVerifier()

    @pytest.mark.asyncio
    @patch("src.health_verifier.httpx.AsyncClient")
    async def test_http_probe_success(self, mock_client_cls):
        mock_client = AsyncMock()
        mock_client_cls.return_value.__aenter__ = AsyncMock(return_value=mock_client)
        mock_client_cls.return_value.__aexit__ = AsyncMock(return_value=False)

        response = MagicMock()
        response.status_code = 200
        response.text = '{"status": "ok"}'
        mock_client.get = AsyncMock(return_value=response)

        result = await self.verifier.verify(
            target="http://localhost:8080/health",
            namespace="default",
            check_config={
                "type": "http_probe",
                "timeout": "1s",
                "interval": "0.1s",
                "expected_status": 200,
            },
            k8s_client=_mock_k8s_client(),
        )
        assert result is True

    @pytest.mark.asyncio
    @patch("src.health_verifier.httpx.AsyncClient")
    async def test_http_probe_wrong_status(self, mock_client_cls):
        mock_client = AsyncMock()
        mock_client_cls.return_value.__aenter__ = AsyncMock(return_value=mock_client)
        mock_client_cls.return_value.__aexit__ = AsyncMock(return_value=False)

        response = MagicMock()
        response.status_code = 503
        response.text = "Service Unavailable"
        mock_client.get = AsyncMock(return_value=response)

        result = await self.verifier.verify(
            target="http://localhost:8080/health",
            namespace="default",
            check_config={
                "type": "http_probe",
                "timeout": "0.3s",
                "interval": "0.1s",
                "expected_status": 200,
            },
            k8s_client=_mock_k8s_client(),
        )
        assert result is False


class TestHealthVerifierComposite:
    """Tests for check_type = composite."""

    def setup_method(self):
        self.verifier = HealthVerifier()

    @pytest.mark.asyncio
    @patch("src.health_verifier.k8s.client.AppsV1Api")
    @patch("src.health_verifier.k8s.client.CoreV1Api")
    async def test_composite_all_pass(self, mock_core_cls, mock_apps_cls):
        mock_apps = AsyncMock()
        mock_apps_cls.return_value = mock_apps
        mock_apps.read_namespaced_deployment.return_value = _make_deployment_status()

        mock_core = AsyncMock()
        mock_core_cls.return_value = mock_core
        mock_core.read_namespaced_pod.return_value = _make_pod_status()

        # Composite check with two sub-checks
        result = await self.verifier.verify(
            target="my-deploy",
            namespace="default",
            check_config={
                "type": "composite",
                "timeout": "2s",
                "interval": "0.1s",
                "checks": [
                    {"type": "deployment_ready", "timeout": "1s", "interval": "0.1s"},
                ],
            },
            k8s_client=_mock_k8s_client(),
        )
        assert result is True


class TestHealthVerifierEdgeCases:
    """Edge cases and error handling."""

    def setup_method(self):
        self.verifier = HealthVerifier()

    @pytest.mark.asyncio
    async def test_unknown_check_type_returns_false(self):
        result = await self.verifier.verify(
            target="x",
            namespace="default",
            check_config={"type": "nonexistent_check", "timeout": "0.1s", "interval": "0.05s"},
            k8s_client=_mock_k8s_client(),
        )
        assert result is False

    @pytest.mark.asyncio
    @patch("src.health_verifier.k8s.client.AppsV1Api")
    async def test_api_exception_treated_as_not_ready(self, mock_apps_cls):
        mock_api = AsyncMock()
        mock_apps_cls.return_value = mock_api
        mock_api.read_namespaced_deployment.side_effect = Exception("API unavailable")

        result = await self.verifier.verify(
            target="broken-deploy",
            namespace="default",
            check_config={"type": "deployment_ready", "timeout": "0.3s", "interval": "0.1s"},
            k8s_client=_mock_k8s_client(),
        )
        assert result is False
