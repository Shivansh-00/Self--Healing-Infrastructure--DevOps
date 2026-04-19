"""Tests for the kopf-based Kubernetes operator — HealingPolicy CRD handlers."""

from __future__ import annotations

import asyncio
import os
import sys
from datetime import datetime, timezone, timedelta
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

_service_root = str(Path(__file__).resolve().parent.parent)
_project_root = str(Path(__file__).resolve().parent.parent.parent.parent)
for p in [_service_root, _project_root]:
    if p not in sys.path:
        sys.path.insert(0, p)

os.environ.setdefault("DATABASE_URL", "postgresql+asyncpg://test:test@localhost/test")
os.environ.setdefault("REDIS_HOST", "localhost")

from src.crd import PolicyPhase, HealingPolicyCRD, HealingPolicyStatus
from src.operator import (
    _determine_phase,
    _build_crd,
    _patch_status,
    on_create,
    on_update,
    on_delete,
    reconcile,
    set_operator_state,
    _operator_state,
)


# ── Helpers ──────────────────────────────────────────────────


def _make_policy_body(
    name: str = "test-policy",
    namespace: str = "production",
    generation: int = 1,
    enabled: bool = True,
    dry_run: bool = False,
    dry_run_until: str | None = None,
    anomaly_type: str = "high_cpu",
    severity: list[str] | None = None,
    action_type: str = "restart_pod",
    priority: int = 100,
) -> dict:
    """Build a realistic HealingPolicy CRD body dict."""
    body = {
        "apiVersion": "selfhealing.io/v1alpha1",
        "kind": "HealingPolicy",
        "metadata": {
            "name": name,
            "namespace": namespace,
            "generation": generation,
            "uid": "test-uid-12345",
        },
        "spec": {
            "description": f"Test policy {name}",
            "enabled": enabled,
            "priority": priority,
            "dryRun": dry_run,
            "trigger": {
                "anomalyType": anomaly_type,
                "severity": severity or ["critical", "warning"],
                "targetServices": ["*"],
                "minConfidence": 0.7,
            },
            "action": {
                "type": action_type,
                "params": {},
            },
            "safety": {
                "maxActionsPerHour": 10,
                "cooldownPeriod": "5m",
                "blastRadiusPercent": 25,
                "circuitBreakerThreshold": 3,
                "requireApproval": False,
            },
        },
        "status": {},
    }
    if dry_run_until:
        body["spec"]["dryRunUntil"] = dry_run_until
    return body


def _make_mock_engines():
    """Create a mock PolicyEngine and SafetyEngine."""
    policy_engine = MagicMock()
    policy_engine.add_policy = MagicMock()
    policy_engine.remove_policy = MagicMock()
    safety_engine = MagicMock()
    return policy_engine, safety_engine


# ── _determine_phase Tests ───────────────────────────────────


class TestDeterminePhase:
    """Tests for the _determine_phase helper."""

    def test_active_when_enabled_no_dryrun(self):
        spec = {"enabled": True, "dryRun": False}
        assert _determine_phase(spec) == PolicyPhase.ACTIVE

    def test_disabled_when_not_enabled(self):
        spec = {"enabled": False, "dryRun": False}
        assert _determine_phase(spec) == PolicyPhase.DISABLED

    def test_dryrun_without_expiry(self):
        spec = {"enabled": True, "dryRun": True}
        assert _determine_phase(spec) == PolicyPhase.DRY_RUN

    def test_dryrun_with_future_expiry(self):
        future = (datetime.now(timezone.utc) + timedelta(hours=24)).isoformat()
        spec = {"enabled": True, "dryRun": True, "dryRunUntil": future}
        assert _determine_phase(spec) == PolicyPhase.DRY_RUN

    def test_dryrun_expired_becomes_active(self):
        past = (datetime.now(timezone.utc) - timedelta(hours=1)).isoformat()
        spec = {"enabled": True, "dryRun": True, "dryRunUntil": past}
        assert _determine_phase(spec) == PolicyPhase.ACTIVE

    def test_disabled_takes_precedence_over_dryrun(self):
        spec = {"enabled": False, "dryRun": True}
        assert _determine_phase(spec) == PolicyPhase.DISABLED

    def test_defaults_enabled_true(self):
        spec = {}
        assert _determine_phase(spec) == PolicyPhase.ACTIVE

    def test_invalid_dryrun_until_stays_dryrun(self):
        spec = {"enabled": True, "dryRun": True, "dryRunUntil": "not-a-date"}
        assert _determine_phase(spec) == PolicyPhase.DRY_RUN


# ── on_create Tests ──────────────────────────────────────────


class TestOnCreate:
    """Tests for the CRD create handler."""

    def setup_method(self):
        self.policy_engine, self.safety_engine = _make_mock_engines()
        set_operator_state(
            policy_engine=self.policy_engine,
            safety_engine=self.safety_engine,
            kube_namespace="production",
        )

    @pytest.mark.asyncio
    @patch("src.operator._patch_status", new_callable=AsyncMock)
    async def test_create_adds_policy_to_engine(self, mock_patch_status):
        body = _make_policy_body()
        meta = body["metadata"]
        spec = body["spec"]

        result = await on_create(body=body, meta=meta, spec=spec)

        self.policy_engine.add_policy.assert_called_once()
        assert "synced" in result["message"].lower()

    @pytest.mark.asyncio
    @patch("src.operator._patch_status", new_callable=AsyncMock)
    async def test_create_patches_status_active(self, mock_patch_status):
        body = _make_policy_body()

        await on_create(body=body, meta=body["metadata"], spec=body["spec"])

        mock_patch_status.assert_called_once()
        status_arg = mock_patch_status.call_args[1].get("status") or mock_patch_status.call_args[0][2]
        assert status_arg.phase == PolicyPhase.ACTIVE

    @pytest.mark.asyncio
    @patch("src.operator._patch_status", new_callable=AsyncMock)
    async def test_create_dryrun_policy_phase(self, mock_patch_status):
        body = _make_policy_body(dry_run=True)

        await on_create(body=body, meta=body["metadata"], spec=body["spec"])

        status_arg = mock_patch_status.call_args[0][2]
        assert status_arg.phase == PolicyPhase.DRY_RUN

    @pytest.mark.asyncio
    @patch("src.operator._patch_status", new_callable=AsyncMock)
    async def test_create_disabled_policy_phase(self, mock_patch_status):
        body = _make_policy_body(enabled=False)

        await on_create(body=body, meta=body["metadata"], spec=body["spec"])

        status_arg = mock_patch_status.call_args[0][2]
        assert status_arg.phase == PolicyPhase.DISABLED

    @pytest.mark.asyncio
    @patch("src.operator._patch_status", new_callable=AsyncMock)
    async def test_create_failure_patches_error_status(self, mock_patch_status):
        """When add_policy raises, handler should patch ERROR status and raise TemporaryError."""
        import kopf

        self.policy_engine.add_policy.side_effect = ValueError("bad policy")
        body = _make_policy_body()

        with pytest.raises(kopf.TemporaryError):
            await on_create(body=body, meta=body["metadata"], spec=body["spec"])

        # Error status should be patched
        assert mock_patch_status.call_count == 1
        status_arg = mock_patch_status.call_args[0][2]
        assert status_arg.phase == PolicyPhase.ERROR


# ── on_update Tests ──────────────────────────────────────────


class TestOnUpdate:
    """Tests for the CRD update handler."""

    def setup_method(self):
        self.policy_engine, self.safety_engine = _make_mock_engines()
        set_operator_state(
            policy_engine=self.policy_engine,
            safety_engine=self.safety_engine,
            kube_namespace="production",
        )

    @pytest.mark.asyncio
    @patch("src.operator._patch_status", new_callable=AsyncMock)
    async def test_update_removes_old_and_adds_new(self, mock_patch_status):
        body = _make_policy_body(name="my-policy")

        await on_update(body=body, meta=body["metadata"], spec=body["spec"])

        self.policy_engine.remove_policy.assert_called_once_with("my-policy")
        self.policy_engine.add_policy.assert_called_once()

    @pytest.mark.asyncio
    @patch("src.operator._patch_status", new_callable=AsyncMock)
    async def test_update_patches_status(self, mock_patch_status):
        body = _make_policy_body()

        await on_update(body=body, meta=body["metadata"], spec=body["spec"])

        mock_patch_status.assert_called_once()
        status_arg = mock_patch_status.call_args[0][2]
        assert "re-synced" in status_arg.message.lower()

    @pytest.mark.asyncio
    @patch("src.operator._patch_status", new_callable=AsyncMock)
    async def test_update_failure_patches_error(self, mock_patch_status):
        import kopf

        self.policy_engine.add_policy.side_effect = RuntimeError("boom")
        body = _make_policy_body()

        with pytest.raises(kopf.TemporaryError):
            await on_update(body=body, meta=body["metadata"], spec=body["spec"])

        status_arg = mock_patch_status.call_args[0][2]
        assert status_arg.phase == PolicyPhase.ERROR


# ── on_delete Tests ──────────────────────────────────────────


class TestOnDelete:
    """Tests for the CRD delete handler."""

    def setup_method(self):
        self.policy_engine, self.safety_engine = _make_mock_engines()
        set_operator_state(
            policy_engine=self.policy_engine,
            safety_engine=self.safety_engine,
            kube_namespace="production",
        )

    @pytest.mark.asyncio
    async def test_delete_removes_policy(self):
        meta = {"name": "doomed-policy", "namespace": "production"}

        result = await on_delete(meta=meta)

        self.policy_engine.remove_policy.assert_called_once_with("doomed-policy")
        assert "removed" in result["message"].lower()


# ── reconcile Tests ──────────────────────────────────────────


class TestReconcile:
    """Tests for the periodic reconciliation timer handler."""

    def setup_method(self):
        self.policy_engine, self.safety_engine = _make_mock_engines()
        set_operator_state(
            policy_engine=self.policy_engine,
            safety_engine=self.safety_engine,
            kube_namespace="production",
        )

    @pytest.mark.asyncio
    @patch("src.operator._patch_status", new_callable=AsyncMock)
    async def test_reconcile_patches_status(self, mock_patch_status):
        body = _make_policy_body()
        body["status"] = {"phase": "Active", "totalExecutions": 5, "successCount": 4, "failureCount": 1}

        await reconcile(body=body, meta=body["metadata"], spec=body["spec"])

        mock_patch_status.assert_called_once()
        status_arg = mock_patch_status.call_args[0][2]
        assert status_arg.phase == PolicyPhase.ACTIVE
        assert status_arg.total_executions == 5

    @pytest.mark.asyncio
    @patch("src.operator._patch_status", new_callable=AsyncMock)
    async def test_reconcile_dry_run_expiry_promotes(self, mock_patch_status):
        """When a DRY_RUN policy's dryRunUntil has passed, reconcile should promote to ACTIVE."""
        past = (datetime.now(timezone.utc) - timedelta(hours=1)).isoformat()
        body = _make_policy_body(dry_run=True, dry_run_until=past)
        body["status"] = {"phase": "DryRun"}

        await reconcile(body=body, meta=body["metadata"], spec=body["spec"])

        # Should have removed and re-added policy
        self.policy_engine.remove_policy.assert_called_once()
        self.policy_engine.add_policy.assert_called_once()

        status_arg = mock_patch_status.call_args[0][2]
        assert status_arg.phase == PolicyPhase.ACTIVE


# ── _patch_status Tests ──────────────────────────────────────


class TestPatchStatus:
    """Tests for the CRD status patching helper."""

    @pytest.mark.asyncio
    @patch("src.operator.k8s.client.ApiClient")
    async def test_patch_status_calls_api(self, mock_api_client_cls):
        mock_ctx = AsyncMock()
        mock_api_client_cls.return_value.__aenter__ = AsyncMock(return_value=mock_ctx)
        mock_api_client_cls.return_value.__aexit__ = AsyncMock(return_value=False)

        mock_crd_api = MagicMock()
        mock_crd_api.patch_namespaced_custom_object_status = AsyncMock()

        with patch("src.operator.k8s.client.CustomObjectsApi", return_value=mock_crd_api):
            status = HealingPolicyStatus(
                phase=PolicyPhase.ACTIVE,
                last_evaluated=datetime.now(timezone.utc),
                message="test",
                observed_generation=1,
            )
            await _patch_status("test-policy", "production", status)

            mock_crd_api.patch_namespaced_custom_object_status.assert_called_once()

    @pytest.mark.asyncio
    @patch("src.operator.k8s.client.ApiClient")
    async def test_patch_status_handles_api_error(self, mock_api_client_cls):
        """Status patching failures should be logged but not raise."""
        mock_ctx = AsyncMock()
        mock_api_client_cls.return_value.__aenter__ = AsyncMock(return_value=mock_ctx)
        mock_api_client_cls.return_value.__aexit__ = AsyncMock(return_value=False)

        mock_crd_api = MagicMock()
        mock_crd_api.patch_namespaced_custom_object_status = AsyncMock(
            side_effect=Exception("API down")
        )

        with patch("src.operator.k8s.client.CustomObjectsApi", return_value=mock_crd_api):
            status = HealingPolicyStatus(
                phase=PolicyPhase.ERROR,
                message="test error",
                observed_generation=1,
            )
            # Should not raise
            await _patch_status("test-policy", "production", status)


# ── CRD Model Tests ──────────────────────────────────────────


class TestHealingPolicyCRD:
    """Tests for the CRD Pydantic models."""

    def test_from_k8s_object(self):
        body = _make_policy_body(name="my-policy", anomaly_type="high_memory")
        crd = HealingPolicyCRD.from_k8s_object(body)

        assert crd.metadata["name"] == "my-policy"
        assert crd.spec.trigger.anomaly_type == "high_memory"
        assert crd.spec.action.type == "restart_pod"
        assert crd.spec.enabled is True

    def test_to_policy_engine_dict(self):
        body = _make_policy_body(name="test-pol", priority=200)
        crd = HealingPolicyCRD.from_k8s_object(body)
        result = crd.to_policy_engine_dict()

        assert result["name"] == "test-pol"
        assert result["priority"] == 200
        assert "trigger" in result
        assert "action" in result

    def test_to_k8s_status_patch(self):
        body = _make_policy_body()
        crd = HealingPolicyCRD.from_k8s_object(body)
        crd.status = HealingPolicyStatus(
            phase=PolicyPhase.ACTIVE,
            message="ok",
            observed_generation=1,
        )
        patch = crd.to_k8s_status_patch()

        assert "status" in patch
        assert patch["status"]["phase"] == "Active"
