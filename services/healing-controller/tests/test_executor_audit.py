"""Tests for HealingExecutor — retries, timeouts, audit, rollback tracking."""

from __future__ import annotations

import asyncio
import os
import sys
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

from shared.schemas import ActionStatus, ActionType
from src.executor import (
    AttemptRecord,
    ExecutionPolicy,
    ExecutionResult,
    HealingExecutor,
    RetryPolicy,
)


# ── RetryPolicy unit tests ───────────────────────────────────


class TestRetryPolicy:
    """Tests for retry delay calculation."""

    def test_base_delay(self):
        policy = RetryPolicy(jitter=False)
        assert policy.delay_for(0) == policy.base_delay_s  # 2.0

    def test_exponential_backoff(self):
        policy = RetryPolicy(base_delay_s=1.0, backoff_factor=2.0, jitter=False, max_delay_s=100.0)
        assert policy.delay_for(0) == 1.0
        assert policy.delay_for(1) == 2.0
        assert policy.delay_for(2) == 4.0
        assert policy.delay_for(3) == 8.0

    def test_max_delay_clamp(self):
        policy = RetryPolicy(base_delay_s=10.0, backoff_factor=3.0, max_delay_s=20.0, jitter=False)
        assert policy.delay_for(5) == 20.0  # Would be 2430.0 without clamp

    def test_jitter_bounds(self):
        policy = RetryPolicy(base_delay_s=10.0, backoff_factor=1.0, jitter=True, max_delay_s=100.0)
        delays = [policy.delay_for(0) for _ in range(100)]
        # With jitter: delay * (0.5 + random()) → [5.0, 20.0)
        assert all(4.9 <= d <= 20.1 for d in delays)


# ── ExecutionResult tests ─────────────────────────────────────


class TestExecutionResult:
    def test_success_property_true(self):
        r = ExecutionResult(
            action_type="restart_pod", target="p", namespace="ns",
            final_status=ActionStatus.SUCCESS, final_message="ok", total_duration_ms=50,
        )
        assert r.success is True

    def test_success_property_false(self):
        r = ExecutionResult(
            action_type="restart_pod", target="p", namespace="ns",
            final_status=ActionStatus.FAILED, final_message="err", total_duration_ms=50,
        )
        assert r.success is False


# ── Executor core execution ───────────────────────────────────


def _make_executor(plugin, *, audit=None, rollback=None, policy=None):
    registry = {"restart_pod": plugin}
    return HealingExecutor(
        action_registry=registry,
        audit_repo=audit,
        rollback_orchestrator=rollback,
        default_policy=policy or ExecutionPolicy(timeout_s=5.0, retry=RetryPolicy(max_attempts=1, jitter=False)),
    )


class TestExecutorExecution:
    """Tests for basic execute flow."""

    @pytest.mark.asyncio
    async def test_successful_execution(self):
        plugin = MagicMock()
        plugin.execute = AsyncMock(return_value=(ActionStatus.SUCCESS, "restarted"))
        executor = _make_executor(plugin)

        result = await executor.execute(
            action_type="restart_pod", target="pod-a", namespace="ns",
            params={}, k8s_client=MagicMock(),
        )
        assert result.success is True
        assert result.final_status == ActionStatus.SUCCESS
        assert len(result.attempts) == 1
        plugin.execute.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_unknown_action_returns_failed(self):
        executor = HealingExecutor(action_registry={})
        result = await executor.execute(
            action_type="nonexistent", target="t", namespace="ns",
            params={}, k8s_client=MagicMock(),
        )
        assert result.final_status == ActionStatus.FAILED
        assert "Unknown action type" in result.final_message

    @pytest.mark.asyncio
    async def test_timeout_returns_failed(self):
        async def slow_execute(*args, **kwargs):
            await asyncio.sleep(10)
            return ActionStatus.SUCCESS, "ok"

        plugin = MagicMock()
        plugin.execute = AsyncMock(side_effect=slow_execute)
        policy = ExecutionPolicy(timeout_s=0.1, retry=RetryPolicy(max_attempts=1, jitter=False))
        executor = _make_executor(plugin, policy=policy)

        result = await executor.execute(
            action_type="restart_pod", target="pod-a", namespace="ns",
            params={}, k8s_client=MagicMock(),
        )
        assert result.final_status == ActionStatus.FAILED
        assert "timed out" in result.final_message

    @pytest.mark.asyncio
    async def test_plugin_exception_returns_failed(self):
        plugin = MagicMock()
        plugin.execute = AsyncMock(side_effect=RuntimeError("k8s API error"))
        executor = _make_executor(plugin)

        result = await executor.execute(
            action_type="restart_pod", target="pod-a", namespace="ns",
            params={}, k8s_client=MagicMock(),
        )
        assert result.final_status == ActionStatus.FAILED
        assert "Unhandled exception" in result.final_message


# ── Retry behavior ────────────────────────────────────────────


class TestExecutorRetries:
    """Tests for retry logic."""

    @pytest.mark.asyncio
    async def test_retries_on_failure(self):
        call_count = 0

        async def flaky(*args, **kwargs):
            nonlocal call_count
            call_count += 1
            if call_count < 3:
                return ActionStatus.FAILED, "transient"
            return ActionStatus.SUCCESS, "ok"

        plugin = MagicMock()
        plugin.execute = AsyncMock(side_effect=flaky)
        policy = ExecutionPolicy(
            timeout_s=5.0,
            retry=RetryPolicy(max_attempts=3, base_delay_s=0.01, jitter=False),
        )
        executor = _make_executor(plugin, policy=policy)

        result = await executor.execute(
            action_type="restart_pod", target="pod-a", namespace="ns",
            params={}, k8s_client=MagicMock(),
        )
        assert result.success is True
        assert len(result.attempts) == 3

    @pytest.mark.asyncio
    async def test_no_retry_on_non_retryable_status(self):
        plugin = MagicMock()
        plugin.execute = AsyncMock(return_value=(ActionStatus.SKIPPED, "dry run"))
        policy = ExecutionPolicy(
            timeout_s=5.0,
            retry=RetryPolicy(max_attempts=3, retryable_statuses=(ActionStatus.FAILED,), jitter=False),
        )
        executor = _make_executor(plugin, policy=policy)

        result = await executor.execute(
            action_type="restart_pod", target="pod-a", namespace="ns",
            params={}, k8s_client=MagicMock(),
        )
        assert result.final_status == ActionStatus.SKIPPED
        assert len(result.attempts) == 1  # Stopped after 1 — not retryable

    @pytest.mark.asyncio
    async def test_max_attempts_exhausted(self):
        plugin = MagicMock()
        plugin.execute = AsyncMock(return_value=(ActionStatus.FAILED, "always fails"))
        policy = ExecutionPolicy(
            timeout_s=5.0,
            retry=RetryPolicy(max_attempts=2, base_delay_s=0.01, jitter=False),
        )
        executor = _make_executor(plugin, policy=policy)

        result = await executor.execute(
            action_type="restart_pod", target="pod-a", namespace="ns",
            params={}, k8s_client=MagicMock(),
        )
        assert result.final_status == ActionStatus.FAILED
        assert len(result.attempts) == 2
        assert result.success is False


# ── Audit integration ─────────────────────────────────────────


class TestExecutorAudit:
    """Tests for audit repository integration."""

    @pytest.mark.asyncio
    async def test_audit_called_on_success(self):
        plugin = MagicMock()
        plugin.execute = AsyncMock(return_value=(ActionStatus.SUCCESS, "ok"))
        audit = MagicMock()
        audit.record_action = AsyncMock()
        executor = _make_executor(plugin, audit=audit)

        await executor.execute(
            action_type="restart_pod", target="pod-a", namespace="ns",
            params={"grace": 30}, k8s_client=MagicMock(),
            policy_name="cpu-high", anomaly_event_id="evt-1",
        )
        audit.record_action.assert_awaited_once()
        call_kw = audit.record_action.call_args
        assert call_kw.kwargs["status"] == ActionStatus.SUCCESS
        assert call_kw.kwargs["policy_name"] == "cpu-high"
        assert call_kw.kwargs["anomaly_event_id"] == "evt-1"

    @pytest.mark.asyncio
    async def test_audit_called_on_failure(self):
        plugin = MagicMock()
        plugin.execute = AsyncMock(return_value=(ActionStatus.FAILED, "err"))
        audit = MagicMock()
        audit.record_action = AsyncMock()
        executor = _make_executor(plugin, audit=audit)

        await executor.execute(
            action_type="restart_pod", target="pod-a", namespace="ns",
            params={}, k8s_client=MagicMock(),
        )
        audit.record_action.assert_awaited_once()
        assert audit.record_action.call_args.kwargs["status"] == ActionStatus.FAILED

    @pytest.mark.asyncio
    async def test_audit_exception_does_not_break_execution(self):
        plugin = MagicMock()
        plugin.execute = AsyncMock(return_value=(ActionStatus.SUCCESS, "ok"))
        audit = MagicMock()
        audit.record_action = AsyncMock(side_effect=Exception("DB down"))
        executor = _make_executor(plugin, audit=audit)

        result = await executor.execute(
            action_type="restart_pod", target="pod-a", namespace="ns",
            params={}, k8s_client=MagicMock(),
        )
        # Execution succeeds even though audit failed
        assert result.success is True

    @pytest.mark.asyncio
    async def test_no_audit_when_repo_is_none(self):
        plugin = MagicMock()
        plugin.execute = AsyncMock(return_value=(ActionStatus.SUCCESS, "ok"))
        executor = _make_executor(plugin, audit=None)

        result = await executor.execute(
            action_type="restart_pod", target="pod-a", namespace="ns",
            params={}, k8s_client=MagicMock(),
        )
        assert result.success is True  # no error even without audit


# ── Rollback tracking ─────────────────────────────────────────


class TestExecutorRollbackTracking:
    """Tests for rollback orchestrator integration."""

    @pytest.mark.asyncio
    async def test_success_tracked_in_rollback(self):
        plugin = MagicMock()
        plugin.execute = AsyncMock(return_value=(ActionStatus.SUCCESS, "ok"))
        rollback = MagicMock()
        rollback.track_action = MagicMock()
        executor = _make_executor(plugin, rollback=rollback)

        await executor.execute(
            action_type="restart_pod", target="pod-a", namespace="ns",
            params={"grace": 30}, k8s_client=MagicMock(),
            session_id="sess-1",
        )
        rollback.track_action.assert_called_once()
        call_kw = rollback.track_action.call_args
        assert call_kw.kwargs["session_id"] == "sess-1"
        assert call_kw.kwargs["action_type"] == "restart_pod"

    @pytest.mark.asyncio
    async def test_failure_not_tracked_in_rollback(self):
        plugin = MagicMock()
        plugin.execute = AsyncMock(return_value=(ActionStatus.FAILED, "err"))
        rollback = MagicMock()
        rollback.track_action = MagicMock()
        executor = _make_executor(plugin, rollback=rollback)

        await executor.execute(
            action_type="restart_pod", target="pod-a", namespace="ns",
            params={}, k8s_client=MagicMock(), session_id="sess-1",
        )
        rollback.track_action.assert_not_called()

    @pytest.mark.asyncio
    async def test_no_session_id_skips_rollback_tracking(self):
        plugin = MagicMock()
        plugin.execute = AsyncMock(return_value=(ActionStatus.SUCCESS, "ok"))
        rollback = MagicMock()
        rollback.track_action = MagicMock()
        executor = _make_executor(plugin, rollback=rollback)

        await executor.execute(
            action_type="restart_pod", target="pod-a", namespace="ns",
            params={}, k8s_client=MagicMock(),
            # no session_id
        )
        rollback.track_action.assert_not_called()

    @pytest.mark.asyncio
    async def test_rollback_tracking_error_swallowed(self):
        plugin = MagicMock()
        plugin.execute = AsyncMock(return_value=(ActionStatus.SUCCESS, "ok"))
        rollback = MagicMock()
        rollback.track_action = MagicMock(side_effect=RuntimeError("boom"))
        executor = _make_executor(plugin, rollback=rollback)

        result = await executor.execute(
            action_type="restart_pod", target="pod-a", namespace="ns",
            params={}, k8s_client=MagicMock(), session_id="sess-1",
        )
        # Execution still succeeds
        assert result.success is True


# ── Policy override tests ─────────────────────────────────────


class TestExecutorPolicyOverrides:
    """Tests for per-action policy overrides."""

    @pytest.mark.asyncio
    async def test_override_policy_used(self):
        call_count = 0

        async def always_fail(*args, **kwargs):
            nonlocal call_count
            call_count += 1
            return ActionStatus.FAILED, "fail"

        plugin = MagicMock()
        plugin.execute = AsyncMock(side_effect=always_fail)

        override = ExecutionPolicy(
            timeout_s=5.0,
            retry=RetryPolicy(max_attempts=5, base_delay_s=0.01, jitter=False),
        )
        executor = HealingExecutor(
            action_registry={"restart_pod": plugin},
            default_policy=ExecutionPolicy(timeout_s=5.0, retry=RetryPolicy(max_attempts=1)),
            policy_overrides={"restart_pod": override},
        )

        result = await executor.execute(
            action_type="restart_pod", target="pod-a", namespace="ns",
            params={}, k8s_client=MagicMock(),
        )
        assert len(result.attempts) == 5  # Used override (5), not default (1)
