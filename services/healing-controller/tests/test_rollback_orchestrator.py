"""Tests for the RollbackOrchestrator — dependency-aware rollback chains."""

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
from src.rollback import (
    ActionRecord,
    RollbackOrchestrator,
    RollbackPlan,
    RollbackResult,
    RollbackState,
    RollbackStrategy,
)


# ── Tracking Tests ───────────────────────────────────────────


class TestRollbackTracking:
    """Tests for action tracking in the rollback orchestrator."""

    def setup_method(self):
        self.orch = RollbackOrchestrator()

    def test_track_action_creates_record(self):
        record = self.orch.track_action(
            session_id="s1",
            action_type="restart_pod",
            target="web-pod",
            namespace="production",
            params={"grace_period": 30},
        )
        assert record.action_type == "restart_pod"
        assert record.target == "web-pod"
        assert record.rollback_state == RollbackState.PENDING

    def test_multiple_actions_tracked(self):
        self.orch.track_action("s1", "restart_pod", "pod-a", "ns")
        self.orch.track_action("s1", "scale_up", "hpa-a", "ns")
        actions = self.orch.get_session_actions("s1")
        assert len(actions) == 2

    def test_sessions_isolated(self):
        self.orch.track_action("s1", "restart_pod", "pod-a", "ns")
        self.orch.track_action("s2", "scale_up", "hpa-b", "ns")
        assert len(self.orch.get_session_actions("s1")) == 1
        assert len(self.orch.get_session_actions("s2")) == 1

    def test_clear_session(self):
        self.orch.track_action("s1", "restart_pod", "pod-a", "ns")
        self.orch.clear_session("s1")
        assert len(self.orch.get_session_actions("s1")) == 0

    def test_clear_nonexistent_session_is_safe(self):
        self.orch.clear_session("ghost")  # Should not raise

    def test_track_with_dependencies(self):
        r1 = self.orch.track_action("s1", "restart_pod", "pod-a", "ns")
        r2 = self.orch.track_action(
            "s1", "scale_up", "hpa-a", "ns",
            depends_on=[r1.record_id],
        )
        assert r2.depends_on == [r1.record_id]


# ── Plan Generation Tests ────────────────────────────────────


class TestRollbackPlanGeneration:
    """Tests for rollback plan creation."""

    def setup_method(self):
        self.orch = RollbackOrchestrator(strategy=RollbackStrategy.FULL)

    def test_full_plan_includes_all_actions(self):
        self.orch.track_action("s1", "restart_pod", "pod-a", "ns")
        self.orch.track_action("s1", "scale_up", "hpa-a", "ns")
        plan = self.orch.create_plan("s1")
        assert len(plan.actions) == 2
        assert plan.strategy == RollbackStrategy.FULL

    def test_empty_session_produces_empty_plan(self):
        plan = self.orch.create_plan("empty-session")
        assert len(plan.actions) == 0

    def test_none_strategy_produces_empty_plan(self):
        orch = RollbackOrchestrator(strategy=RollbackStrategy.NONE)
        orch.track_action("s1", "restart_pod", "pod-a", "ns")
        plan = orch.create_plan("s1")
        assert len(plan.actions) == 0
        assert plan.strategy == RollbackStrategy.NONE

    def test_partial_strategy_resolves_chain(self):
        orch = RollbackOrchestrator(strategy=RollbackStrategy.PARTIAL)
        r1 = orch.track_action("s1", "restart_pod", "pod-a", "ns")
        r2 = orch.track_action("s1", "scale_up", "hpa-a", "ns", depends_on=[r1.record_id])
        r3 = orch.track_action("s1", "drain_node", "node-x", "ns")  # independent

        plan = orch.create_plan("s1", failed_record_id=r2.record_id)
        # Chain: r2 depends on r1, so both in chain. r3 excluded.
        record_ids = {a.record_id for a in plan.actions}
        assert r1.record_id in record_ids
        assert r2.record_id in record_ids
        assert r3.record_id not in record_ids

    def test_ordered_actions_in_reverse(self):
        self.orch.track_action("s1", "restart_pod", "pod-a", "ns")
        self.orch.track_action("s1", "scale_up", "hpa-a", "ns")
        plan = self.orch.create_plan("s1")
        ordered = plan.ordered_actions
        # Last tracked should be first in rollback order
        assert ordered[0].action_type == "scale_up"
        assert ordered[1].action_type == "restart_pod"


# ── Rollback Execution Tests ─────────────────────────────────


class TestRollbackExecution:
    """Tests for rollback execution."""

    def setup_method(self):
        self.orch = RollbackOrchestrator()

    @pytest.mark.asyncio
    @patch("src.rollback.get_action_plugin")
    async def test_successful_rollback(self, mock_get_plugin):
        """All actions rolled back successfully."""
        mock_plugin = MagicMock()
        mock_plugin.rollback = AsyncMock(return_value=(ActionStatus.ROLLED_BACK, "Done"))
        mock_get_plugin.return_value = mock_plugin

        self.orch.track_action("s1", ActionType.RESTART_POD.value, "pod-a", "ns")
        self.orch.track_action("s1", ActionType.SCALE_UP.value, "hpa-a", "ns")
        plan = self.orch.create_plan("s1")

        result = await self.orch.execute_rollback(plan, k8s_client=MagicMock())
        assert result.rolled_back == 2
        assert result.failed == 0
        assert result.success is True

    @pytest.mark.asyncio
    @patch("src.rollback.get_action_plugin")
    async def test_rollback_with_failure(self, mock_get_plugin):
        """One action fails to roll back."""
        call_count = 0

        async def side_effect(target, namespace, params, k8s_client):
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                return ActionStatus.FAILED, "Could not rollback"
            return ActionStatus.ROLLED_BACK, "OK"

        mock_plugin = MagicMock()
        mock_plugin.rollback = AsyncMock(side_effect=side_effect)
        mock_get_plugin.return_value = mock_plugin

        self.orch.track_action("s1", ActionType.RESTART_POD.value, "pod-a", "ns")
        self.orch.track_action("s1", ActionType.SCALE_UP.value, "hpa-a", "ns")
        plan = self.orch.create_plan("s1")

        result = await self.orch.execute_rollback(plan, k8s_client=MagicMock())
        assert result.failed == 1
        assert result.rolled_back == 1
        assert result.success is False

    @pytest.mark.asyncio
    async def test_rollback_unknown_action_type_skipped(self):
        """Unknown action types should be skipped."""
        self.orch.track_action("s1", "unknown_type_xyz", "target", "ns")
        plan = self.orch.create_plan("s1")
        result = await self.orch.execute_rollback(plan)
        assert result.skipped == 1
        assert result.rolled_back == 0

    @pytest.mark.asyncio
    async def test_rollback_none_strategy_skips_all(self):
        orch = RollbackOrchestrator(strategy=RollbackStrategy.NONE)
        orch.track_action("s1", ActionType.RESTART_POD.value, "pod-a", "ns")
        plan = orch.create_plan("s1")
        result = await orch.execute_rollback(plan)
        assert result.skipped == 0  # plan has 0 actions
        assert result.rolled_back == 0

    @pytest.mark.asyncio
    @patch("src.rollback.get_action_plugin")
    async def test_rollback_exception_handled(self, mock_get_plugin):
        """Plugin rollback raising an exception is caught and counted as failed."""
        mock_plugin = MagicMock()
        mock_plugin.rollback = AsyncMock(side_effect=RuntimeError("K8s timeout"))
        mock_get_plugin.return_value = mock_plugin

        self.orch.track_action("s1", ActionType.RESTART_POD.value, "pod-a", "ns")
        plan = self.orch.create_plan("s1")

        result = await self.orch.execute_rollback(plan, k8s_client=MagicMock())
        assert result.failed == 1
        assert result.rolled_back == 0


# ── Stats & History Tests ─────────────────────────────────────


class TestRollbackStatsAndHistory:
    """Tests for rollback history and statistics."""

    def setup_method(self):
        self.orch = RollbackOrchestrator()

    @pytest.mark.asyncio
    @patch("src.rollback.get_action_plugin")
    async def test_stats_updated_after_rollback(self, mock_get_plugin):
        mock_plugin = MagicMock()
        mock_plugin.rollback = AsyncMock(return_value=(ActionStatus.ROLLED_BACK, "OK"))
        mock_get_plugin.return_value = mock_plugin

        self.orch.track_action("s1", ActionType.RESTART_POD.value, "pod-a", "ns")
        plan = self.orch.create_plan("s1")
        await self.orch.execute_rollback(plan, k8s_client=MagicMock())

        stats = self.orch.stats
        assert stats["total_rollbacks"] == 1
        assert stats["successful"] == 1

    @pytest.mark.asyncio
    @patch("src.rollback.get_action_plugin")
    async def test_recent_rollbacks_populated(self, mock_get_plugin):
        mock_plugin = MagicMock()
        mock_plugin.rollback = AsyncMock(return_value=(ActionStatus.ROLLED_BACK, "OK"))
        mock_get_plugin.return_value = mock_plugin

        self.orch.track_action("s1", ActionType.RESTART_POD.value, "pod-a", "ns")
        plan = self.orch.create_plan("s1")
        await self.orch.execute_rollback(plan, k8s_client=MagicMock())

        recents = self.orch.recent_rollbacks
        assert len(recents) == 1
        assert recents[0]["success"] is True

    def test_strategy_property(self):
        assert self.orch.strategy == RollbackStrategy.FULL
        self.orch.strategy = RollbackStrategy.PARTIAL
        assert self.orch.strategy == RollbackStrategy.PARTIAL
