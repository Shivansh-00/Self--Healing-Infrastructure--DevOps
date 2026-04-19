"""Tests for the GameDayOrchestrator."""

from __future__ import annotations

import os
import sys
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

import pytest

_service_root = str(Path(__file__).resolve().parent.parent)
_project_root = str(Path(__file__).resolve().parent.parent.parent.parent)
for p in [_service_root, _project_root]:
    if p not in sys.path:
        sys.path.insert(0, p)

os.environ.setdefault("DATABASE_URL", "postgresql+asyncpg://test:test@localhost/test")
os.environ.setdefault("REDIS_HOST", "localhost")


class TestGameDayOrchestrator:
    """Tests for multi-experiment GameDay orchestration."""

    def _make_orchestrator(self):
        from src.gameday import GameDayOrchestrator
        from src.runner import ExperimentRunner
        from src.steady_state import SteadyStateEngine

        runner = MagicMock(spec=ExperimentRunner)
        steady_state = MagicMock(spec=SteadyStateEngine)
        return GameDayOrchestrator(runner=runner, steady_state=steady_state)

    def test_builtin_plans_exist(self):
        orchestrator = self._make_orchestrator()
        plans = orchestrator.list_plans()

        plan_names = [p.name for p in plans]
        assert "basic-resilience" in plan_names
        assert "network-resilience" in plan_names
        assert "full-chaos" in plan_names

    def test_get_plan(self):
        orchestrator = self._make_orchestrator()

        plan = orchestrator.get_plan("basic-resilience")
        assert plan is not None
        assert len(plan.experiments) == 3

    def test_get_nonexistent_plan_returns_none(self):
        orchestrator = self._make_orchestrator()
        assert orchestrator.get_plan("nonexistent") is None

    def test_basic_resilience_plan_composition(self):
        orchestrator = self._make_orchestrator()
        plan = orchestrator.get_plan("basic-resilience")

        experiment_names = [e.experiment_name for e in plan.experiments]
        assert "pod-kill-random" in experiment_names
        assert "network-delay-inter-service" in experiment_names
        assert "cpu-stress-metrics-collector" in experiment_names

    def test_full_chaos_plan_has_six_experiments(self):
        orchestrator = self._make_orchestrator()
        plan = orchestrator.get_plan("full-chaos")
        assert len(plan.experiments) == 6

    @pytest.mark.asyncio
    async def test_run_gameday_sequential(self):
        from src.schemas import (
            ChaosExperimentType,
            ExperimentDefinition,
            ExperimentResult,
            ExperimentRun,
            ExperimentStatus,
            GameDayPlan,
            GameDayExperiment,
            GameDayStatus,
            ResilienceScore,
            SteadyStateCheckResult,
            SteadyStateResult,
        )

        orchestrator = self._make_orchestrator()

        # Mock steady-state to pass
        orchestrator._steady_state.check = AsyncMock(
            return_value=SteadyStateCheckResult(
                hypothesis="test",
                overall=SteadyStateResult.PASSED,
                probe_results=[],
            ),
        )

        # Mock runner to return a result
        mock_result = ExperimentResult(
            run=ExperimentRun(
                experiment_name="test-exp",
                experiment_type=ChaosExperimentType.POD_KILL,
                status=ExperimentStatus.COMPLETED,
            ),
            score=ResilienceScore(overall_score=80.0),
        )
        orchestrator._runner.run = AsyncMock(return_value=mock_result)
        orchestrator._runner._registry = MagicMock()
        orchestrator._runner._registry.get = MagicMock(
            return_value=ExperimentDefinition(
                name="test-exp",
                experiment_type=ChaosExperimentType.POD_KILL,
            ),
        )

        plan = GameDayPlan(
            name="test-plan",
            experiments=[
                GameDayExperiment(experiment_name="test-exp", delay_before_seconds=0),
            ],
            parallel=False,
        )

        gd_run = await orchestrator.run_gameday(plan)

        assert gd_run.status == GameDayStatus.COMPLETED
        assert len(gd_run.experiment_results) == 1

    @pytest.mark.asyncio
    async def test_run_gameday_aborts_on_steady_state_failure(self):
        from src.schemas import (
            GameDayPlan,
            GameDayExperiment,
            GameDayStatus,
            SteadyStateCheckResult,
            SteadyStateResult,
        )

        orchestrator = self._make_orchestrator()

        # Steady-state check fails
        orchestrator._steady_state.check = AsyncMock(
            return_value=SteadyStateCheckResult(
                hypothesis="test",
                overall=SteadyStateResult.FAILED,
                probe_results=[],
            ),
        )

        plan = GameDayPlan(
            name="test-abort",
            experiments=[
                GameDayExperiment(
                    experiment_name="test-exp",
                    delay_before_seconds=0,
                    abort_gameday_on_failure=True,
                ),
            ],
            parallel=False,
            abort_on_steady_state_failure=True,
        )

        gd_run = await orchestrator.run_gameday(plan)

        assert gd_run.status in (GameDayStatus.ABORTED, GameDayStatus.FAILED)


class TestResilienceGrading:
    """Tests for the static grade computation used by GameDay aggregation."""

    def test_compute_grade_thresholds(self):
        from src.reporter import ResilienceReporter
        from src.schemas import ResilienceGrade

        assert ResilienceReporter.compute_grade(95) == ResilienceGrade.A
        assert ResilienceReporter.compute_grade(90) == ResilienceGrade.A
        assert ResilienceReporter.compute_grade(89.9) == ResilienceGrade.B
        assert ResilienceReporter.compute_grade(75) == ResilienceGrade.B
        assert ResilienceReporter.compute_grade(74.9) == ResilienceGrade.C
        assert ResilienceReporter.compute_grade(60) == ResilienceGrade.C
        assert ResilienceReporter.compute_grade(59.9) == ResilienceGrade.D
        assert ResilienceReporter.compute_grade(40) == ResilienceGrade.D
        assert ResilienceReporter.compute_grade(39.9) == ResilienceGrade.F
        assert ResilienceReporter.compute_grade(0) == ResilienceGrade.F
