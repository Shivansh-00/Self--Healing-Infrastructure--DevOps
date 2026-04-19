"""GameDay Orchestrator — runs multi-experiment chaos scenarios."""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from typing import Any
from uuid import UUID

from prometheus_client import Counter, Gauge, Histogram

from shared.logging import get_logger

from .config import settings
from .runner import ExperimentRunner
from .schemas import (
    ExperimentResult,
    ExperimentStatus,
    GameDayExperiment,
    GameDayPlan,
    GameDayRun,
    GameDayStatus,
    ResilienceScore,
    SteadyStateResult,
)
from .steady_state import SteadyStateEngine

logger = get_logger(__name__)

# ── Metrics ──────────────────────────────────────────────────

GAMEDAY_STARTED = Counter("chaos_gameday_started_total", "GameDays started")
GAMEDAY_COMPLETED = Counter(
    "chaos_gameday_completed_total", "GameDays completed", ["status"],
)
GAMEDAY_DURATION = Histogram(
    "chaos_gameday_duration_seconds", "GameDay total duration",
    buckets=[300, 600, 1800, 3600],
)
ACTIVE_GAMEDAYS = Gauge("chaos_active_gamedays", "Currently active GameDays")


# ── Built-in GameDay Plans ───────────────────────────────────

BUILTIN_PLANS: dict[str, GameDayPlan] = {
    "basic-resilience": GameDayPlan(
        name="basic-resilience",
        description="Basic resilience test: pod kill, network delay, CPU stress",
        experiments=[
            GameDayExperiment(
                experiment_name="pod-kill-random",
                delay_before_seconds=0,
            ),
            GameDayExperiment(
                experiment_name="network-delay-inter-service",
                delay_before_seconds=30,
            ),
            GameDayExperiment(
                experiment_name="cpu-stress-metrics-collector",
                delay_before_seconds=30,
            ),
        ],
        tags={"tier": "basic"},
    ),
    "network-resilience": GameDayPlan(
        name="network-resilience",
        description="Network-focused resilience: delay, partition, loss, DNS",
        experiments=[
            GameDayExperiment(
                experiment_name="network-delay-inter-service",
                delay_before_seconds=0,
            ),
            GameDayExperiment(
                experiment_name="network-delay-high-latency",
                delay_before_seconds=30,
            ),
            GameDayExperiment(
                experiment_name="network-partition-detector",
                delay_before_seconds=30,
                abort_gameday_on_failure=True,
            ),
            GameDayExperiment(
                experiment_name="dns-error-inter-service",
                delay_before_seconds=30,
            ),
        ],
        tags={"tier": "advanced", "focus": "network"},
    ),
    "full-chaos": GameDayPlan(
        name="full-chaos",
        description="Comprehensive chaos: all experiment types in sequence",
        experiments=[
            GameDayExperiment(
                experiment_name="pod-kill-api-gateway",
                delay_before_seconds=0,
            ),
            GameDayExperiment(
                experiment_name="network-delay-high-latency",
                delay_before_seconds=30,
            ),
            GameDayExperiment(
                experiment_name="cpu-stress-metrics-collector",
                delay_before_seconds=30,
            ),
            GameDayExperiment(
                experiment_name="memory-stress-anomaly-detector",
                delay_before_seconds=30,
            ),
            GameDayExperiment(
                experiment_name="http-500-api-gateway",
                delay_before_seconds=30,
            ),
            GameDayExperiment(
                experiment_name="dns-error-inter-service",
                delay_before_seconds=30,
                abort_gameday_on_failure=True,
            ),
        ],
        abort_on_steady_state_failure=True,
        tags={"tier": "gameday"},
    ),
}


# ── Orchestrator ─────────────────────────────────────────────

class GameDayOrchestrator:
    """Orchestrates multi-experiment GameDay sessions."""

    def __init__(
        self,
        runner: ExperimentRunner,
        steady_state: SteadyStateEngine,
    ) -> None:
        self._runner = runner
        self._steady_state = steady_state
        self._plans: dict[str, GameDayPlan] = dict(BUILTIN_PLANS)
        self._active_runs: dict[UUID, GameDayRun] = {}
        self._completed_runs: list[GameDayRun] = []
        self._cancel_events: dict[UUID, asyncio.Event] = {}

    def register_plan(self, plan: GameDayPlan) -> None:
        self._plans[plan.name] = plan

    def get_plan(self, name: str) -> GameDayPlan | None:
        return self._plans.get(name)

    def list_plans(self) -> list[GameDayPlan]:
        return list(self._plans.values())

    async def run_gameday(
        self,
        plan_name: str,
        overrides: dict[str, Any] | None = None,
    ) -> GameDayRun:
        """Execute a GameDay plan — sequentially or in parallel."""
        plan = self._plans.get(plan_name)
        if plan is None:
            raise ValueError(f"Unknown GameDay plan: {plan_name}")

        gd_run = GameDayRun(plan_name=plan_name)
        cancel_event = asyncio.Event()
        self._active_runs[gd_run.gameday_id] = gd_run
        self._cancel_events[gd_run.gameday_id] = cancel_event

        GAMEDAY_STARTED.inc()
        ACTIVE_GAMEDAYS.inc()

        gd_run.status = GameDayStatus.RUNNING
        gd_run.started_at = datetime.now(timezone.utc)

        logger.info(
            "gameday_started",
            plan=plan_name,
            gameday_id=str(gd_run.gameday_id),
            experiments=len(plan.experiments),
            parallel=plan.parallel,
        )

        try:
            if plan.parallel:
                await self._run_parallel(gd_run, plan, cancel_event, overrides or {})
            else:
                await self._run_sequential(gd_run, plan, cancel_event, overrides or {})

            if gd_run.status == GameDayStatus.RUNNING:
                gd_run.status = GameDayStatus.COMPLETED

        except asyncio.CancelledError:
            gd_run.status = GameDayStatus.ABORTED
            gd_run.error = "Cancelled"

        except Exception as exc:
            gd_run.status = GameDayStatus.FAILED
            gd_run.error = str(exc)
            logger.error("gameday_failed", plan=plan_name, error=str(exc))

        finally:
            gd_run.completed_at = datetime.now(timezone.utc)
            ACTIVE_GAMEDAYS.dec()
            GAMEDAY_COMPLETED.labels(status=gd_run.status.value).inc()
            if gd_run.started_at:
                duration = (gd_run.completed_at - gd_run.started_at).total_seconds()
                GAMEDAY_DURATION.observe(duration)

            self._active_runs.pop(gd_run.gameday_id, None)
            self._cancel_events.pop(gd_run.gameday_id, None)
            self._completed_runs.append(gd_run)

        # Compute aggregate score
        gd_run.aggregate_score = self._compute_aggregate_score(gd_run)

        logger.info(
            "gameday_completed",
            plan=plan_name,
            status=gd_run.status.value,
            experiments_run=len(gd_run.experiment_results),
            aggregate_score=gd_run.aggregate_score.overall_score
            if gd_run.aggregate_score else 0,
        )

        return gd_run

    async def _run_sequential(
        self,
        gd_run: GameDayRun,
        plan: GameDayPlan,
        cancel_event: asyncio.Event,
        overrides: dict[str, Any],
    ) -> None:
        """Execute experiments one after another."""
        for gd_exp in plan.experiments:
            if cancel_event.is_set():
                gd_run.status = GameDayStatus.ABORTED
                gd_run.error = "Aborted by user"
                break

            # Pre-experiment delay
            if gd_exp.delay_before_seconds > 0:
                logger.info(
                    "gameday_delay",
                    seconds=gd_exp.delay_before_seconds,
                    next_experiment=gd_exp.experiment_name,
                )
                await asyncio.sleep(gd_exp.delay_before_seconds)

            # Pre-experiment steady state check
            if plan.abort_on_steady_state_failure:
                ss_result = await self._steady_state.check()
                if ss_result.overall == SteadyStateResult.FAILED:
                    logger.warning(
                        "gameday_abort_steady_state",
                        experiment=gd_exp.experiment_name,
                    )
                    gd_run.status = GameDayStatus.ABORTED
                    gd_run.error = (
                        f"Steady state failed before {gd_exp.experiment_name}"
                    )
                    break

            # Run experiment
            try:
                result = await self._runner.run_experiment(
                    gd_exp.experiment_name, overrides,
                )
                gd_run.experiment_results.append(result)

                # Check if we should abort
                if (
                    gd_exp.abort_gameday_on_failure
                    and result.run.status != ExperimentStatus.COMPLETED
                ):
                    gd_run.status = GameDayStatus.ABORTED
                    gd_run.error = (
                        f"Experiment {gd_exp.experiment_name} failed "
                        f"(status={result.run.status.value})"
                    )
                    break

            except Exception as exc:
                logger.error(
                    "gameday_experiment_error",
                    experiment=gd_exp.experiment_name,
                    error=str(exc),
                )
                if gd_exp.abort_gameday_on_failure:
                    gd_run.status = GameDayStatus.FAILED
                    gd_run.error = str(exc)
                    break

    async def _run_parallel(
        self,
        gd_run: GameDayRun,
        plan: GameDayPlan,
        cancel_event: asyncio.Event,
        overrides: dict[str, Any],
    ) -> None:
        """Execute all experiments concurrently."""

        async def _run_one(gd_exp: GameDayExperiment) -> ExperimentResult | None:
            if gd_exp.delay_before_seconds > 0:
                await asyncio.sleep(gd_exp.delay_before_seconds)
            if cancel_event.is_set():
                return None
            try:
                return await self._runner.run_experiment(
                    gd_exp.experiment_name, overrides,
                )
            except Exception as exc:
                logger.error(
                    "gameday_parallel_error",
                    experiment=gd_exp.experiment_name,
                    error=str(exc),
                )
                return None

        tasks = [_run_one(exp) for exp in plan.experiments]
        results = await asyncio.gather(*tasks, return_exceptions=True)

        for r in results:
            if isinstance(r, ExperimentResult):
                gd_run.experiment_results.append(r)
            elif isinstance(r, Exception):
                logger.error("gameday_parallel_task_error", error=str(r))

    def _compute_aggregate_score(self, gd_run: GameDayRun) -> ResilienceScore:
        """Average resilience scores across all experiment results."""
        if not gd_run.experiment_results:
            return ResilienceScore()

        scores = [r.score for r in gd_run.experiment_results]
        n = len(scores)
        avg = sum(s.overall_score for s in scores) / n if n > 0 else 0

        from .reporter import ResilienceReporter
        grade = ResilienceReporter.compute_grade(avg)

        return ResilienceScore(
            overall_score=round(avg, 2),
            grade=grade,
            recommendations=[
                f"Aggregate of {n} experiments",
                f"Passed: {sum(1 for r in gd_run.experiment_results if r.run.status == ExperimentStatus.COMPLETED)}/{n}",
            ],
        )

    async def abort_gameday(self, gameday_id: UUID) -> bool:
        """Signal a running GameDay to abort."""
        cancel_event = self._cancel_events.get(gameday_id)
        if cancel_event is None:
            return False
        cancel_event.set()
        logger.info("gameday_abort_signaled", gameday_id=str(gameday_id))
        return True

    def get_active_runs(self) -> list[GameDayRun]:
        return list(self._active_runs.values())

    def get_completed_runs(self, limit: int = 20) -> list[GameDayRun]:
        return self._completed_runs[-limit:]

    def get_run(self, gameday_id: UUID) -> GameDayRun | None:
        if gameday_id in self._active_runs:
            return self._active_runs[gameday_id]
        for run in self._completed_runs:
            if run.gameday_id == gameday_id:
                return run
        return None
