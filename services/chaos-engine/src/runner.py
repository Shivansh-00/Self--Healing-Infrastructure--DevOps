"""Chaos Experiment Runner — applies Chaos Mesh CRs and monitors lifecycle."""

from __future__ import annotations

import asyncio
import time
from datetime import datetime, timezone
from typing import Any
from uuid import UUID

import yaml
from prometheus_client import Counter, Gauge, Histogram

from shared.logging import get_logger

from .config import settings
from .experiments import ExperimentRegistry
from .schemas import (
    ExperimentDefinition,
    ExperimentResult,
    ExperimentRun,
    ExperimentStatus,
    ResilienceScore,
    SteadyStateResult,
)
from .steady_state import SteadyStateEngine

logger = get_logger(__name__)

# ── Metrics ──────────────────────────────────────────────────

EXPERIMENTS_STARTED = Counter(
    "chaos_experiments_started_total", "Total experiments started", ["type"],
)
EXPERIMENTS_COMPLETED = Counter(
    "chaos_experiments_completed_total", "Total experiments completed", ["type", "status"],
)
EXPERIMENT_DURATION = Histogram(
    "chaos_experiment_duration_seconds", "Experiment duration",
    ["type"], buckets=[30, 60, 120, 300, 600],
)
ACTIVE_EXPERIMENTS = Gauge(
    "chaos_active_experiments", "Currently active experiments",
)

# ── Chaos Mesh API mapping ───────────────────────────────────

_CHAOS_API_GROUP = "chaos-mesh.org"
_CHAOS_API_VERSION = "v1alpha1"

_KIND_PLURAL_MAP: dict[str, str] = {
    "PodChaos": "podchaos",
    "NetworkChaos": "networkchaos",
    "StressChaos": "stresschaos",
    "DNSChaos": "dnschaos",
    "HTTPChaos": "httpchaos",
    "Workflow": "workflows",
}


def _parse_duration(duration_str: str) -> int:
    """Parse Chaos Mesh duration string (e.g., '60s', '2m') to seconds."""
    s = duration_str.strip()
    if s.endswith("m"):
        return int(s[:-1]) * 60
    if s.endswith("s"):
        return int(s[:-1])
    if s.endswith("h"):
        return int(s[:-1]) * 3600
    return int(s)


# ── Runner ───────────────────────────────────────────────────

class ExperimentRunner:
    """Applies chaos experiment CRs to the cluster and monitors their lifecycle."""

    def __init__(
        self,
        registry: ExperimentRegistry,
        steady_state: SteadyStateEngine,
    ) -> None:
        self._registry = registry
        self._steady_state = steady_state
        self._active_runs: dict[UUID, ExperimentRun] = {}
        self._results: list[ExperimentResult] = []
        self._k8s_api: Any = None
        self._semaphore = asyncio.Semaphore(settings.max_concurrent_experiments)

    async def start(self) -> None:
        """Initialize Kubernetes client."""
        try:
            from kubernetes_asyncio import client as k8s_client, config as k8s_config

            if settings.kube_in_cluster:
                k8s_config.load_incluster_config()
            else:
                await k8s_config.load_kube_config()
            self._k8s_api = k8s_client.CustomObjectsApi()
            logger.info("experiment_runner_started")
        except Exception as exc:
            logger.error("k8s_client_init_error", error=str(exc))

    async def stop(self) -> None:
        """Clean up — abort all running experiments."""
        for run_id in list(self._active_runs):
            await self.abort(run_id)
        logger.info("experiment_runner_stopped")

    async def run_experiment(
        self,
        experiment_name: str,
        overrides: dict[str, Any] | None = None,
    ) -> ExperimentResult:
        """Execute a chaos experiment end-to-end."""
        definition = self._registry.get(experiment_name)
        if definition is None:
            raise ValueError(f"Unknown experiment: {experiment_name}")

        async with self._semaphore:
            return await self._execute(definition, overrides or {})

    async def _execute(
        self,
        definition: ExperimentDefinition,
        overrides: dict[str, Any],
    ) -> ExperimentResult:
        """Full experiment lifecycle: pre-check → inject → monitor → post-check → score."""
        run = ExperimentRun(
            experiment_name=definition.name,
            experiment_type=definition.experiment_type,
        )
        self._active_runs[run.run_id] = run
        ACTIVE_EXPERIMENTS.inc()
        EXPERIMENTS_STARTED.labels(type=definition.experiment_type.value).inc()
        timeline: list[dict[str, Any]] = []
        start_time = time.monotonic()

        try:
            # ── Phase 1: Pre-chaos steady state check ────────
            run.status = ExperimentStatus.RUNNING
            run.started_at = datetime.now(timezone.utc)
            timeline.append({"event": "started", "time": run.started_at.isoformat()})

            logger.info(
                "experiment_starting",
                name=definition.name,
                type=definition.experiment_type.value,
                run_id=str(run.run_id),
            )

            hypothesis = definition.steady_state
            pre_check = await self._steady_state.check(hypothesis)
            run.pre_check = pre_check
            timeline.append({
                "event": "pre_check",
                "result": pre_check.overall.value,
                "time": datetime.now(timezone.utc).isoformat(),
            })

            if pre_check.overall == SteadyStateResult.FAILED:
                logger.warning(
                    "pre_check_failed",
                    experiment=definition.name,
                    reason="System not in steady state before experiment",
                )
                if definition.rollback_on_failure:
                    run.status = ExperimentStatus.ABORTED
                    run.error = "Pre-check failed: system not in steady state"
                    run.completed_at = datetime.now(timezone.utc)
                    timeline.append({
                        "event": "aborted_pre_check",
                        "time": run.completed_at.isoformat(),
                    })
                    return self._finalize(run, timeline, start_time)

            # ── Phase 2: Inject chaos ────────────────────────
            resource_name = await self._apply_chaos(definition, overrides)
            run.chaos_resource_name = resource_name
            run.chaos_resource_namespace = settings.chaos_namespace
            timeline.append({
                "event": "chaos_injected",
                "resource": resource_name,
                "time": datetime.now(timezone.utc).isoformat(),
            })

            logger.info(
                "chaos_injected",
                experiment=definition.name,
                resource=resource_name,
            )

            # ── Phase 3: Monitor during chaos ────────────────
            duration_seconds = _parse_duration(
                overrides.get("duration", definition.duration)
            )
            check_interval = max(duration_seconds / 4, 10.0)
            elapsed = 0.0

            while elapsed < duration_seconds:
                wait = min(check_interval, duration_seconds - elapsed)
                await asyncio.sleep(wait)
                elapsed += wait

                mid_check = await self._steady_state.check(hypothesis)
                run.mid_checks.append(mid_check)
                timeline.append({
                    "event": "mid_check",
                    "result": mid_check.overall.value,
                    "elapsed_seconds": elapsed,
                    "time": datetime.now(timezone.utc).isoformat(),
                })

            # ── Phase 4: Wait for chaos to expire / delete ───
            await self._cleanup_chaos(
                resource_name, definition, settings.chaos_namespace,
            )
            timeline.append({
                "event": "chaos_cleaned_up",
                "time": datetime.now(timezone.utc).isoformat(),
            })

            # ── Phase 5: Recovery wait ───────────────────────
            logger.info(
                "waiting_for_recovery",
                experiment=definition.name,
                wait_seconds=settings.recovery_wait_seconds,
            )
            await asyncio.sleep(settings.recovery_wait_seconds)
            timeline.append({
                "event": "recovery_wait_complete",
                "time": datetime.now(timezone.utc).isoformat(),
            })

            # ── Phase 6: Post-chaos steady state check ───────
            post_check = await self._steady_state.wait_for_steady_state(
                hypothesis,
                timeout_seconds=settings.steady_state_timeout_seconds * 2,
            )
            run.post_check = post_check
            timeline.append({
                "event": "post_check",
                "result": post_check.overall.value,
                "time": datetime.now(timezone.utc).isoformat(),
            })

            run.status = ExperimentStatus.COMPLETED
            run.completed_at = datetime.now(timezone.utc)
            timeline.append({"event": "completed", "time": run.completed_at.isoformat()})

        except asyncio.CancelledError:
            run.status = ExperimentStatus.ABORTED
            run.error = "Cancelled"
            run.completed_at = datetime.now(timezone.utc)
            timeline.append({"event": "cancelled", "time": run.completed_at.isoformat()})

        except Exception as exc:
            run.status = ExperimentStatus.FAILED
            run.error = str(exc)
            run.completed_at = datetime.now(timezone.utc)
            timeline.append({
                "event": "error",
                "error": str(exc),
                "time": run.completed_at.isoformat(),
            })
            logger.error(
                "experiment_failed",
                experiment=definition.name,
                error=str(exc),
            )

        finally:
            ACTIVE_EXPERIMENTS.dec()

        return self._finalize(run, timeline, start_time)

    async def _apply_chaos(
        self,
        definition: ExperimentDefinition,
        overrides: dict[str, Any],
    ) -> str:
        """Apply the Chaos Mesh CR to the cluster. Returns resource name."""
        manifest_yaml = self._registry.get_manifest(definition.name)
        if not manifest_yaml:
            raise ValueError(f"No manifest found for experiment: {definition.name}")

        manifest = yaml.safe_load(manifest_yaml)
        kind = manifest.get("kind", "")
        plural = _KIND_PLURAL_MAP.get(kind)
        if not plural:
            raise ValueError(f"Unsupported chaos kind: {kind}")

        # Apply overrides
        if "duration" in overrides:
            manifest.setdefault("spec", {})["duration"] = overrides["duration"]

        namespace = manifest.get("metadata", {}).get("namespace", settings.chaos_namespace)

        if self._k8s_api is None:
            logger.warning("k8s_api_not_initialized", action="simulating_apply")
            return manifest.get("metadata", {}).get("name", "simulated")

        await self._k8s_api.create_namespaced_custom_object(
            group=_CHAOS_API_GROUP,
            version=_CHAOS_API_VERSION,
            namespace=namespace,
            plural=plural,
            body=manifest,
        )

        return manifest["metadata"]["name"]

    async def _cleanup_chaos(
        self,
        resource_name: str,
        definition: ExperimentDefinition,
        namespace: str,
    ) -> None:
        """Delete the chaos resource to stop the experiment."""
        manifest_yaml = self._registry.get_manifest(definition.name)
        if not manifest_yaml:
            return

        manifest = yaml.safe_load(manifest_yaml)
        kind = manifest.get("kind", "")
        plural = _KIND_PLURAL_MAP.get(kind)
        if not plural or self._k8s_api is None:
            return

        try:
            await self._k8s_api.delete_namespaced_custom_object(
                group=_CHAOS_API_GROUP,
                version=_CHAOS_API_VERSION,
                namespace=namespace,
                plural=plural,
                name=resource_name,
            )
            logger.info("chaos_resource_deleted", name=resource_name)
        except Exception as exc:
            logger.warning(
                "chaos_cleanup_error",
                name=resource_name,
                error=str(exc),
            )

    def _finalize(
        self,
        run: ExperimentRun,
        timeline: list[dict[str, Any]],
        start_time: float,
    ) -> ExperimentResult:
        """Build the final ExperimentResult and compute initial score."""
        elapsed = time.monotonic() - start_time

        EXPERIMENTS_COMPLETED.labels(
            type=run.experiment_type.value,
            status=run.status.value,
        ).inc()
        EXPERIMENT_DURATION.labels(type=run.experiment_type.value).observe(elapsed)

        run.metrics["total_duration_seconds"] = round(elapsed, 2)
        run.metrics["mid_checks_count"] = len(run.mid_checks)
        run.metrics["mid_checks_passed"] = sum(
            1 for mc in run.mid_checks if mc.overall == SteadyStateResult.PASSED
        )

        result = ExperimentResult(
            run=run,
            score=ResilienceScore(),  # Scoring done by reporter
            timeline=timeline,
        )

        self._results.append(result)
        self._active_runs.pop(run.run_id, None)

        logger.info(
            "experiment_finalized",
            name=run.experiment_name,
            status=run.status.value,
            duration=round(elapsed, 2),
        )

        return result

    async def abort(self, run_id: UUID) -> bool:
        """Abort a running experiment."""
        run = self._active_runs.get(run_id)
        if run is None:
            return False

        if run.chaos_resource_name:
            definition = self._registry.get(run.experiment_name)
            if definition:
                await self._cleanup_chaos(
                    run.chaos_resource_name,
                    definition,
                    run.chaos_resource_namespace or settings.chaos_namespace,
                )

        run.status = ExperimentStatus.ABORTED
        run.completed_at = datetime.now(timezone.utc)
        self._active_runs.pop(run_id, None)
        logger.info("experiment_aborted", run_id=str(run_id))
        return True

    def get_active_runs(self) -> list[ExperimentRun]:
        return list(self._active_runs.values())

    def get_results(self, limit: int = 50) -> list[ExperimentResult]:
        return self._results[-limit:]

    def get_result(self, run_id: UUID) -> ExperimentResult | None:
        for r in self._results:
            if r.run.run_id == run_id:
                return r
        return None
