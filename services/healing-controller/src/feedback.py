"""Post-action feedback loop — outcome tracking and ML retraining signals.

After every healing action the feedback loop:
    1. Waits a configurable observation window
    2. Re-checks the health of the target (via HealthVerifier)
    3. Records the verified outcome (EFFECTIVE / INEFFECTIVE / DEGRADED)
    4. Updates the HealingPolicy CRD status counters
    5. Publishes a ``healing.feedback`` Kafka event so the anomaly-detector
       can incorporate outcomes into model retraining

The component is fully async and is designed to be driven from the
main FastAPI lifespan as a background task.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Any
from uuid import uuid4

import kubernetes_asyncio as k8s

from shared.kafka_utils import publish_event
from shared.logging import get_logger
from shared.schemas import ActionStatus

from .crd import CRD_GROUP, CRD_PLURAL, CRD_VERSION
from .health_verifier import HealthVerifier

logger = get_logger(__name__)


# ---------------------------------------------------------------------------
# Types
# ---------------------------------------------------------------------------

class FeedbackOutcome(str, Enum):
    """Possible verified outcomes after a healing action."""
    EFFECTIVE = "effective"
    INEFFECTIVE = "ineffective"
    DEGRADED = "degraded"
    PENDING = "pending"
    SKIPPED = "skipped"


@dataclass
class FeedbackRequest:
    """Queued item for the feedback loop to verify."""
    feedback_id: str = field(default_factory=lambda: str(uuid4()))
    action_id: str = ""
    policy_name: str = ""
    action_type: str = ""
    target: str = ""
    namespace: str = "default"
    action_status: str = ActionStatus.SUCCESS.value
    observation_window_s: int = 120
    created_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    health_checks: dict[str, Any] = field(default_factory=lambda: {
        "type": "pod_ready",
        "timeout_seconds": 60,
    })


@dataclass
class FeedbackResult:
    """Outcome of a single feedback verification."""
    feedback_id: str
    action_id: str
    policy_name: str
    target: str
    outcome: FeedbackOutcome
    health_score: float = 1.0
    details: str = ""
    verified_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))


# ---------------------------------------------------------------------------
# Feedback Loop
# ---------------------------------------------------------------------------

KAFKA_TOPIC_FEEDBACK = "healing.feedback"


class FeedbackLoop:
    """Manages post-action outcome verification.

    Parameters
    ----------
    health_verifier:
        The same HealthVerifier used by RunbookEngine.
    kafka_producer:
        aiokafka AIOKafkaProducer for publishing feedback events.
    default_observation_window_s:
        Default seconds to wait before verifying the action's effect.
    max_concurrent:
        Maximum number of concurrent verification tasks.
    """

    def __init__(
        self,
        *,
        health_verifier: HealthVerifier,
        kafka_producer: Any | None = None,
        default_observation_window_s: int = 120,
        max_concurrent: int = 10,
    ) -> None:
        self._verifier = health_verifier
        self._producer = kafka_producer
        self._default_obs_window = default_observation_window_s
        self._queue: asyncio.Queue[FeedbackRequest] = asyncio.Queue(maxsize=500)
        self._semaphore = asyncio.Semaphore(max_concurrent)
        self._results: list[FeedbackResult] = []
        self._max_results = 500
        self._running = False
        self._workers: list[asyncio.Task[None]] = []

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    async def submit(self, request: FeedbackRequest) -> str:
        """Enqueue a feedback request. Returns the feedback_id."""
        if request.observation_window_s <= 0:
            request.observation_window_s = self._default_obs_window
        await self._queue.put(request)
        logger.debug("feedback_submitted", feedback_id=request.feedback_id, target=request.target)
        return request.feedback_id

    async def start(self, num_workers: int = 3) -> None:
        """Spawn background worker tasks that drain the queue."""
        if self._running:
            return
        self._running = True
        for i in range(num_workers):
            task = asyncio.create_task(self._worker(i))
            self._workers.append(task)
        logger.info("feedback_loop_started", workers=num_workers)

    async def stop(self) -> None:
        """Gracefully stop all workers."""
        self._running = False
        for w in self._workers:
            w.cancel()
        await asyncio.gather(*self._workers, return_exceptions=True)
        self._workers.clear()
        logger.info("feedback_loop_stopped")

    @property
    def pending_count(self) -> int:
        return self._queue.qsize()

    @property
    def results(self) -> list[FeedbackResult]:
        return list(self._results)

    @property
    def stats(self) -> dict[str, Any]:
        total = len(self._results)
        effective = sum(1 for r in self._results if r.outcome == FeedbackOutcome.EFFECTIVE)
        return {
            "total_verified": total,
            "effective": effective,
            "ineffective": sum(1 for r in self._results if r.outcome == FeedbackOutcome.INEFFECTIVE),
            "degraded": sum(1 for r in self._results if r.outcome == FeedbackOutcome.DEGRADED),
            "effectiveness_rate": round(effective / total, 4) if total > 0 else 0.0,
            "pending": self._queue.qsize(),
        }

    # ------------------------------------------------------------------
    # Worker loop
    # ------------------------------------------------------------------

    async def _worker(self, worker_id: int) -> None:
        """Worker coroutine — pulls from the queue and verifies outcomes."""
        while self._running:
            try:
                request = await asyncio.wait_for(self._queue.get(), timeout=5.0)
            except asyncio.TimeoutError:
                continue
            except asyncio.CancelledError:
                break

            async with self._semaphore:
                try:
                    result = await self._verify(request)
                    self._results.append(result)

                    # Trim result buffer
                    if len(self._results) > self._max_results:
                        self._results = self._results[-self._max_results:]

                    # Publish feedback event to Kafka
                    await self._publish_feedback(result)

                    # Update CRD status counters
                    await self._update_crd_status(result)

                    logger.info(
                        "feedback_verified",
                        feedback_id=result.feedback_id,
                        outcome=result.outcome.value,
                        target=result.target,
                        health_score=result.health_score,
                    )
                except Exception as exc:
                    logger.error(
                        "feedback_verification_failed",
                        feedback_id=request.feedback_id,
                        error=str(exc),
                    )

    # ------------------------------------------------------------------
    # Verification
    # ------------------------------------------------------------------

    async def _verify(self, request: FeedbackRequest) -> FeedbackResult:
        """Wait the observation window, then check health."""

        # If the original action already failed, skip verification
        if request.action_status in (ActionStatus.FAILED.value, "failed"):
            return FeedbackResult(
                feedback_id=request.feedback_id,
                action_id=request.action_id,
                policy_name=request.policy_name,
                target=request.target,
                outcome=FeedbackOutcome.SKIPPED,
                details="Original action failed — skipping verification",
            )

        # Observation window
        await asyncio.sleep(request.observation_window_s)

        # Run health check
        try:
            async with k8s.client.ApiClient() as api:
                ok = await self._verifier.verify(
                    target=request.target,
                    namespace=request.namespace,
                    check_config=request.health_checks,
                    k8s_client=api,
                )
        except Exception as exc:
            return FeedbackResult(
                feedback_id=request.feedback_id,
                action_id=request.action_id,
                policy_name=request.policy_name,
                target=request.target,
                outcome=FeedbackOutcome.INEFFECTIVE,
                health_score=0.0,
                details=f"Health check error: {exc}",
            )

        if ok:
            return FeedbackResult(
                feedback_id=request.feedback_id,
                action_id=request.action_id,
                policy_name=request.policy_name,
                target=request.target,
                outcome=FeedbackOutcome.EFFECTIVE,
                health_score=1.0,
                details="Health check passed after action",
            )
        else:
            return FeedbackResult(
                feedback_id=request.feedback_id,
                action_id=request.action_id,
                policy_name=request.policy_name,
                target=request.target,
                outcome=FeedbackOutcome.INEFFECTIVE,
                health_score=0.0,
                details="Health check failed after observation window",
            )

    # ------------------------------------------------------------------
    # Publishing
    # ------------------------------------------------------------------

    async def _publish_feedback(self, result: FeedbackResult) -> None:
        """Publish verified outcome to Kafka for ML model retraining."""
        if self._producer is None:
            return
        event = {
            "feedback_id": result.feedback_id,
            "action_id": result.action_id,
            "policy_name": result.policy_name,
            "target": result.target,
            "outcome": result.outcome.value,
            "health_score": result.health_score,
            "details": result.details,
            "verified_at": result.verified_at.isoformat(),
        }
        try:
            await publish_event(
                self._producer,
                KAFKA_TOPIC_FEEDBACK,
                event,
                key=f"feedback:{result.target}",
            )
        except Exception as exc:
            logger.warning("feedback_publish_failed", error=str(exc))

    async def _update_crd_status(self, result: FeedbackResult) -> None:
        """Increment success/failure counters on the CRD status sub-resource."""
        if not result.policy_name:
            return
        try:
            async with k8s.client.ApiClient() as api:
                crd_api = k8s.client.CustomObjectsApi(api)
                # Read current status
                obj = await crd_api.get_namespaced_custom_object(
                    group=CRD_GROUP,
                    version=CRD_VERSION,
                    namespace="production",
                    plural=CRD_PLURAL,
                    name=result.policy_name,
                )
                status = obj.get("status", {})

                total = status.get("totalExecutions", 0) + 1
                success = status.get("successCount", 0)
                failure = status.get("failureCount", 0)

                if result.outcome == FeedbackOutcome.EFFECTIVE:
                    success += 1
                elif result.outcome in (FeedbackOutcome.INEFFECTIVE, FeedbackOutcome.DEGRADED):
                    failure += 1

                patch = {
                    "status": {
                        "totalExecutions": total,
                        "successCount": success,
                        "failureCount": failure,
                        "lastTriggered": result.verified_at.isoformat(),
                    }
                }

                await crd_api.patch_namespaced_custom_object_status(
                    group=CRD_GROUP,
                    version=CRD_VERSION,
                    namespace="production",
                    plural=CRD_PLURAL,
                    name=result.policy_name,
                    body=patch,
                )
        except Exception as exc:
            logger.warning(
                "crd_status_update_failed",
                policy=result.policy_name,
                error=str(exc),
            )
