"""
Feedback Loop — Outcome tracking, false-positive analysis, and retrain triggers.

Closes the loop between anomaly detection and healing actions. Tracks whether
detected anomalies led to real incidents (true positives) or were spurious
(false positives). Triggers model retraining when performance degrades.

Configuration matches ml/config.py FeedbackConfig:
  - Outcome check delay: 5 minutes
  - Observation window: 10 minutes
  - Retrain if FP rate > 10% or drift p-value < 0.01
  - Min 24h between retrains
"""

from __future__ import annotations

import asyncio
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any
from uuid import UUID

from prometheus_client import Counter, Gauge

from shared.logging import get_logger

logger = get_logger(__name__)

# ---------------------------------------------------------------------------
# Metrics
# ---------------------------------------------------------------------------
FEEDBACK_OUTCOMES = Counter(
    "feedback_outcomes_total",
    "Anomaly prediction outcomes",
    ["outcome"],
)
FEEDBACK_FP_RATE = Gauge(
    "feedback_false_positive_rate",
    "Rolling false positive rate",
)
FEEDBACK_RETRAIN_TRIGGERED = Counter(
    "feedback_retrain_triggered_total",
    "Number of retrain triggers issued",
)


@dataclass
class AnomalyOutcome:
    """Tracks whether an anomaly prediction was correct."""

    event_id: UUID
    detection_time: datetime
    anomaly_type: str
    service: str
    confidence: float
    detection_model: str
    actual_incident: bool | None = None  # None = not yet evaluated
    evaluation_time: datetime | None = None
    healing_action_taken: bool = False
    healing_successful: bool | None = None


@dataclass
class FeedbackStats:
    """Rolling statistics window for feedback analysis."""

    window_size: int = 1000
    _outcomes: deque = field(init=False)

    def __post_init__(self) -> None:
        self._outcomes = deque(maxlen=self.window_size)

    def record(self, outcome: AnomalyOutcome) -> None:
        self._outcomes.append(outcome)

    @property
    def total(self) -> int:
        return len(self._outcomes)

    @property
    def evaluated(self) -> int:
        return sum(1 for o in self._outcomes if o.actual_incident is not None)

    @property
    def true_positives(self) -> int:
        return sum(1 for o in self._outcomes if o.actual_incident is True)

    @property
    def false_positives(self) -> int:
        return sum(
            1
            for o in self._outcomes
            if o.actual_incident is False
        )

    @property
    def false_positive_rate(self) -> float:
        evaluated = self.evaluated
        if evaluated == 0:
            return 0.0
        return self.false_positives / evaluated

    @property
    def precision(self) -> float:
        tp = self.true_positives
        fp = self.false_positives
        return tp / max(tp + fp, 1)

    def to_dict(self) -> dict[str, Any]:
        return {
            "total_predictions": self.total,
            "evaluated": self.evaluated,
            "true_positives": self.true_positives,
            "false_positives": self.false_positives,
            "false_positive_rate": round(self.false_positive_rate, 4),
            "precision": round(self.precision, 4),
        }


class FeedbackLoop:
    """
    Manages the feedback loop between anomaly detection and incident response.

    Workflow:
      1. DetectionEngine records a prediction via `record_prediction()`
      2. After `outcome_check_delay`, the system checks if a real incident
         occurred by querying healing-controller outcomes
      3. Statistics are updated; if FP rate exceeds threshold, a retrain
         signal is emitted
    """

    def __init__(
        self,
        outcome_check_delay_seconds: int = 300,
        observation_window_seconds: int = 600,
        max_false_positive_rate: float = 0.10,
        min_retrain_interval_hours: int = 24,
        retrain_callback: Any = None,
    ) -> None:
        self._outcome_delay = timedelta(seconds=outcome_check_delay_seconds)
        self._observation_window = timedelta(seconds=observation_window_seconds)
        self._max_fpr = max_false_positive_rate
        self._min_retrain_interval = timedelta(hours=min_retrain_interval_hours)
        self._retrain_callback = retrain_callback

        self._stats = FeedbackStats()
        self._pending: dict[UUID, AnomalyOutcome] = {}
        self._last_retrain: datetime | None = None

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def record_prediction(
        self,
        event_id: UUID,
        detection_time: datetime,
        anomaly_type: str,
        service: str,
        confidence: float,
        detection_model: str,
    ) -> None:
        """Record a new anomaly prediction for later outcome evaluation."""
        outcome = AnomalyOutcome(
            event_id=event_id,
            detection_time=detection_time,
            anomaly_type=anomaly_type,
            service=service,
            confidence=confidence,
            detection_model=detection_model,
        )
        self._pending[event_id] = outcome
        logger.debug(
            "feedback_prediction_recorded",
            event_id=str(event_id),
            service=service,
        )

    def record_outcome(
        self,
        event_id: UUID,
        actual_incident: bool,
        healing_action_taken: bool = False,
        healing_successful: bool | None = None,
    ) -> None:
        """
        Record the actual outcome for a previously predicted anomaly.

        Called by the healing controller's outcome reporter or by the
        periodic evaluator after the observation window.
        """
        outcome = self._pending.pop(event_id, None)
        if outcome is None:
            logger.warning("feedback_unknown_event", event_id=str(event_id))
            return

        outcome.actual_incident = actual_incident
        outcome.evaluation_time = datetime.now(timezone.utc)
        outcome.healing_action_taken = healing_action_taken
        outcome.healing_successful = healing_successful

        self._stats.record(outcome)

        label = "true_positive" if actual_incident else "false_positive"
        FEEDBACK_OUTCOMES.labels(outcome=label).inc()
        FEEDBACK_FP_RATE.set(self._stats.false_positive_rate)

        logger.info(
            "feedback_outcome_recorded",
            event_id=str(event_id),
            outcome=label,
            service=outcome.service,
            fpr=round(self._stats.false_positive_rate, 4),
        )

        # Check if retrain is needed
        self._check_retrain_trigger()

    async def evaluate_pending(self, incident_checker: Any = None) -> int:
        """
        Evaluate pending predictions whose observation window has elapsed.

        In production, `incident_checker` would query the healing-controller
        database to check if the predicted anomaly resulted in an actual incident.

        Returns the number of outcomes evaluated.
        """
        now = datetime.now(timezone.utc)
        evaluated = 0
        expired_ids: list[UUID] = []

        for event_id, outcome in self._pending.items():
            if now - outcome.detection_time < self._outcome_delay:
                continue

            # Default: if no healing action was taken within observation window,
            # assume false positive. In production, query the healing controller.
            actual_incident = False
            if incident_checker is not None:
                try:
                    actual_incident = await incident_checker(event_id)
                except Exception as exc:
                    logger.error(
                        "incident_check_failed",
                        event_id=str(event_id),
                        error=str(exc),
                    )
                    continue

            outcome.actual_incident = actual_incident
            outcome.evaluation_time = now
            self._stats.record(outcome)

            label = "true_positive" if actual_incident else "false_positive"
            FEEDBACK_OUTCOMES.labels(outcome=label).inc()
            expired_ids.append(event_id)
            evaluated += 1

        for eid in expired_ids:
            self._pending.pop(eid, None)

        if evaluated > 0:
            FEEDBACK_FP_RATE.set(self._stats.false_positive_rate)
            logger.info(
                "feedback_batch_evaluated",
                count=evaluated,
                fpr=round(self._stats.false_positive_rate, 4),
            )

        return evaluated

    # ------------------------------------------------------------------
    # Retrain triggers
    # ------------------------------------------------------------------

    def _check_retrain_trigger(self) -> None:
        """Check if model retraining should be triggered."""
        if self._stats.evaluated < 100:
            return  # Need sufficient data

        now = datetime.now(timezone.utc)
        if (
            self._last_retrain is not None
            and now - self._last_retrain < self._min_retrain_interval
        ):
            return

        if self._stats.false_positive_rate > self._max_fpr:
            logger.warning(
                "retrain_triggered_high_fpr",
                fpr=round(self._stats.false_positive_rate, 4),
                threshold=self._max_fpr,
            )
            self._trigger_retrain("high_false_positive_rate")

    def _trigger_retrain(self, reason: str) -> None:
        """Issue a retrain signal."""
        self._last_retrain = datetime.now(timezone.utc)
        FEEDBACK_RETRAIN_TRIGGERED.inc()

        if self._retrain_callback is not None:
            try:
                self._retrain_callback(reason)
            except Exception as exc:
                logger.error("retrain_callback_failed", error=str(exc))

        logger.info("retrain_signal_emitted", reason=reason)

    # ------------------------------------------------------------------
    # Status
    # ------------------------------------------------------------------

    @property
    def stats(self) -> dict[str, Any]:
        return {
            **self._stats.to_dict(),
            "pending_evaluations": len(self._pending),
            "last_retrain": (
                self._last_retrain.isoformat() if self._last_retrain else None
            ),
        }

    def should_retrain(self) -> bool:
        """Quick check if retraining conditions are met."""
        if self._stats.evaluated < 100:
            return False
        return self._stats.false_positive_rate > self._max_fpr
