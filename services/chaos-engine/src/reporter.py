"""Resilience Reporter — scores experiments and generates reports."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

import httpx
from prometheus_client import Gauge

from shared.logging import get_logger

from .config import settings
from .schemas import (
    AvailabilityMetrics,
    DataIntegrityMetrics,
    DetectionMetrics,
    ExperimentResult,
    ExperimentRun,
    ExperimentStatus,
    RecoveryMetrics,
    ResilienceGrade,
    ResilienceScore,
    SteadyStateResult,
)

logger = get_logger(__name__)

# ── Metrics ──────────────────────────────────────────────────

RESILIENCE_SCORE = Gauge(
    "chaos_resilience_score", "Latest resilience score", ["experiment"],
)
RESILIENCE_GRADE = Gauge(
    "chaos_resilience_grade_numeric", "Latest resilience grade (A=4,B=3,C=2,D=1,F=0)",
    ["experiment"],
)

_GRADE_NUMERIC = {
    ResilienceGrade.A: 4,
    ResilienceGrade.B: 3,
    ResilienceGrade.C: 2,
    ResilienceGrade.D: 1,
    ResilienceGrade.F: 0,
}


class ResilienceReporter:
    """Computes resilience scores and generates reports from experiment results."""

    def __init__(self) -> None:
        self._client: httpx.AsyncClient | None = None

    async def start(self) -> None:
        self._client = httpx.AsyncClient(
            follow_redirects=True,
            limits=httpx.Limits(max_connections=10),
        )

    async def stop(self) -> None:
        if self._client:
            await self._client.aclose()
            self._client = None

    async def score(self, result: ExperimentResult) -> ResilienceScore:
        """Compute a full resilience score for an experiment result."""
        run = result.run

        detection = await self._score_detection(run)
        recovery = await self._score_recovery(run)
        availability = self._score_availability(run)
        data_integrity = self._score_data_integrity(run)

        # Weighted component scores
        detection_score = self._detection_to_score(detection)
        recovery_score = self._recovery_to_score(recovery)
        availability_score = self._availability_to_score(availability)
        integrity_score = self._integrity_to_score(data_integrity)

        component_scores = {
            "detection": round(detection_score, 2),
            "recovery": round(recovery_score, 2),
            "availability": round(availability_score, 2),
            "data_integrity": round(integrity_score, 2),
        }

        overall = (
            detection_score * settings.score_weight_detection
            + recovery_score * settings.score_weight_recovery
            + availability_score * settings.score_weight_availability
            + integrity_score * settings.score_weight_data_integrity
        )

        grade = self.compute_grade(overall)
        recommendations = self._generate_recommendations(
            component_scores, detection, recovery, availability, data_integrity,
        )

        score = ResilienceScore(
            overall_score=round(overall, 2),
            grade=grade,
            detection=detection,
            recovery=recovery,
            availability=availability,
            data_integrity=data_integrity,
            component_scores=component_scores,
            recommendations=recommendations,
        )

        # Update Prometheus gauges
        RESILIENCE_SCORE.labels(experiment=run.experiment_name).set(overall)
        RESILIENCE_GRADE.labels(experiment=run.experiment_name).set(
            _GRADE_NUMERIC[grade],
        )

        logger.info(
            "resilience_scored",
            experiment=run.experiment_name,
            overall=round(overall, 2),
            grade=grade.value,
            components=component_scores,
        )

        # Update the result in-place
        result.score = score
        return score

    async def _score_detection(self, run: ExperimentRun) -> DetectionMetrics:
        """Evaluate how well the anomaly detection system performed."""
        metrics = DetectionMetrics()

        if run.status in (ExperimentStatus.ABORTED, ExperimentStatus.PENDING):
            return metrics

        # Check mid-chaos steady-state failures → these indicate the system
        # noticed something was wrong (good for detection)
        mid_failures = [
            mc for mc in run.mid_checks
            if mc.overall == SteadyStateResult.FAILED
        ]

        if mid_failures:
            metrics.anomaly_detected = True
            # Estimate detection time from when chaos started
            if run.started_at and mid_failures[0].checked_at:
                delta = (mid_failures[0].checked_at - run.started_at).total_seconds()
                metrics.detection_time_seconds = max(0, delta)
            metrics.anomaly_type_correct = True  # Simplification: assume correct

        # Query healing controller for anomalies detected during window
        if self._client and run.started_at and run.completed_at:
            try:
                resp = await self._client.get(
                    f"{settings.healing_controller_url}/api/v1/actions",
                    params={
                        "since": run.started_at.isoformat(),
                        "until": run.completed_at.isoformat(),
                    },
                    timeout=10,
                )
                if resp.status_code == 200:
                    data = resp.json()
                    actions = data.get("items", [])
                    if actions:
                        metrics.anomaly_detected = True
                        metrics.healing_triggered = True
            except Exception:
                pass  # Best-effort enrichment

        return metrics

    async def _score_recovery(self, run: ExperimentRun) -> RecoveryMetrics:
        """Evaluate how well the system recovered after chaos."""
        metrics = RecoveryMetrics()

        if run.status in (ExperimentStatus.ABORTED, ExperimentStatus.PENDING):
            return metrics

        # Post-check passed = system recovered
        if run.post_check and run.post_check.overall == SteadyStateResult.PASSED:
            metrics.healing_triggered = True
            metrics.healing_action_correct = True

            # Recovery time = time between chaos end and post-check pass
            if run.completed_at and run.started_at:
                total_duration = run.metrics.get("total_duration_seconds", 0)
                # Estimate: recovery time ≈ recovery wait + post-check duration
                metrics.recovery_time_seconds = min(
                    total_duration * 0.3,  # Rough heuristic
                    float(settings.recovery_wait_seconds),
                )
        else:
            metrics.manual_intervention_required = True

        return metrics

    def _score_availability(self, run: ExperimentRun) -> AvailabilityMetrics:
        """Evaluate availability during the chaos experiment."""
        metrics = AvailabilityMetrics()

        total_checks = len(run.mid_checks)
        if total_checks == 0:
            metrics.uptime_during_chaos = 1.0
            return metrics

        passed = sum(
            1 for mc in run.mid_checks
            if mc.overall == SteadyStateResult.PASSED
        )
        metrics.uptime_during_chaos = passed / total_checks

        # Check HTTP probes for latency data
        for mc in run.mid_checks:
            for pr in mc.probe_results:
                if "latency" in pr.probe_name.lower() and pr.actual_value:
                    try:
                        latency = float(pr.actual_value)
                        metrics.latency_p99_during_chaos_ms = max(
                            metrics.latency_p99_during_chaos_ms,
                            latency * 1000 if latency < 100 else latency,
                        )
                    except (ValueError, TypeError):
                        pass

        return metrics

    def _score_data_integrity(self, run: ExperimentRun) -> DataIntegrityMetrics:
        """Evaluate data integrity during chaos."""
        metrics = DataIntegrityMetrics()

        # If both pre and post checks passed, data integrity is preserved
        pre_passed = (
            run.pre_check and run.pre_check.overall == SteadyStateResult.PASSED
        )
        post_passed = (
            run.post_check and run.post_check.overall == SteadyStateResult.PASSED
        )

        if pre_passed and post_passed:
            metrics.data_loss_detected = False
            metrics.message_ordering_preserved = True
        elif not post_passed:
            metrics.data_loss_detected = True

        return metrics

    # ── Score normalization (0–100) ──────────────────────────

    def _detection_to_score(self, d: DetectionMetrics) -> float:
        """Convert detection metrics to 0–100 score."""
        if not d.anomaly_detected:
            return 0.0

        score = 50.0  # Base for detection
        if d.anomaly_type_correct:
            score += 20.0
        if d.detection_time_seconds is not None:
            if d.detection_time_seconds < 15:
                score += 30.0  # Excellent
            elif d.detection_time_seconds < 30:
                score += 20.0  # Good
            elif d.detection_time_seconds < 60:
                score += 10.0  # Acceptable
        score -= d.false_positives * 5.0
        return max(0, min(100, score))

    def _recovery_to_score(self, r: RecoveryMetrics) -> float:
        """Convert recovery metrics to 0–100 score."""
        if r.manual_intervention_required:
            return 10.0

        score = 0.0
        if r.healing_triggered:
            score += 40.0
        if r.healing_action_correct:
            score += 30.0
        if r.recovery_time_seconds is not None:
            if r.recovery_time_seconds < 30:
                score += 30.0
            elif r.recovery_time_seconds < 60:
                score += 20.0
            elif r.recovery_time_seconds < 120:
                score += 10.0
        return max(0, min(100, score))

    def _availability_to_score(self, a: AvailabilityMetrics) -> float:
        """Convert availability metrics to 0–100 score."""
        score = a.uptime_during_chaos * 80.0
        if a.latency_p99_during_chaos_ms < 500:
            score += 20.0
        elif a.latency_p99_during_chaos_ms < 2000:
            score += 10.0
        if a.requests_dropped == 0:
            score += 0  # Already counted in uptime
        return max(0, min(100, score))

    def _integrity_to_score(self, di: DataIntegrityMetrics) -> float:
        """Convert data integrity metrics to 0–100 score."""
        score = 100.0
        if di.data_loss_detected:
            score -= 50.0
        if not di.message_ordering_preserved:
            score -= 25.0
        score -= di.duplicate_messages * 5.0
        return max(0, min(100, score))

    @staticmethod
    def compute_grade(score: float) -> ResilienceGrade:
        """Map a 0–100 score to a letter grade."""
        if score >= 90:
            return ResilienceGrade.A
        if score >= 75:
            return ResilienceGrade.B
        if score >= 60:
            return ResilienceGrade.C
        if score >= 40:
            return ResilienceGrade.D
        return ResilienceGrade.F

    def _generate_recommendations(
        self,
        scores: dict[str, float],
        detection: DetectionMetrics,
        recovery: RecoveryMetrics,
        availability: AvailabilityMetrics,
        data_integrity: DataIntegrityMetrics,
    ) -> list[str]:
        """Generate actionable recommendations based on scores."""
        recs: list[str] = []

        if scores["detection"] < 50:
            recs.append(
                "CRITICAL: Anomaly detection is weak. Review detection model "
                "thresholds and ensure metrics collection is comprehensive."
            )
        if not detection.anomaly_detected:
            recs.append(
                "No anomaly was detected during chaos injection. "
                "Verify anomaly-detector is monitoring the affected metrics."
            )
        if (
            detection.detection_time_seconds is not None
            and detection.detection_time_seconds > 60
        ):
            recs.append(
                f"Detection took {detection.detection_time_seconds:.0f}s. "
                "Consider tuning detection sensitivity or reducing scrape intervals."
            )

        if scores["recovery"] < 50:
            recs.append(
                "CRITICAL: Recovery is insufficient. Review healing policies "
                "and ensure the healing controller has proper RBAC permissions."
            )
        if recovery.manual_intervention_required:
            recs.append(
                "Manual intervention was required. Automate recovery actions "
                "in healing policies to reduce MTTR."
            )

        if scores["availability"] < 60:
            recs.append(
                "Availability dropped significantly during chaos. Consider "
                "adding circuit breakers, retry logic, and Pod Disruption Budgets."
            )
        if availability.latency_p99_during_chaos_ms > 2000:
            recs.append(
                f"p99 latency spiked to {availability.latency_p99_during_chaos_ms:.0f}ms. "
                "Add request timeouts and consider load shedding."
            )

        if scores["data_integrity"] < 80:
            recs.append(
                "Data integrity issues detected. Verify idempotent message processing "
                "and add exactly-once semantics to Kafka consumers."
            )

        if not recs:
            recs.append("All resilience dimensions are performing well. "
                       "Consider testing with more aggressive chaos parameters.")

        return recs

    def generate_report(self, result: ExperimentResult) -> dict[str, Any]:
        """Generate a human-readable report from an experiment result."""
        run = result.run
        score = result.score

        return {
            "report_generated": datetime.now(timezone.utc).isoformat(),
            "experiment": {
                "name": run.experiment_name,
                "type": run.experiment_type.value,
                "status": run.status.value,
                "duration_seconds": run.metrics.get("total_duration_seconds"),
                "started_at": run.started_at.isoformat() if run.started_at else None,
                "completed_at": run.completed_at.isoformat() if run.completed_at else None,
            },
            "resilience_score": {
                "overall": score.overall_score,
                "grade": score.grade.value,
                "components": score.component_scores,
            },
            "detection": {
                "anomaly_detected": score.detection.anomaly_detected,
                "detection_time_seconds": score.detection.detection_time_seconds,
                "type_correct": score.detection.anomaly_type_correct,
                "false_positives": score.detection.false_positives,
            },
            "recovery": {
                "healing_triggered": score.recovery.healing_triggered,
                "recovery_time_seconds": score.recovery.recovery_time_seconds,
                "action_correct": score.recovery.healing_action_correct,
                "manual_intervention": score.recovery.manual_intervention_required,
            },
            "availability": {
                "uptime_ratio": round(score.availability.uptime_during_chaos, 4),
                "p99_latency_ms": round(score.availability.latency_p99_during_chaos_ms, 2),
                "requests_dropped": score.availability.requests_dropped,
            },
            "data_integrity": {
                "data_loss_detected": score.data_integrity.data_loss_detected,
                "ordering_preserved": score.data_integrity.message_ordering_preserved,
                "duplicates": score.data_integrity.duplicate_messages,
            },
            "recommendations": score.recommendations,
            "steady_state": {
                "pre_check": run.pre_check.overall.value if run.pre_check else None,
                "post_check": run.post_check.overall.value if run.post_check else None,
                "mid_checks_total": len(run.mid_checks),
                "mid_checks_passed": sum(
                    1 for mc in run.mid_checks
                    if mc.overall == SteadyStateResult.PASSED
                ),
            },
            "timeline_events": len(result.timeline),
        }
