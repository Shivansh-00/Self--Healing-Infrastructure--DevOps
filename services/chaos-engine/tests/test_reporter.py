"""Tests for the ResilienceReporter scoring engine."""

from __future__ import annotations

import os
import sys
from pathlib import Path
from datetime import datetime, timezone
from unittest.mock import AsyncMock

import pytest

_service_root = str(Path(__file__).resolve().parent.parent)
_project_root = str(Path(__file__).resolve().parent.parent.parent.parent)
for p in [_service_root, _project_root]:
    if p not in sys.path:
        sys.path.insert(0, p)

os.environ.setdefault("DATABASE_URL", "postgresql+asyncpg://test:test@localhost/test")
os.environ.setdefault("REDIS_HOST", "localhost")


class TestResilienceScoring:
    """Tests for resilience scoring dimensions."""

    def _make_reporter(self):
        from src.reporter import ResilienceReporter
        reporter = ResilienceReporter()
        reporter._client = AsyncMock()  # Mock HTTP client
        return reporter

    def _make_completed_result(self, **overrides):
        from src.schemas import (
            ChaosExperimentType,
            ExperimentResult,
            ExperimentRun,
            ExperimentStatus,
            ResilienceScore,
            SteadyStateCheckResult,
            SteadyStateResult,
        )

        now = datetime.now(timezone.utc)
        run = ExperimentRun(
            experiment_name="test-exp",
            experiment_type=ChaosExperimentType.POD_KILL,
            status=ExperimentStatus.COMPLETED,
            started_at=now,
            completed_at=now,
            pre_check=SteadyStateCheckResult(
                hypothesis="test",
                overall=SteadyStateResult.PASSED,
                probe_results=[],
            ),
            post_check=SteadyStateCheckResult(
                hypothesis="test",
                overall=SteadyStateResult.PASSED,
                probe_results=[],
            ),
            mid_checks=[],
            metrics={"total_duration_seconds": 120},
        )

        for k, v in overrides.items():
            setattr(run, k, v)

        return ExperimentResult(run=run, score=ResilienceScore())

    def test_detection_score_no_anomaly(self):
        from src.schemas import DetectionMetrics
        reporter = self._make_reporter()

        metrics = DetectionMetrics(anomaly_detected=False)
        score = reporter._detection_to_score(metrics)
        assert score == 0.0

    def test_detection_score_fast_detection(self):
        from src.schemas import DetectionMetrics
        reporter = self._make_reporter()

        metrics = DetectionMetrics(
            anomaly_detected=True,
            anomaly_type_correct=True,
            detection_time_seconds=10.0,
        )
        score = reporter._detection_to_score(metrics)
        assert score == 100.0  # 50 + 20 + 30

    def test_detection_score_slow_detection(self):
        from src.schemas import DetectionMetrics
        reporter = self._make_reporter()

        metrics = DetectionMetrics(
            anomaly_detected=True,
            anomaly_type_correct=False,
            detection_time_seconds=45.0,
        )
        score = reporter._detection_to_score(metrics)
        assert score == 60.0  # 50 + 0 + 10

    def test_detection_score_with_false_positives(self):
        from src.schemas import DetectionMetrics
        reporter = self._make_reporter()

        metrics = DetectionMetrics(
            anomaly_detected=True,
            anomaly_type_correct=True,
            detection_time_seconds=10.0,
            false_positives=3,
        )
        score = reporter._detection_to_score(metrics)
        assert score == 85.0  # 100 - 15

    def test_recovery_score_manual_intervention(self):
        from src.schemas import RecoveryMetrics
        reporter = self._make_reporter()

        metrics = RecoveryMetrics(manual_intervention_required=True)
        score = reporter._recovery_to_score(metrics)
        assert score == 10.0

    def test_recovery_score_fast_healing(self):
        from src.schemas import RecoveryMetrics
        reporter = self._make_reporter()

        metrics = RecoveryMetrics(
            healing_triggered=True,
            healing_action_correct=True,
            recovery_time_seconds=20.0,
        )
        score = reporter._recovery_to_score(metrics)
        assert score == 100.0  # 40 + 30 + 30

    def test_recovery_score_slow_healing(self):
        from src.schemas import RecoveryMetrics
        reporter = self._make_reporter()

        metrics = RecoveryMetrics(
            healing_triggered=True,
            healing_action_correct=True,
            recovery_time_seconds=90.0,
        )
        score = reporter._recovery_to_score(metrics)
        assert score == 80.0  # 40 + 30 + 10

    def test_availability_score_full_uptime(self):
        from src.schemas import AvailabilityMetrics
        reporter = self._make_reporter()

        metrics = AvailabilityMetrics(
            uptime_during_chaos=1.0,
            latency_p99_during_chaos_ms=200.0,
        )
        score = reporter._availability_to_score(metrics)
        assert score == 100.0  # 80 + 20

    def test_availability_score_degraded(self):
        from src.schemas import AvailabilityMetrics
        reporter = self._make_reporter()

        metrics = AvailabilityMetrics(
            uptime_during_chaos=0.5,
            latency_p99_during_chaos_ms=1500.0,
        )
        score = reporter._availability_to_score(metrics)
        assert score == 50.0  # 40 + 10

    def test_data_integrity_score_clean(self):
        from src.schemas import DataIntegrityMetrics
        reporter = self._make_reporter()

        metrics = DataIntegrityMetrics(
            data_loss_detected=False,
            message_ordering_preserved=True,
            duplicate_messages=0,
        )
        score = reporter._integrity_to_score(metrics)
        assert score == 100.0

    def test_data_integrity_score_loss(self):
        from src.schemas import DataIntegrityMetrics
        reporter = self._make_reporter()

        metrics = DataIntegrityMetrics(
            data_loss_detected=True,
            message_ordering_preserved=False,
            duplicate_messages=2,
        )
        score = reporter._integrity_to_score(metrics)
        assert score == 15.0  # 100 - 50 - 25 - 10

    @pytest.mark.asyncio
    async def test_full_scoring_pipeline(self):
        reporter = self._make_reporter()

        # Mock the healing controller call
        reporter._client.get = AsyncMock(side_effect=Exception("not available"))

        result = self._make_completed_result()
        score = await reporter.score(result)

        assert 0 <= score.overall_score <= 100
        assert score.grade is not None
        assert len(score.recommendations) > 0

    def test_generate_report_structure(self):
        from src.schemas import (
            ResilienceGrade,
            ResilienceScore,
        )
        reporter = self._make_reporter()

        result = self._make_completed_result()
        result.score = ResilienceScore(
            overall_score=85.0,
            grade=ResilienceGrade.B,
            component_scores={
                "detection": 90.0,
                "recovery": 80.0,
                "availability": 85.0,
                "data_integrity": 100.0,
            },
            recommendations=["Keep testing"],
        )

        report = reporter.generate_report(result)

        assert report["experiment"]["name"] == "test-exp"
        assert report["resilience_score"]["overall"] == 85.0
        assert report["resilience_score"]["grade"] == "B"
        assert "detection" in report
        assert "recovery" in report
        assert "availability" in report
        assert "data_integrity" in report
        assert "recommendations" in report
        assert "steady_state" in report

    def test_recommendations_generated_for_weak_detection(self):
        from src.schemas import (
            AvailabilityMetrics,
            DataIntegrityMetrics,
            DetectionMetrics,
            RecoveryMetrics,
        )
        reporter = self._make_reporter()

        recs = reporter._generate_recommendations(
            {"detection": 30, "recovery": 80, "availability": 90, "data_integrity": 100},
            DetectionMetrics(anomaly_detected=False),
            RecoveryMetrics(healing_triggered=True, healing_action_correct=True),
            AvailabilityMetrics(uptime_during_chaos=0.95),
            DataIntegrityMetrics(),
        )

        assert any("detection" in r.lower() for r in recs)

    def test_recommendations_generated_for_manual_recovery(self):
        from src.schemas import (
            AvailabilityMetrics,
            DataIntegrityMetrics,
            DetectionMetrics,
            RecoveryMetrics,
        )
        reporter = self._make_reporter()

        recs = reporter._generate_recommendations(
            {"detection": 80, "recovery": 30, "availability": 90, "data_integrity": 100},
            DetectionMetrics(anomaly_detected=True),
            RecoveryMetrics(manual_intervention_required=True),
            AvailabilityMetrics(uptime_during_chaos=0.95),
            DataIntegrityMetrics(),
        )

        assert any("manual" in r.lower() or "recovery" in r.lower() for r in recs)
