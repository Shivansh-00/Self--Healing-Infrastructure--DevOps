"""Tests for the Feedback Loop."""

from __future__ import annotations

import asyncio
import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import MagicMock
from uuid import uuid4

import pytest

_service_root = str(Path(__file__).resolve().parent.parent)
_project_root = str(Path(__file__).resolve().parent.parent.parent.parent)
for p in [_service_root, _project_root]:
    if p not in sys.path:
        sys.path.insert(0, p)

os.environ.setdefault("DATABASE_URL", "postgresql+asyncpg://test:test@localhost/test")
os.environ.setdefault("REDIS_HOST", "localhost")

from src.feedback import AnomalyOutcome, FeedbackLoop, FeedbackStats


class TestAnomalyOutcome:
    def test_creation(self):
        eid = uuid4()
        now = datetime.now(timezone.utc)
        o = AnomalyOutcome(
            event_id=eid,
            detection_time=now,
            anomaly_type="cpu_saturation",
            service="api-gateway",
            confidence=0.9,
            detection_model="isolation_forest",
        )
        assert o.event_id == eid
        assert o.actual_incident is None
        assert o.healing_action_taken is False

    def test_mutability(self):
        o = AnomalyOutcome(
            event_id=uuid4(),
            detection_time=datetime.now(timezone.utc),
            anomaly_type="memory_leak",
            service="worker",
            confidence=0.7,
            detection_model="lstm",
        )
        o.actual_incident = True
        o.healing_action_taken = True
        assert o.actual_incident is True


class TestFeedbackStats:
    def test_empty(self):
        fs = FeedbackStats()
        assert fs.total == 0
        assert fs.evaluated == 0
        assert fs.true_positives == 0
        assert fs.false_positives == 0
        assert fs.false_positive_rate == 0.0
        assert fs.precision == 0.0

    def test_record_and_counts(self):
        fs = FeedbackStats()
        now = datetime.now(timezone.utc)

        # True positive
        o1 = AnomalyOutcome(uuid4(), now, "cpu", "svc", 0.9, "if")
        o1.actual_incident = True
        fs.record(o1)

        # False positive
        o2 = AnomalyOutcome(uuid4(), now, "mem", "svc", 0.8, "lstm")
        o2.actual_incident = False
        fs.record(o2)

        assert fs.total == 2
        assert fs.evaluated == 2
        assert fs.true_positives == 1
        assert fs.false_positives == 1
        assert abs(fs.false_positive_rate - 0.5) < 1e-6
        assert abs(fs.precision - 0.5) < 1e-6

    def test_window_size_eviction(self):
        fs = FeedbackStats(window_size=5)
        now = datetime.now(timezone.utc)
        for i in range(10):
            o = AnomalyOutcome(uuid4(), now, "cpu", "svc", 0.5, "if")
            o.actual_incident = True
            fs.record(o)
        assert fs.total == 5  # Maxlen=5

    def test_to_dict(self):
        fs = FeedbackStats()
        d = fs.to_dict()
        assert "total_predictions" in d
        assert "false_positive_rate" in d
        assert "precision" in d


class TestFeedbackLoop:
    def test_record_prediction_stores_pending(self):
        fl = FeedbackLoop()
        eid = uuid4()
        fl.record_prediction(
            event_id=eid,
            detection_time=datetime.now(timezone.utc),
            anomaly_type="cpu",
            service="api",
            confidence=0.85,
            detection_model="if-onnx",
        )
        assert eid in fl._pending
        assert fl._pending[eid].anomaly_type == "cpu"

    def test_record_outcome_moves_to_stats(self):
        fl = FeedbackLoop()
        eid = uuid4()
        fl.record_prediction(eid, datetime.now(timezone.utc), "cpu", "svc", 0.9, "if")

        fl.record_outcome(eid, actual_incident=True)
        assert eid not in fl._pending
        assert fl._stats.true_positives == 1

    def test_record_outcome_false_positive(self):
        fl = FeedbackLoop()
        eid = uuid4()
        fl.record_prediction(eid, datetime.now(timezone.utc), "mem", "svc", 0.8, "lstm")

        fl.record_outcome(eid, actual_incident=False)
        assert fl._stats.false_positives == 1

    def test_record_outcome_unknown_event(self):
        """Recording outcome for unknown event should not raise."""
        fl = FeedbackLoop()
        fl.record_outcome(uuid4(), actual_incident=True)
        assert fl._stats.total == 0

    def test_record_outcome_with_healing_info(self):
        fl = FeedbackLoop()
        eid = uuid4()
        fl.record_prediction(eid, datetime.now(timezone.utc), "cpu", "svc", 0.9, "if")

        fl.record_outcome(
            eid,
            actual_incident=True,
            healing_action_taken=True,
            healing_successful=True,
        )
        assert fl._stats.true_positives == 1

    def test_stats_property(self):
        fl = FeedbackLoop()
        eid = uuid4()
        fl.record_prediction(eid, datetime.now(timezone.utc), "cpu", "svc", 0.9, "if")

        s = fl.stats
        assert s["pending_evaluations"] == 1
        assert s["total_predictions"] == 0
        assert s["last_retrain"] is None

    def test_should_retrain_false_insufficient_data(self):
        fl = FeedbackLoop(max_false_positive_rate=0.10)
        assert fl.should_retrain() is False

    def test_should_retrain_true_high_fpr(self):
        fl = FeedbackLoop(max_false_positive_rate=0.10)
        now = datetime.now(timezone.utc)
        # Create 100+ evaluated outcomes with >10% FP
        for i in range(120):
            eid = uuid4()
            fl.record_prediction(eid, now, "cpu", "svc", 0.5, "if")
            # 80% false positive rate
            fl.record_outcome(eid, actual_incident=(i < 24))
        assert fl.should_retrain() is True

    def test_should_retrain_false_good_performance(self):
        fl = FeedbackLoop(max_false_positive_rate=0.10)
        now = datetime.now(timezone.utc)
        # All true positives
        for _ in range(120):
            eid = uuid4()
            fl.record_prediction(eid, now, "cpu", "svc", 0.9, "if")
            fl.record_outcome(eid, actual_incident=True)
        assert fl.should_retrain() is False

    def test_retrain_callback_invoked(self):
        callback = MagicMock()
        fl = FeedbackLoop(max_false_positive_rate=0.10, retrain_callback=callback)
        now = datetime.now(timezone.utc)

        # Create >100 outcomes with high FP rate to trigger retrain
        for i in range(120):
            eid = uuid4()
            fl.record_prediction(eid, now, "cpu", "svc", 0.5, "if")
            fl.record_outcome(eid, actual_incident=(i < 5))  # 5 TP, 115 FP

        callback.assert_called()
        args = callback.call_args[0]
        assert "high_false_positive_rate" in args[0]

    def test_retrain_respects_min_interval(self):
        callback = MagicMock()
        fl = FeedbackLoop(
            max_false_positive_rate=0.10,
            min_retrain_interval_hours=24,
            retrain_callback=callback,
        )
        now = datetime.now(timezone.utc)

        # First batch → triggers retrain
        for i in range(120):
            eid = uuid4()
            fl.record_prediction(eid, now, "cpu", "svc", 0.5, "if")
            fl.record_outcome(eid, actual_incident=(i < 5))

        first_count = callback.call_count
        assert first_count >= 1

        # Second batch without advancing time → should NOT retrain again
        for i in range(50):
            eid = uuid4()
            fl.record_prediction(eid, now, "cpu", "svc", 0.5, "if")
            fl.record_outcome(eid, actual_incident=False)

        assert callback.call_count == first_count  # No additional retrain

    def test_evaluate_pending_async(self):
        """Test async evaluate_pending with expired predictions."""
        fl = FeedbackLoop(outcome_check_delay_seconds=0)  # No delay
        old_time = datetime.now(timezone.utc) - timedelta(minutes=10)

        for _ in range(5):
            fl.record_prediction(uuid4(), old_time, "cpu", "svc", 0.7, "if")

        # Run async evaluate
        count = asyncio.get_event_loop().run_until_complete(fl.evaluate_pending())
        assert count == 5
        assert len(fl._pending) == 0
        assert fl._stats.total == 5

    def test_evaluate_pending_skips_recent(self):
        """Recent predictions should not be evaluated."""
        fl = FeedbackLoop(outcome_check_delay_seconds=300)
        now = datetime.now(timezone.utc)

        for _ in range(3):
            fl.record_prediction(uuid4(), now, "cpu", "svc", 0.7, "if")

        count = asyncio.get_event_loop().run_until_complete(fl.evaluate_pending())
        assert count == 0
        assert len(fl._pending) == 3
