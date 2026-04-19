"""Tests for the A/B Test Router."""

from __future__ import annotations

import os
import sys
from pathlib import Path

import pytest

_service_root = str(Path(__file__).resolve().parent.parent)
_project_root = str(Path(__file__).resolve().parent.parent.parent.parent)
for p in [_service_root, _project_root]:
    if p not in sys.path:
        sys.path.insert(0, p)

os.environ.setdefault("DATABASE_URL", "postgresql+asyncpg://test:test@localhost/test")
os.environ.setdefault("REDIS_HOST", "localhost")

from src.inference.ab_router import ABTestRouter, Variant, VariantStats


class TestVariant:
    def test_enum_values(self):
        assert Variant.CHAMPION == "champion"
        assert Variant.CANARY == "canary"


class TestVariantStats:
    def test_defaults(self):
        s = VariantStats()
        assert s.total_predictions == 0
        assert s.accuracy == 0.0
        assert s.precision == 0.0
        assert s.recall == 0.0
        assert s.f1 == 0.0
        assert s.false_positive_rate == 0.0

    def test_accuracy(self):
        s = VariantStats(true_positives=40, true_negatives=50, false_positives=5, false_negatives=5)
        assert abs(s.accuracy - 0.9) < 1e-6

    def test_precision(self):
        s = VariantStats(true_positives=80, false_positives=20)
        assert abs(s.precision - 0.8) < 1e-6

    def test_recall(self):
        s = VariantStats(true_positives=80, false_negatives=20)
        assert abs(s.recall - 0.8) < 1e-6

    def test_f1(self):
        s = VariantStats(true_positives=80, false_positives=20, false_negatives=20)
        # P = 80/100 = 0.8, R = 80/100 = 0.8, F1 = 0.8
        assert abs(s.f1 - 0.8) < 1e-6

    def test_false_positive_rate(self):
        s = VariantStats(false_positives=10, true_negatives=90)
        assert abs(s.false_positive_rate - 0.1) < 1e-6

    def test_avg_latency(self):
        s = VariantStats(total_predictions=10, total_latency_ms=100.0)
        assert abs(s.avg_latency_ms - 10.0) < 1e-6

    def test_to_dict_keys(self):
        s = VariantStats()
        d = s.to_dict()
        expected_keys = {
            "total_predictions", "accuracy", "precision", "recall",
            "f1", "false_positive_rate", "avg_latency_ms",
        }
        assert set(d.keys()) == expected_keys


class TestABTestRouter:
    def test_champion_only_when_inactive(self):
        """When no test is active, always route to champion."""
        router = ABTestRouter(canary_percent=50)
        for key in ["cpu-host1", "mem-host2", "disk-host3"]:
            assert router.route(key) == Variant.CHAMPION

    def test_deterministic_routing(self):
        """Same metric key always routes to the same variant."""
        router = ABTestRouter(canary_percent=20)
        router.start_test()

        key = "cpu.utilization.host-42"
        first = router.route(key)
        for _ in range(100):
            assert router.route(key) == first

    def test_traffic_split_approximate(self):
        """Roughly the right fraction of keys go to canary."""
        router = ABTestRouter(canary_percent=10)
        router.start_test()

        canary_count = sum(
            1 for i in range(10000) if router.route(f"metric-{i}") == Variant.CANARY
        )
        # Should be ~10% ± 3% margin
        assert 700 < canary_count < 1300

    def test_record_prediction(self):
        router = ABTestRouter()
        router.record_prediction(Variant.CHAMPION, score=0.8, is_anomaly=True, latency_ms=5.0)
        stats = router._stats[Variant.CHAMPION]
        assert stats.total_predictions == 1
        assert stats.total_latency_ms == 5.0

    def test_record_outcome_true_positive(self):
        router = ABTestRouter()
        router.record_outcome(Variant.CHAMPION, predicted_anomaly=True, actual_anomaly=True)
        assert router._stats[Variant.CHAMPION].true_positives == 1

    def test_record_outcome_false_positive(self):
        router = ABTestRouter()
        router.record_outcome(Variant.CHAMPION, predicted_anomaly=True, actual_anomaly=False)
        assert router._stats[Variant.CHAMPION].false_positives == 1

    def test_record_outcome_true_negative(self):
        router = ABTestRouter()
        router.record_outcome(Variant.CHAMPION, predicted_anomaly=False, actual_anomaly=False)
        assert router._stats[Variant.CHAMPION].true_negatives == 1

    def test_record_outcome_false_negative(self):
        router = ABTestRouter()
        router.record_outcome(Variant.CHAMPION, predicted_anomaly=False, actual_anomaly=True)
        assert router._stats[Variant.CHAMPION].false_negatives == 1

    def test_start_test_resets_stats(self):
        router = ABTestRouter()
        router.record_prediction(Variant.CHAMPION, 0.5, False, 1.0)
        assert router._stats[Variant.CHAMPION].total_predictions == 1

        router.start_test()
        assert router._stats[Variant.CHAMPION].total_predictions == 0
        assert router._active is True

    def test_stop_test(self):
        router = ABTestRouter()
        router.start_test()
        assert router._active is True
        router.stop_test()
        assert router._active is False

    def test_evaluate_no_test(self):
        router = ABTestRouter()
        result = router.evaluate()
        assert result["decision"] == "no_test"

    def test_evaluate_continue_insufficient_samples(self):
        router = ABTestRouter(min_samples_for_promotion=1000)
        router.start_test()
        # Only record 10 canary predictions
        for _ in range(10):
            router.record_prediction(Variant.CANARY, 0.5, False, 1.0)

        result = router.evaluate()
        assert result["decision"] == "continue"
        assert "more samples" in result["reason"]

    def test_evaluate_rollback_high_fpr(self):
        """Canary with high false positive rate should trigger rollback."""
        router = ABTestRouter(
            min_samples_for_promotion=10,
            max_false_positive_rate=0.10,
        )
        router.start_test()

        # Record enough canary predictions
        for _ in range(20):
            router.record_prediction(Variant.CANARY, 0.5, False, 1.0)

        # Record outcomes: 50% FP rate
        for i in range(20):
            router.record_outcome(
                Variant.CANARY,
                predicted_anomaly=True,
                actual_anomaly=(i % 2 == 0),  # 50/50 TP/FP
            )

        result = router.evaluate()
        assert result["decision"] == "rollback"
        assert "FP rate" in result["reason"]

    def test_evaluate_promote(self):
        """Canary with better F1 should be promoted."""
        router = ABTestRouter(
            min_samples_for_promotion=10,
            promotion_f1_threshold=0.02,
            max_false_positive_rate=0.50,
        )
        router.start_test()

        # Champion: mediocre performance
        for _ in range(20):
            router.record_prediction(Variant.CHAMPION, 0.5, True, 1.0)
        for _ in range(10):
            router.record_outcome(Variant.CHAMPION, True, True)  # 10 TP
        for _ in range(10):
            router.record_outcome(Variant.CHAMPION, True, False)  # 10 FP
        # Champion F1 = 2*10/20/(10/20 + 10/10) = varies. P=0.5, R=1.0 → F1=0.666

        # Canary: excellent performance
        for _ in range(20):
            router.record_prediction(Variant.CANARY, 0.9, True, 1.0)
        for _ in range(19):
            router.record_outcome(Variant.CANARY, True, True)  # 19 TP
        for _ in range(1):
            router.record_outcome(Variant.CANARY, True, False)  # 1 FP
        # Canary: P=19/20=0.95, R=1.0, F1=~0.974

        result = router.evaluate()
        assert result["decision"] == "promote"

    def test_evaluate_continue_f1_not_enough(self):
        """Canary F1 improvement below threshold → continue."""
        router = ABTestRouter(
            min_samples_for_promotion=5,
            promotion_f1_threshold=0.50,  # Very high threshold
            max_false_positive_rate=0.50,
        )
        router.start_test()

        # Both variants similar performance
        for variant in [Variant.CHAMPION, Variant.CANARY]:
            for _ in range(10):
                router.record_prediction(variant, 0.5, True, 1.0)
            for _ in range(8):
                router.record_outcome(variant, True, True)
            for _ in range(2):
                router.record_outcome(variant, True, False)

        result = router.evaluate()
        assert result["decision"] == "continue"
        assert "below threshold" in result["reason"]

    def test_canary_percent_property(self):
        router = ABTestRouter(canary_percent=10)
        assert router.canary_percent == 10
        router.canary_percent = 25
        assert router.canary_percent == 25

    def test_canary_percent_clamped(self):
        router = ABTestRouter(canary_percent=10)
        router.canary_percent = 150
        assert router.canary_percent == 100
        router.canary_percent = -5
        assert router.canary_percent == 0
