"""
A/B Test Router — Traffic splitting between champion and canary models.

Routes inference requests to either the current champion model or a canary
(challenger) model based on configured traffic percentages, with automatic
promotion/rollback based on statistical performance comparison.
"""

from __future__ import annotations

import hashlib
import time
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Any

import numpy as np
from prometheus_client import Counter, Gauge

from shared.logging import get_logger

logger = get_logger(__name__)

# ---------------------------------------------------------------------------
# Metrics
# ---------------------------------------------------------------------------
AB_REQUESTS = Counter(
    "ab_test_requests_total",
    "A/B test routing decisions",
    ["variant"],
)
AB_ANOMALIES = Counter(
    "ab_test_anomalies_total",
    "Anomalies detected per variant",
    ["variant"],
)
AB_CANARY_TRAFFIC = Gauge(
    "ab_test_canary_traffic_percent",
    "Current canary traffic percentage",
)


class Variant(str, Enum):
    CHAMPION = "champion"
    CANARY = "canary"


@dataclass
class VariantStats:
    """Running performance statistics for a model variant."""

    total_predictions: int = 0
    true_positives: int = 0
    false_positives: int = 0
    true_negatives: int = 0
    false_negatives: int = 0
    total_latency_ms: float = 0.0
    scores: deque = field(default_factory=lambda: deque(maxlen=10_000))

    @property
    def accuracy(self) -> float:
        total = self.true_positives + self.false_positives + self.true_negatives + self.false_negatives
        return (self.true_positives + self.true_negatives) / max(total, 1)

    @property
    def precision(self) -> float:
        return self.true_positives / max(self.true_positives + self.false_positives, 1)

    @property
    def recall(self) -> float:
        return self.true_positives / max(self.true_positives + self.false_negatives, 1)

    @property
    def f1(self) -> float:
        p, r = self.precision, self.recall
        return 2 * p * r / max(p + r, 1e-9)

    @property
    def false_positive_rate(self) -> float:
        return self.false_positives / max(self.false_positives + self.true_negatives, 1)

    @property
    def avg_latency_ms(self) -> float:
        return self.total_latency_ms / max(self.total_predictions, 1)

    def to_dict(self) -> dict[str, Any]:
        return {
            "total_predictions": self.total_predictions,
            "accuracy": round(self.accuracy, 4),
            "precision": round(self.precision, 4),
            "recall": round(self.recall, 4),
            "f1": round(self.f1, 4),
            "false_positive_rate": round(self.false_positive_rate, 4),
            "avg_latency_ms": round(self.avg_latency_ms, 2),
        }


class ABTestRouter:
    """
    Routes inference to champion or canary models using deterministic hashing.

    Traffic split is based on a hash of the metric key to ensure consistency
    (same metric always goes to the same variant during a test).

    Promotion criteria (from ml/config.py ABTestConfig):
      - Canary needs min_samples (1000) predictions
      - Canary F1 must exceed champion by promotion_threshold (0.02)
      - Canary FP rate must be below max_false_positive_rate (0.10)
      - If canary FP rate exceeds threshold → automatic rollback
    """

    def __init__(
        self,
        canary_percent: int = 10,
        min_samples_for_promotion: int = 1000,
        promotion_f1_threshold: float = 0.02,
        max_false_positive_rate: float = 0.10,
    ) -> None:
        self._canary_percent = canary_percent
        self._min_samples = min_samples_for_promotion
        self._promotion_threshold = promotion_f1_threshold
        self._max_fpr = max_false_positive_rate

        self._stats: dict[Variant, VariantStats] = {
            Variant.CHAMPION: VariantStats(),
            Variant.CANARY: VariantStats(),
        }
        self._active = False  # Whether a canary test is running
        self._test_start: datetime | None = None

        AB_CANARY_TRAFFIC.set(canary_percent)
        logger.info(
            "ab_router_initialized",
            canary_percent=canary_percent,
            min_samples=min_samples_for_promotion,
        )

    # ------------------------------------------------------------------
    # Routing
    # ------------------------------------------------------------------

    def route(self, metric_key: str) -> Variant:
        """
        Determine which variant should serve this request.

        Uses deterministic hashing so the same metric key always routes
        to the same variant during a test (no flip-flopping).
        """
        if not self._active:
            return Variant.CHAMPION

        # Deterministic hash-based routing
        h = int(hashlib.sha256(metric_key.encode()).hexdigest(), 16)
        bucket = h % 100

        variant = Variant.CANARY if bucket < self._canary_percent else Variant.CHAMPION
        AB_REQUESTS.labels(variant=variant.value).inc()
        return variant

    # ------------------------------------------------------------------
    # Recording results
    # ------------------------------------------------------------------

    def record_prediction(
        self,
        variant: Variant,
        score: float,
        is_anomaly: bool,
        latency_ms: float,
    ) -> None:
        """Record an inference result for the given variant."""
        stats = self._stats[variant]
        stats.total_predictions += 1
        stats.total_latency_ms += latency_ms
        stats.scores.append(score)

        if is_anomaly:
            AB_ANOMALIES.labels(variant=variant.value).inc()

    def record_outcome(
        self,
        variant: Variant,
        predicted_anomaly: bool,
        actual_anomaly: bool,
    ) -> None:
        """Record feedback — did the prediction match reality?"""
        stats = self._stats[variant]
        if predicted_anomaly and actual_anomaly:
            stats.true_positives += 1
        elif predicted_anomaly and not actual_anomaly:
            stats.false_positives += 1
        elif not predicted_anomaly and actual_anomaly:
            stats.false_negatives += 1
        else:
            stats.true_negatives += 1

    # ------------------------------------------------------------------
    # Test lifecycle
    # ------------------------------------------------------------------

    def start_test(self) -> None:
        """Begin a new A/B test with fresh statistics."""
        self._stats = {
            Variant.CHAMPION: VariantStats(),
            Variant.CANARY: VariantStats(),
        }
        self._active = True
        self._test_start = datetime.now(timezone.utc)
        logger.info("ab_test_started", canary_percent=self._canary_percent)

    def stop_test(self) -> None:
        """End the current A/B test."""
        self._active = False
        logger.info("ab_test_stopped")

    def evaluate(self) -> dict[str, Any]:
        """
        Evaluate the A/B test and return a decision.

        Returns dict with:
          - decision: "promote" | "rollback" | "continue"
          - reason: human-readable explanation
          - champion_stats / canary_stats
        """
        champion = self._stats[Variant.CHAMPION]
        canary = self._stats[Variant.CANARY]

        result: dict[str, Any] = {
            "active": self._active,
            "test_start": self._test_start.isoformat() if self._test_start else None,
            "champion_stats": champion.to_dict(),
            "canary_stats": canary.to_dict(),
        }

        if not self._active:
            result["decision"] = "no_test"
            result["reason"] = "No A/B test is active"
            return result

        # Not enough data yet
        if canary.total_predictions < self._min_samples:
            result["decision"] = "continue"
            result["reason"] = (
                f"Canary needs {self._min_samples - canary.total_predictions} "
                f"more samples (current: {canary.total_predictions})"
            )
            return result

        # Automatic rollback: canary FP rate too high
        if canary.false_positive_rate > self._max_fpr:
            result["decision"] = "rollback"
            result["reason"] = (
                f"Canary FP rate {canary.false_positive_rate:.4f} "
                f"exceeds threshold {self._max_fpr}"
            )
            logger.warning(
                "ab_test_rollback",
                canary_fpr=canary.false_positive_rate,
                threshold=self._max_fpr,
            )
            return result

        # Promotion check: canary F1 must exceed champion by threshold
        f1_improvement = canary.f1 - champion.f1
        if f1_improvement >= self._promotion_threshold:
            result["decision"] = "promote"
            result["reason"] = (
                f"Canary F1 ({canary.f1:.4f}) exceeds champion "
                f"({champion.f1:.4f}) by {f1_improvement:.4f} "
                f"(threshold: {self._promotion_threshold})"
            )
            logger.info(
                "ab_test_promote",
                canary_f1=canary.f1,
                champion_f1=champion.f1,
                improvement=f1_improvement,
            )
            return result

        result["decision"] = "continue"
        result["reason"] = (
            f"F1 improvement {f1_improvement:.4f} below threshold "
            f"{self._promotion_threshold}"
        )
        return result

    # ------------------------------------------------------------------
    # Configuration
    # ------------------------------------------------------------------

    @property
    def canary_percent(self) -> int:
        return self._canary_percent

    @canary_percent.setter
    def canary_percent(self, value: int) -> None:
        self._canary_percent = max(0, min(100, value))
        AB_CANARY_TRAFFIC.set(self._canary_percent)

    @property
    def is_active(self) -> bool:
        return self._active

    def status(self) -> dict[str, Any]:
        return self.evaluate()
