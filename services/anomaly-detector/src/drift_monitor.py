"""
Drift Monitor — Continuous statistical tests for model/data distribution shift.

Detects when the incoming metric distribution has shifted significantly from
the training distribution, signaling that models may need retraining.

Uses the Kolmogorov-Smirnov test (matching ml/evaluation/evaluate_models.py)
and Population Stability Index (PSI) for quantifying drift magnitude.
"""

from __future__ import annotations

import time
from collections import defaultdict, deque
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any

import numpy as np
from prometheus_client import Counter, Gauge
from scipy import stats as scipy_stats

from shared.logging import get_logger

logger = get_logger(__name__)

# ---------------------------------------------------------------------------
# Prometheus metrics
# ---------------------------------------------------------------------------
DRIFT_DETECTED = Counter(
    "drift_detected_total",
    "Number of drift detection events",
    ["metric_key", "test_type"],
)
DRIFT_P_VALUE = Gauge(
    "drift_ks_p_value",
    "Most recent KS test p-value",
    ["metric_key"],
)
DRIFT_PSI = Gauge(
    "drift_psi_score",
    "Most recent PSI score",
    ["metric_key"],
)


@dataclass
class DriftResult:
    """Result of a single drift test."""

    metric_key: str
    timestamp: datetime
    test_type: str
    statistic: float
    p_value: float
    is_drifted: bool
    psi_score: float | None = None
    details: dict[str, Any] = field(default_factory=dict)


class DriftMonitor:
    """
    Monitors feature distributions for drift using statistical tests.

    Maintains a baseline distribution (from training data) and continuously
    compares incoming data against it using:
      - Kolmogorov-Smirnov test (p-value < threshold)
      - Population Stability Index (PSI > threshold)

    Configuration (from ml/config.py FeedbackConfig):
      - drift_p_value_threshold: 0.01
      - retrain_on_drift: True
    """

    def __init__(
        self,
        p_value_threshold: float = 0.01,
        psi_threshold: float = 0.2,
        window_size: int = 5000,
        check_interval_seconds: int = 300,
        retrain_callback: Any = None,
    ) -> None:
        self._p_threshold = p_value_threshold
        self._psi_threshold = psi_threshold
        self._window_size = window_size
        self._check_interval = timedelta(seconds=check_interval_seconds)
        self._retrain_callback = retrain_callback

        # Baseline distributions keyed by metric/feature name
        self._baselines: dict[str, np.ndarray] = {}

        # Current observation windows
        self._observations: dict[str, deque] = defaultdict(
            lambda: deque(maxlen=window_size)
        )

        # Last check timestamps
        self._last_checked: dict[str, datetime] = {}

        # Drift history
        self._drift_history: deque[DriftResult] = deque(maxlen=1000)

    # ------------------------------------------------------------------
    # Baseline management
    # ------------------------------------------------------------------

    def set_baseline(self, metric_key: str, values: np.ndarray) -> None:
        """Set the reference distribution for a metric/feature."""
        self._baselines[metric_key] = values.copy()
        logger.info(
            "drift_baseline_set",
            metric_key=metric_key,
            n_samples=len(values),
        )

    def load_baselines_from_file(self, path: str) -> None:
        """Load baseline distributions from a numpy .npz file."""
        import json
        from pathlib import Path

        p = Path(path)
        if p.suffix == ".npz":
            data = np.load(path, allow_pickle=True)
            for key in data.files:
                self._baselines[key] = data[key]
        elif p.suffix == ".json":
            raw = json.loads(p.read_text())
            for key, vals in raw.items():
                self._baselines[key] = np.array(vals)
        logger.info("drift_baselines_loaded", path=path, n_metrics=len(self._baselines))

    # ------------------------------------------------------------------
    # Observation ingestion
    # ------------------------------------------------------------------

    def observe(self, metric_key: str, value: float) -> None:
        """Add a new observation for drift monitoring."""
        self._observations[metric_key].append(value)

    def observe_batch(self, metric_key: str, values: np.ndarray) -> None:
        """Add a batch of observations."""
        for v in values:
            self._observations[metric_key].append(float(v))

    # ------------------------------------------------------------------
    # Drift detection
    # ------------------------------------------------------------------

    def check(self, metric_key: str, force: bool = False) -> DriftResult | None:
        """
        Run drift detection for a specific metric.

        Returns DriftResult if check was performed, None if skipped
        (insufficient data or too soon since last check).
        """
        now = datetime.now(timezone.utc)

        # Rate limit
        if not force:
            last = self._last_checked.get(metric_key)
            if last and now - last < self._check_interval:
                return None

        baseline = self._baselines.get(metric_key)
        obs = self._observations.get(metric_key)

        if baseline is None or obs is None or len(obs) < 100:
            return None

        current = np.array(obs)
        self._last_checked[metric_key] = now

        # Kolmogorov-Smirnov test
        ks_stat, p_value = scipy_stats.ks_2samp(baseline, current)

        # Population Stability Index
        psi = self._compute_psi(baseline, current)

        is_drifted = p_value < self._p_threshold or psi > self._psi_threshold

        result = DriftResult(
            metric_key=metric_key,
            timestamp=now,
            test_type="ks_and_psi",
            statistic=float(ks_stat),
            p_value=float(p_value),
            is_drifted=is_drifted,
            psi_score=float(psi),
            details={
                "baseline_size": len(baseline),
                "observation_size": len(current),
                "ks_threshold": self._p_threshold,
                "psi_threshold": self._psi_threshold,
            },
        )

        # Update metrics
        DRIFT_P_VALUE.labels(metric_key=metric_key).set(p_value)
        DRIFT_PSI.labels(metric_key=metric_key).set(psi)

        if is_drifted:
            DRIFT_DETECTED.labels(
                metric_key=metric_key,
                test_type="ks_test" if p_value < self._p_threshold else "psi",
            ).inc()
            logger.warning(
                "drift_detected",
                metric_key=metric_key,
                ks_stat=round(ks_stat, 4),
                p_value=round(p_value, 6),
                psi=round(psi, 4),
            )
            if self._retrain_callback:
                try:
                    self._retrain_callback(f"drift_detected:{metric_key}")
                except Exception as exc:
                    logger.error("drift_retrain_callback_failed", error=str(exc))

        self._drift_history.append(result)
        return result

    def check_all(self) -> list[DriftResult]:
        """Run drift detection across all monitored metrics."""
        results: list[DriftResult] = []
        for key in list(self._baselines.keys()):
            result = self.check(key)
            if result is not None:
                results.append(result)
        return results

    # ------------------------------------------------------------------
    # PSI computation
    # ------------------------------------------------------------------

    @staticmethod
    def _compute_psi(
        baseline: np.ndarray,
        current: np.ndarray,
        n_bins: int = 20,
    ) -> float:
        """
        Compute Population Stability Index.

        PSI < 0.1: no significant shift
        PSI 0.1-0.2: moderate shift
        PSI > 0.2: significant shift
        """
        # Compute bin edges from baseline
        eps = 1e-6
        min_val = min(baseline.min(), current.min()) - eps
        max_val = max(baseline.max(), current.max()) + eps
        bins = np.linspace(min_val, max_val, n_bins + 1)

        # Fraction in each bin
        baseline_counts = np.histogram(baseline, bins=bins)[0]
        current_counts = np.histogram(current, bins=bins)[0]

        baseline_pct = (baseline_counts + 1) / (len(baseline) + n_bins)
        current_pct = (current_counts + 1) / (len(current) + n_bins)

        psi = np.sum((current_pct - baseline_pct) * np.log(current_pct / baseline_pct))
        return float(psi)

    # ------------------------------------------------------------------
    # Status
    # ------------------------------------------------------------------

    @property
    def monitored_metrics(self) -> list[str]:
        return sorted(self._baselines.keys())

    def status(self) -> dict[str, Any]:
        """Return current drift monitoring status."""
        metric_status: dict[str, Any] = {}
        for key in self._baselines:
            obs = self._observations.get(key)
            last_result = None
            for r in reversed(self._drift_history):
                if r.metric_key == key:
                    last_result = r
                    break

            metric_status[key] = {
                "baseline_size": len(self._baselines[key]),
                "observation_count": len(obs) if obs else 0,
                "last_check": (
                    self._last_checked[key].isoformat()
                    if key in self._last_checked
                    else None
                ),
                "last_drift": last_result.is_drifted if last_result else None,
                "last_p_value": (
                    round(last_result.p_value, 6) if last_result else None
                ),
                "last_psi": (
                    round(last_result.psi_score, 4)
                    if last_result and last_result.psi_score
                    else None
                ),
            }

        return {
            "p_value_threshold": self._p_threshold,
            "psi_threshold": self._psi_threshold,
            "check_interval_seconds": self._check_interval.total_seconds(),
            "monitored_metrics": len(self._baselines),
            "metrics": metric_status,
        }

    @property
    def recent_drift_events(self) -> list[dict[str, Any]]:
        """Return recent drift detection results."""
        return [
            {
                "metric_key": r.metric_key,
                "timestamp": r.timestamp.isoformat(),
                "is_drifted": r.is_drifted,
                "ks_statistic": round(r.statistic, 4),
                "p_value": round(r.p_value, 6),
                "psi": round(r.psi_score, 4) if r.psi_score else None,
            }
            for r in self._drift_history
        ]
