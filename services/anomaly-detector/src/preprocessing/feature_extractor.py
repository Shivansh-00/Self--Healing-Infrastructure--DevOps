"""
Streaming Feature Extractor — Real-time feature computation from raw metrics.

Computes rolling statistics, rate-of-change, frequency features, and temporal
encodings on-the-fly as metrics arrive from Kafka, matching the offline
feature engineering pipeline (ml/training/scripts/feature_engineering.py)
so that training/serving skew is eliminated.
"""

from __future__ import annotations

import math
from collections import defaultdict, deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

import numpy as np

from shared.logging import get_logger

logger = get_logger(__name__)

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
ROLLING_WINDOWS = (20, 60, 240)  # Aligned with offline feature_engineering.py
MIN_POINTS_FOR_FEATURES = 20  # Minimum buffer length to emit features
FFT_WINDOW = 64  # Points for frequency analysis


@dataclass
class MetricPoint:
    """Single metric observation."""

    timestamp: datetime
    value: float


@dataclass
class _RingBuffer:
    """Fixed-size ring buffer for streaming metric values."""

    maxlen: int
    _buf: deque = field(init=False)

    def __post_init__(self) -> None:
        self._buf = deque(maxlen=self.maxlen)

    def append(self, point: MetricPoint) -> None:
        self._buf.append(point)

    @property
    def values(self) -> np.ndarray:
        return np.array([p.value for p in self._buf], dtype=np.float64)

    @property
    def timestamps(self) -> list[datetime]:
        return [p.timestamp for p in self._buf]

    def __len__(self) -> int:
        return len(self._buf)


class StreamingFeatureExtractor:
    """
    Compute ML features incrementally as metrics arrive.

    Maintains per-metric-key ring buffers and produces feature vectors
    compatible with both the Isolation Forest (flat vector) and the
    LSTM Autoencoder (windowed sequences).
    """

    def __init__(
        self,
        buffer_size: int = 300,
        rolling_windows: tuple[int, ...] = ROLLING_WINDOWS,
    ) -> None:
        self._buffers: dict[str, _RingBuffer] = defaultdict(
            lambda: _RingBuffer(maxlen=buffer_size)
        )
        self._rolling_windows = rolling_windows
        self._cross_metric_pairs: list[tuple[str, str]] = [
            ("cpu_usage", "request_latency_p99"),
            ("memory_usage", "gc_pause_duration"),
            ("request_rate", "active_connections"),
            ("kafka_consumer_lag", "request_latency_p99"),
            ("cpu_usage", "memory_usage"),
            ("error_rate", "request_rate"),
        ]

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def ingest(self, metric_key: str, timestamp: datetime, value: float) -> None:
        """Add a single metric data point to the buffer."""
        self._buffers[metric_key].append(MetricPoint(timestamp=timestamp, value=value))

    def compute_features(self, metric_key: str) -> dict[str, float] | None:
        """
        Compute the full feature vector for a metric key.

        Returns None if insufficient data. Otherwise returns a dict of
        named features matching the offline feature pipeline.
        """
        buf = self._buffers.get(metric_key)
        if buf is None or len(buf) < MIN_POINTS_FOR_FEATURES:
            return None

        values = buf.values
        timestamps = buf.timestamps
        features: dict[str, float] = {}

        # Rolling statistics
        for w in self._rolling_windows:
            features.update(self._rolling_stats(values, w))

        # Rate of change
        features.update(self._rate_of_change(values))

        # Frequency domain
        features.update(self._frequency_features(values))

        # Temporal encoding
        if timestamps:
            features.update(self._temporal_features(timestamps[-1]))

        return features

    def compute_lstm_window(
        self, metric_key: str, window_size: int = 60
    ) -> np.ndarray | None:
        """
        Build the LSTM input window: (window_size, n_features) array.

        Slides over the buffer, computing features at each step to produce
        a sequence suitable for the LSTM Autoencoder.
        """
        buf = self._buffers.get(metric_key)
        if buf is None or len(buf) < window_size + max(self._rolling_windows):
            return None

        values = buf.values
        timestamps = buf.timestamps
        rows: list[np.ndarray] = []

        start = len(values) - window_size
        for i in range(start, len(values)):
            # Use the slice up to and including index i
            slc = values[: i + 1]
            feat: dict[str, float] = {}
            for w in self._rolling_windows:
                feat.update(self._rolling_stats(slc, w))
            feat.update(self._rate_of_change(slc))
            feat.update(self._frequency_features(slc))
            feat.update(self._temporal_features(timestamps[i]))
            rows.append(np.array(list(feat.values()), dtype=np.float32))

        if not rows:
            return None
        return np.stack(rows)  # (window_size, n_features)

    def get_cross_metric_features(
        self, service: str, metric_name: str
    ) -> dict[str, float]:
        """
        Compute pairwise rolling correlation for configured metric pairs
        that involve the given metric.
        """
        features: dict[str, float] = {}
        for m1, m2 in self._cross_metric_pairs:
            if metric_name not in (m1, m2):
                continue
            key1 = f"{m1}:{service}"
            key2 = f"{m2}:{service}"
            buf1 = self._buffers.get(key1)
            buf2 = self._buffers.get(key2)
            if buf1 is None or buf2 is None:
                continue

            min_len = min(len(buf1), len(buf2))
            if min_len < 20:
                continue

            v1 = buf1.values[-min_len:]
            v2 = buf2.values[-min_len:]
            corr = self._rolling_corr(v1, v2, window=20)
            features[f"corr_{m1}_{m2}"] = corr
        return features

    def buffer_length(self, metric_key: str) -> int:
        """Current buffer length for a metric key."""
        buf = self._buffers.get(metric_key)
        return len(buf) if buf else 0

    # ------------------------------------------------------------------
    # Feature computation helpers
    # ------------------------------------------------------------------

    @staticmethod
    def _rolling_stats(values: np.ndarray, window: int) -> dict[str, float]:
        """Rolling statistics for a given window size."""
        w = min(window, len(values))
        slc = values[-w:]
        prefix = f"roll_{window}"

        mean = float(np.mean(slc))
        std = float(np.std(slc, ddof=1)) if w > 1 else 0.0

        return {
            f"{prefix}_mean": mean,
            f"{prefix}_std": std,
            f"{prefix}_min": float(np.min(slc)),
            f"{prefix}_max": float(np.max(slc)),
            f"{prefix}_range": float(np.ptp(slc)),
            f"{prefix}_skew": float(_safe_skew(slc)),
            f"{prefix}_kurtosis": float(_safe_kurtosis(slc)),
            f"{prefix}_zscore": float((slc[-1] - mean) / std) if std > 1e-9 else 0.0,
        }

    @staticmethod
    def _rate_of_change(values: np.ndarray) -> dict[str, float]:
        """First/second order differences and percentage change."""
        if len(values) < 3:
            return {
                "diff_1": 0.0,
                "diff_2": 0.0,
                "pct_change": 0.0,
                "acceleration": 0.0,
            }
        diff1 = float(values[-1] - values[-2])
        diff2 = float(values[-1] - 2 * values[-2] + values[-3])
        prev = values[-2]
        pct = diff1 / prev if abs(prev) > 1e-9 else 0.0
        acceleration = float(diff2)
        return {
            "diff_1": diff1,
            "diff_2": diff2,
            "pct_change": pct,
            "acceleration": acceleration,
        }

    @staticmethod
    def _frequency_features(values: np.ndarray) -> dict[str, float]:
        """FFT-based frequency domain features."""
        n = min(FFT_WINDOW, len(values))
        slc = values[-n:]
        if n < 8:
            return {
                "dominant_freq": 0.0,
                "spectral_energy": 0.0,
                "spectral_entropy": 0.0,
            }

        fft_vals = np.fft.rfft(slc - np.mean(slc))
        magnitudes = np.abs(fft_vals)[1:]  # Skip DC component
        if magnitudes.sum() < 1e-12:
            return {
                "dominant_freq": 0.0,
                "spectral_energy": 0.0,
                "spectral_entropy": 0.0,
            }

        dominant_idx = int(np.argmax(magnitudes))
        freqs = np.fft.rfftfreq(n)[1:]
        dominant_freq = float(freqs[dominant_idx]) if dominant_idx < len(freqs) else 0.0

        spectral_energy = float(np.sum(magnitudes ** 2))

        # Spectral entropy
        normed = magnitudes / magnitudes.sum()
        # Avoid log(0)
        normed = normed[normed > 0]
        spectral_entropy = float(-np.sum(normed * np.log2(normed)))

        return {
            "dominant_freq": dominant_freq,
            "spectral_energy": spectral_energy,
            "spectral_entropy": spectral_entropy,
        }

    @staticmethod
    def _temporal_features(ts: datetime) -> dict[str, float]:
        """Cyclical temporal encodings."""
        hour = ts.hour + ts.minute / 60.0
        dow = ts.weekday()
        return {
            "hour_sin": math.sin(2 * math.pi * hour / 24.0),
            "hour_cos": math.cos(2 * math.pi * hour / 24.0),
            "dow_sin": math.sin(2 * math.pi * dow / 7.0),
            "dow_cos": math.cos(2 * math.pi * dow / 7.0),
            "is_weekend": float(dow >= 5),
            "is_business_hours": float(9 <= hour < 18 and dow < 5),
        }

    @staticmethod
    def _rolling_corr(
        v1: np.ndarray, v2: np.ndarray, window: int = 20
    ) -> float:
        """Rolling Pearson correlation between two series."""
        w = min(window, len(v1), len(v2))
        a, b = v1[-w:], v2[-w:]
        std_a, std_b = np.std(a), np.std(b)
        if std_a < 1e-9 or std_b < 1e-9:
            return 0.0
        return float(np.corrcoef(a, b)[0, 1])


# ---------------------------------------------------------------------------
# Utility functions
# ---------------------------------------------------------------------------

def _safe_skew(arr: np.ndarray) -> float:
    """Compute skewness, returning 0.0 for degenerate cases."""
    n = len(arr)
    if n < 3:
        return 0.0
    mean = np.mean(arr)
    std = np.std(arr, ddof=1)
    if std < 1e-12:
        return 0.0
    return float(np.mean(((arr - mean) / std) ** 3) * (n * n) / ((n - 1) * (n - 2)))


def _safe_kurtosis(arr: np.ndarray) -> float:
    """Compute excess kurtosis, returning 0.0 for degenerate cases."""
    n = len(arr)
    if n < 4:
        return 0.0
    mean = np.mean(arr)
    std = np.std(arr, ddof=1)
    if std < 1e-12:
        return 0.0
    m4 = np.mean((arr - mean) ** 4)
    return float(m4 / (std ** 4) - 3.0)
