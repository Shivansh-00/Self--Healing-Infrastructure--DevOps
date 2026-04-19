"""
Online Normalizer — Streaming feature normalization with Welford's algorithm.

Maintains running mean/variance statistics so that features can be z-score
normalized at serving time without re-computing global statistics.
Supports periodic snapshot/restore so that stats survive pod restarts.
"""

from __future__ import annotations

import json
import math
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import numpy as np

from shared.logging import get_logger

logger = get_logger(__name__)


@dataclass
class _WelfordState:
    """Per-feature Welford online mean/variance accumulator."""

    count: int = 0
    mean: float = 0.0
    m2: float = 0.0  # Sum of squares of differences from the mean

    @property
    def variance(self) -> float:
        if self.count < 2:
            return 1.0
        return self.m2 / (self.count - 1)

    @property
    def std(self) -> float:
        return math.sqrt(self.variance)

    def update(self, value: float) -> None:
        self.count += 1
        delta = value - self.mean
        self.mean += delta / self.count
        delta2 = value - self.mean
        self.m2 += delta * delta2

    def to_dict(self) -> dict[str, Any]:
        return {"count": self.count, "mean": self.mean, "m2": self.m2}

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> _WelfordState:
        return cls(count=data["count"], mean=data["mean"], m2=data["m2"])


class OnlineNormalizer:
    """
    Streaming Z-score normalizer using Welford's online algorithm.

    Usage:
        normalizer = OnlineNormalizer()

        # During warm-up / training, accumulate statistics:
        normalizer.partial_fit(feature_dict)

        # At serving time, normalize features:
        normed = normalizer.transform(feature_dict)

        # Or combined:
        normed = normalizer.fit_transform(feature_dict)
    """

    def __init__(self, clip_value: float = 5.0) -> None:
        self._states: dict[str, _WelfordState] = {}
        self._clip = clip_value

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def partial_fit(self, features: dict[str, float]) -> None:
        """Update running statistics with a new observation."""
        for name, value in features.items():
            if name not in self._states:
                self._states[name] = _WelfordState()
            self._states[name].update(value)

    def transform(self, features: dict[str, float]) -> dict[str, float]:
        """Z-score normalize features using accumulated statistics."""
        result: dict[str, float] = {}
        for name, value in features.items():
            state = self._states.get(name)
            if state is None or state.count < 10:
                # Not enough data — pass through raw
                result[name] = value
            else:
                std = state.std
                if std < 1e-12:
                    result[name] = 0.0
                else:
                    z = (value - state.mean) / std
                    result[name] = float(np.clip(z, -self._clip, self._clip))
        return result

    def fit_transform(self, features: dict[str, float]) -> dict[str, float]:
        """Shortcut: update stats then normalize."""
        self.partial_fit(features)
        return self.transform(features)

    def transform_array(self, feature_names: list[str], values: np.ndarray) -> np.ndarray:
        """
        Normalize a numpy array given an ordered list of feature names.

        Args:
            feature_names: ordered feature names matching columns of *values*
            values: 1-D or 2-D array (samples x features)

        Returns:
            Normalized array of same shape.
        """
        result = values.copy().astype(np.float64)
        if result.ndim == 1:
            result = result.reshape(1, -1)

        for col_idx, name in enumerate(feature_names):
            state = self._states.get(name)
            if state is None or state.count < 10:
                continue
            std = state.std
            if std < 1e-12:
                result[:, col_idx] = 0.0
            else:
                result[:, col_idx] = np.clip(
                    (result[:, col_idx] - state.mean) / std,
                    -self._clip,
                    self._clip,
                )

        return result.squeeze()

    # ------------------------------------------------------------------
    # Persistence
    # ------------------------------------------------------------------

    def save(self, path: str | Path) -> None:
        """Serialize statistics to JSON."""
        path = Path(path)
        path.parent.mkdir(parents=True, exist_ok=True)
        data = {name: state.to_dict() for name, state in self._states.items()}
        path.write_text(json.dumps(data, indent=2))
        logger.info("normalizer_saved", path=str(path), n_features=len(data))

    def load(self, path: str | Path) -> None:
        """Restore statistics from JSON."""
        path = Path(path)
        if not path.exists():
            logger.warning("normalizer_file_not_found", path=str(path))
            return
        data = json.loads(path.read_text())
        self._states = {
            name: _WelfordState.from_dict(s) for name, s in data.items()
        }
        logger.info("normalizer_loaded", path=str(path), n_features=len(self._states))

    # ------------------------------------------------------------------
    # Introspection
    # ------------------------------------------------------------------

    @property
    def feature_names(self) -> list[str]:
        return sorted(self._states.keys())

    @property
    def n_features(self) -> int:
        return len(self._states)

    def stats(self) -> dict[str, dict[str, float]]:
        """Return human-readable statistics per feature."""
        return {
            name: {
                "count": state.count,
                "mean": round(state.mean, 6),
                "std": round(state.std, 6),
                "variance": round(state.variance, 6),
            }
            for name, state in sorted(self._states.items())
        }
