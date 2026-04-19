#!/usr/bin/env python3
"""
Feature Engineering Pipeline — Self-Healing Infrastructure
============================================================
Transforms raw metric time-series into ML-ready feature vectors for both
Isolation Forest (point features) and LSTM Autoencoder (sequence features).

Feature categories:
  1. Statistical features (rolling windows)
  2. Rate-of-change features
  3. Frequency-domain features
  4. Cross-metric correlation features
  5. Temporal context features
"""

import json
import logging
import sys
from pathlib import Path

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from ml.config import config, DATA_DIR

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Rolling window statistics
# ---------------------------------------------------------------------------

def _rolling_stats(series: pd.Series, windows: tuple[int, ...] = (20, 60, 240)) -> pd.DataFrame:
    """Compute rolling mean, std, min, max, skew, kurtosis over multiple windows."""
    features = {}
    for w in windows:
        r = series.rolling(window=w, min_periods=1)
        features[f"mean_{w}"] = r.mean()
        features[f"std_{w}"] = r.std().fillna(0)
        features[f"min_{w}"] = r.min()
        features[f"max_{w}"] = r.max()
        features[f"range_{w}"] = features[f"max_{w}"] - features[f"min_{w}"]
        features[f"skew_{w}"] = r.skew().fillna(0)
        features[f"kurtosis_{w}"] = r.kurt().fillna(0)
        # Z-score relative to rolling window
        features[f"zscore_{w}"] = (
            (series - features[f"mean_{w}"]) / (features[f"std_{w}"] + 1e-9)
        )
    return pd.DataFrame(features, index=series.index)


# ---------------------------------------------------------------------------
# Rate of change features
# ---------------------------------------------------------------------------

def _rate_of_change(series: pd.Series) -> pd.DataFrame:
    """First and second derivatives, percent change."""
    features = {}
    features["diff_1"] = series.diff(1).fillna(0)
    features["diff_2"] = series.diff(2).fillna(0)
    features["pct_change"] = series.pct_change(1).fillna(0).replace([np.inf, -np.inf], 0)
    features["acceleration"] = features["diff_1"] - pd.Series(features["diff_1"]).shift(1).fillna(0)
    return pd.DataFrame(features, index=series.index)


# ---------------------------------------------------------------------------
# Frequency-domain features (lightweight FFT summary)
# ---------------------------------------------------------------------------

def _frequency_features(series: pd.Series, window: int = 60) -> pd.DataFrame:
    """Rolling FFT to capture dominant frequency and spectral energy."""
    n = len(series)
    dom_freq = np.zeros(n)
    spectral_energy = np.zeros(n)
    spectral_entropy = np.zeros(n)

    values = series.values
    for i in range(window, n):
        segment = values[i - window : i]
        segment = segment - np.mean(segment)
        fft = np.fft.rfft(segment)
        magnitudes = np.abs(fft[1:])  # skip DC component

        if magnitudes.sum() > 0:
            freqs = np.fft.rfftfreq(window)[1:]
            dom_freq[i] = freqs[np.argmax(magnitudes)]
            spectral_energy[i] = np.sum(magnitudes ** 2)
            probs = magnitudes / magnitudes.sum()
            probs = probs[probs > 0]
            spectral_entropy[i] = -np.sum(probs * np.log2(probs))

    return pd.DataFrame({
        "dominant_freq": dom_freq,
        "spectral_energy": spectral_energy,
        "spectral_entropy": spectral_entropy,
    }, index=series.index)


# ---------------------------------------------------------------------------
# Temporal context features
# ---------------------------------------------------------------------------

def _temporal_features(timestamps: pd.Series) -> pd.DataFrame:
    """Time-of-day and day-of-week encoding."""
    ts = pd.to_datetime(timestamps)
    hour = ts.dt.hour + ts.dt.minute / 60
    dow = ts.dt.dayofweek

    return pd.DataFrame({
        "hour_sin": np.sin(2 * np.pi * hour / 24),
        "hour_cos": np.cos(2 * np.pi * hour / 24),
        "dow_sin": np.sin(2 * np.pi * dow / 7),
        "dow_cos": np.cos(2 * np.pi * dow / 7),
        "is_weekend": (dow >= 5).astype(np.float32),
        "is_business_hours": ((hour >= 8) & (hour <= 18) & (dow < 5)).astype(np.float32),
    }, index=timestamps.index)


# ---------------------------------------------------------------------------
# Cross-metric correlation features
# ---------------------------------------------------------------------------

def _cross_metric_features(
    pivoted: pd.DataFrame,
    metric_pairs: list[tuple[str, str]] | None = None,
    window: int = 60,
) -> pd.DataFrame:
    """Rolling correlation between selected metric pairs."""
    if metric_pairs is None:
        metric_pairs = [
            ("cpu_usage_percent", "http_request_duration_seconds"),
            ("memory_usage_bytes", "gc_pause_seconds"),
            ("http_requests_total", "connection_pool_active"),
            ("kafka_consumer_lag", "http_request_duration_seconds"),
            ("cpu_usage_percent", "memory_usage_bytes"),
            ("http_requests_total", "http_errors_total"),
        ]

    features = {}
    for m1, m2 in metric_pairs:
        if m1 in pivoted.columns and m2 in pivoted.columns:
            corr = pivoted[m1].rolling(window, min_periods=1).corr(pivoted[m2]).fillna(0)
            features[f"corr_{m1}__{m2}"] = corr

    return pd.DataFrame(features, index=pivoted.index)


# ---------------------------------------------------------------------------
# Main: Build feature matrix
# ---------------------------------------------------------------------------

def build_features(
    input_path: Path | None = None,
    output_dir: Path | None = None,
    cfg: "PipelineConfig | None" = None,
) -> dict[str, pd.DataFrame]:
    """
    Build feature matrices from raw training data.

    Returns:
        dict with keys:
            "isolation_forest" — (n_samples, n_features) flat feature matrix
            "lstm_sequences"   — (n_samples, seq_len, n_features) numpy array saved as .npy
            "labels"           — (n_samples,) anomaly labels
    """
    if cfg is None:
        cfg = config
    if output_dir is None:
        output_dir = DATA_DIR / "features"
    if input_path is None:
        input_path = DATA_DIR / "training_data.parquet"

    output_dir.mkdir(parents=True, exist_ok=True)
    df = pd.read_parquet(input_path)
    logger.info("Loaded %d records from %s", len(df), input_path)

    results = {}

    for service in df["service"].unique():
        logger.info("Building features for service=%s", service)
        svc_df = df[df["service"] == service].copy()

        # Pivot: rows=timestamps, columns=metrics, values=value
        pivoted = svc_df.pivot_table(
            index="timestamp", columns="metric", values="value", aggfunc="first"
        ).sort_index()
        pivoted = pivoted.fillna(method="ffill").fillna(0)

        # Labels: anomaly if ANY metric is anomalous at that timestamp
        labels_df = svc_df.pivot_table(
            index="timestamp", columns="metric", values="is_anomaly", aggfunc="max"
        ).sort_index().fillna(0)
        labels = labels_df.max(axis=1).astype(int)

        # --- Build Isolation Forest features ---
        if_features = []

        # Per-metric features
        for metric in pivoted.columns:
            stats = _rolling_stats(pivoted[metric])
            stats.columns = [f"{metric}__{c}" for c in stats.columns]
            if_features.append(stats)

            roc = _rate_of_change(pivoted[metric])
            roc.columns = [f"{metric}__{c}" for c in roc.columns]
            if_features.append(roc)

        # Frequency features (for selected metrics)
        freq_metrics = ["cpu_usage_percent", "http_requests_total", "memory_usage_bytes"]
        for metric in freq_metrics:
            if metric in pivoted.columns:
                freq = _frequency_features(pivoted[metric])
                freq.columns = [f"{metric}__{c}" for c in freq.columns]
                if_features.append(freq)

        # Temporal features
        temporal = _temporal_features(pivoted.index.to_series().reset_index(drop=True))
        temporal.index = pivoted.index
        if_features.append(temporal)

        # Cross-metric correlations
        cross = _cross_metric_features(pivoted)
        if_features.append(cross)

        # Combine
        if_matrix = pd.concat(if_features, axis=1).fillna(0)
        if_matrix = if_matrix.replace([np.inf, -np.inf], 0)

        # --- Build LSTM sequences ---
        seq_len = cfg.lstm.sequence_length
        n_features = len(pivoted.columns)

        # Normalize pivoted values per metric (z-score)
        normalized = (pivoted - pivoted.mean()) / (pivoted.std() + 1e-9)

        sequences = []
        seq_labels = []
        n = len(normalized)
        for i in range(seq_len, n):
            window = normalized.iloc[i - seq_len : i].values
            sequences.append(window)
            seq_labels.append(labels.iloc[i])

        sequences_array = np.array(sequences, dtype=np.float32)
        seq_labels_array = np.array(seq_labels, dtype=np.int8)

        # Align IF features with LSTM (trim first seq_len rows)
        if_aligned = if_matrix.iloc[seq_len:].reset_index(drop=True)
        labels_aligned = labels.iloc[seq_len:].reset_index(drop=True)

        # --- Save outputs ---
        svc_dir = output_dir / service
        svc_dir.mkdir(parents=True, exist_ok=True)

        if_aligned.to_parquet(svc_dir / "isolation_forest_features.parquet", index=False)
        np.save(svc_dir / "lstm_sequences.npy", sequences_array)
        np.save(svc_dir / "lstm_labels.npy", seq_labels_array)
        labels_aligned.to_frame("is_anomaly").to_parquet(svc_dir / "labels.parquet", index=False)

        # Feature metadata
        metadata = {
            "service": service,
            "n_samples": len(if_aligned),
            "n_if_features": if_aligned.shape[1],
            "n_lstm_features": n_features,
            "sequence_length": seq_len,
            "anomaly_rate": float(labels_aligned.mean()),
            "feature_names": list(if_aligned.columns),
            "metric_names": list(pivoted.columns),
        }
        (svc_dir / "feature_metadata.json").write_text(json.dumps(metadata, indent=2))

        logger.info(
            "  service=%s: IF features=%s, LSTM sequences=%s, anomaly_rate=%.3f",
            service, if_aligned.shape, sequences_array.shape, metadata["anomaly_rate"],
        )

        results[service] = {
            "isolation_forest": if_aligned,
            "lstm_sequences": sequences_array,
            "lstm_labels": seq_labels_array,
            "labels": labels_aligned,
        }

    logger.info("Feature engineering complete for %d services", len(results))
    return results


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    build_features()
