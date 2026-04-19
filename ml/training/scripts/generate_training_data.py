#!/usr/bin/env python3
"""
Synthetic Training Data Generator — Self-Healing Infrastructure
================================================================
Generates realistic infrastructure metrics with injected anomalies for
training the Isolation Forest and LSTM Autoencoder models.

Patterns simulated:
  - Diurnal traffic cycles (24h sine wave)
  - Weekly cycles (business hours vs weekends)
  - Micro-bursts and request spikes
  - Gradual resource degradation (memory leaks, disk fill)
  - Correlated metrics (high CPU → high latency)
  - Service-specific baselines

Anomaly types injected:
  - spike, dip, level_shift, trend, oscillation, noise_burst

Output: Parquet files with columns [timestamp, service, metric, value, is_anomaly, anomaly_type]
"""

import json
import logging
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from ml.config import config, DATA_DIR

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Metric baseline profiles (per-service, per-metric)
# ---------------------------------------------------------------------------

SERVICE_PROFILES: dict[str, dict[str, dict]] = {
    "api-gateway": {
        "http_requests_total": {"base": 500, "amplitude": 200, "noise": 0.05},
        "http_request_duration_seconds": {"base": 0.05, "amplitude": 0.02, "noise": 0.1},
        "http_errors_total": {"base": 2, "amplitude": 1, "noise": 0.15},
        "cpu_usage_percent": {"base": 35, "amplitude": 15, "noise": 0.08},
        "memory_usage_bytes": {"base": 512e6, "amplitude": 64e6, "noise": 0.03},
        "goroutines_active": {"base": 120, "amplitude": 40, "noise": 0.1},
        "kafka_consumer_lag": {"base": 0, "amplitude": 0, "noise": 0.0},
        "connection_pool_active": {"base": 45, "amplitude": 20, "noise": 0.08},
        "gc_pause_seconds": {"base": 0.005, "amplitude": 0.002, "noise": 0.15},
        "disk_usage_percent": {"base": 40, "amplitude": 2, "noise": 0.02},
        "open_file_descriptors": {"base": 200, "amplitude": 80, "noise": 0.06},
        "thread_count": {"base": 30, "amplitude": 10, "noise": 0.05},
    },
    "metrics-collector": {
        "http_requests_total": {"base": 100, "amplitude": 30, "noise": 0.04},
        "http_request_duration_seconds": {"base": 0.02, "amplitude": 0.005, "noise": 0.08},
        "http_errors_total": {"base": 0.5, "amplitude": 0.2, "noise": 0.2},
        "cpu_usage_percent": {"base": 25, "amplitude": 10, "noise": 0.06},
        "memory_usage_bytes": {"base": 384e6, "amplitude": 48e6, "noise": 0.04},
        "goroutines_active": {"base": 60, "amplitude": 15, "noise": 0.08},
        "kafka_consumer_lag": {"base": 5, "amplitude": 3, "noise": 0.15},
        "connection_pool_active": {"base": 20, "amplitude": 8, "noise": 0.06},
        "gc_pause_seconds": {"base": 0.003, "amplitude": 0.001, "noise": 0.12},
        "disk_usage_percent": {"base": 35, "amplitude": 1, "noise": 0.01},
        "open_file_descriptors": {"base": 120, "amplitude": 30, "noise": 0.05},
        "thread_count": {"base": 20, "amplitude": 5, "noise": 0.04},
    },
    "anomaly-detector": {
        "http_requests_total": {"base": 80, "amplitude": 20, "noise": 0.05},
        "http_request_duration_seconds": {"base": 0.15, "amplitude": 0.05, "noise": 0.1},
        "http_errors_total": {"base": 1, "amplitude": 0.5, "noise": 0.2},
        "cpu_usage_percent": {"base": 60, "amplitude": 15, "noise": 0.07},
        "memory_usage_bytes": {"base": 1024e6, "amplitude": 256e6, "noise": 0.05},
        "goroutines_active": {"base": 40, "amplitude": 10, "noise": 0.08},
        "kafka_consumer_lag": {"base": 10, "amplitude": 8, "noise": 0.12},
        "connection_pool_active": {"base": 15, "amplitude": 5, "noise": 0.06},
        "gc_pause_seconds": {"base": 0.008, "amplitude": 0.003, "noise": 0.15},
        "disk_usage_percent": {"base": 50, "amplitude": 3, "noise": 0.02},
        "open_file_descriptors": {"base": 90, "amplitude": 20, "noise": 0.06},
        "thread_count": {"base": 25, "amplitude": 8, "noise": 0.05},
    },
    "healing-controller": {
        "http_requests_total": {"base": 20, "amplitude": 5, "noise": 0.06},
        "http_request_duration_seconds": {"base": 0.1, "amplitude": 0.03, "noise": 0.12},
        "http_errors_total": {"base": 0.2, "amplitude": 0.1, "noise": 0.25},
        "cpu_usage_percent": {"base": 15, "amplitude": 8, "noise": 0.08},
        "memory_usage_bytes": {"base": 256e6, "amplitude": 32e6, "noise": 0.04},
        "goroutines_active": {"base": 30, "amplitude": 10, "noise": 0.1},
        "kafka_consumer_lag": {"base": 2, "amplitude": 2, "noise": 0.1},
        "connection_pool_active": {"base": 10, "amplitude": 5, "noise": 0.1},
        "gc_pause_seconds": {"base": 0.004, "amplitude": 0.001, "noise": 0.1},
        "disk_usage_percent": {"base": 30, "amplitude": 1, "noise": 0.01},
        "open_file_descriptors": {"base": 60, "amplitude": 15, "noise": 0.06},
        "thread_count": {"base": 15, "amplitude": 4, "noise": 0.05},
    },
    "notification-service": {
        "http_requests_total": {"base": 40, "amplitude": 15, "noise": 0.06},
        "http_request_duration_seconds": {"base": 0.08, "amplitude": 0.03, "noise": 0.1},
        "http_errors_total": {"base": 0.5, "amplitude": 0.3, "noise": 0.2},
        "cpu_usage_percent": {"base": 10, "amplitude": 5, "noise": 0.06},
        "memory_usage_bytes": {"base": 192e6, "amplitude": 24e6, "noise": 0.04},
        "goroutines_active": {"base": 25, "amplitude": 8, "noise": 0.08},
        "kafka_consumer_lag": {"base": 3, "amplitude": 2, "noise": 0.1},
        "connection_pool_active": {"base": 12, "amplitude": 6, "noise": 0.08},
        "gc_pause_seconds": {"base": 0.002, "amplitude": 0.001, "noise": 0.1},
        "disk_usage_percent": {"base": 25, "amplitude": 1, "noise": 0.01},
        "open_file_descriptors": {"base": 50, "amplitude": 12, "noise": 0.05},
        "thread_count": {"base": 12, "amplitude": 3, "noise": 0.04},
    },
    "cost-optimizer": {
        "http_requests_total": {"base": 10, "amplitude": 3, "noise": 0.08},
        "http_request_duration_seconds": {"base": 0.5, "amplitude": 0.2, "noise": 0.1},
        "http_errors_total": {"base": 0.1, "amplitude": 0.05, "noise": 0.3},
        "cpu_usage_percent": {"base": 20, "amplitude": 10, "noise": 0.06},
        "memory_usage_bytes": {"base": 320e6, "amplitude": 40e6, "noise": 0.03},
        "goroutines_active": {"base": 15, "amplitude": 5, "noise": 0.08},
        "kafka_consumer_lag": {"base": 0, "amplitude": 0, "noise": 0.0},
        "connection_pool_active": {"base": 8, "amplitude": 3, "noise": 0.06},
        "gc_pause_seconds": {"base": 0.003, "amplitude": 0.001, "noise": 0.1},
        "disk_usage_percent": {"base": 45, "amplitude": 2, "noise": 0.02},
        "open_file_descriptors": {"base": 40, "amplitude": 10, "noise": 0.05},
        "thread_count": {"base": 10, "amplitude": 3, "noise": 0.04},
    },
}


# ---------------------------------------------------------------------------
# Temporal patterns
# ---------------------------------------------------------------------------

def _diurnal_factor(hour: float) -> float:
    """24-hour traffic cycle peaking at 14:00 UTC, trough at 04:00."""
    return 0.5 + 0.5 * np.sin(2 * np.pi * (hour - 4) / 24)


def _weekly_factor(day_of_week: int) -> float:
    """Weekend traffic is ~60% of weekday."""
    return 0.6 if day_of_week >= 5 else 1.0


def _generate_base_signal(
    n_points: int,
    profile: dict,
    timestamps: np.ndarray,
    rng: np.random.Generator,
) -> np.ndarray:
    """Generate a realistic metric time series with temporal patterns."""
    base = profile["base"]
    amplitude = profile["amplitude"]
    noise_std = profile["noise"]

    hours = np.array([(t.hour + t.minute / 60) for t in timestamps])
    days = np.array([t.weekday() for t in timestamps])

    diurnal = np.array([_diurnal_factor(h) for h in hours])
    weekly = np.array([_weekly_factor(d) for d in days])

    signal = base + amplitude * diurnal * weekly

    # Add colored noise (autocorrelated) for realism
    white = rng.normal(0, 1, n_points)
    alpha = 0.85
    colored = np.zeros(n_points)
    colored[0] = white[0]
    for i in range(1, n_points):
        colored[i] = alpha * colored[i - 1] + (1 - alpha) * white[i]

    signal += signal * noise_std * colored

    # Ensure non-negative for count/percent metrics
    signal = np.maximum(signal, 0)
    return signal


# ---------------------------------------------------------------------------
# Anomaly injection
# ---------------------------------------------------------------------------

def _inject_spike(signal: np.ndarray, start: int, length: int, rng: np.random.Generator) -> np.ndarray:
    """Sudden increase (2–5x baseline)."""
    magnitude = rng.uniform(2.0, 5.0)
    end = min(start + length, len(signal))
    signal[start:end] *= magnitude
    return signal


def _inject_dip(signal: np.ndarray, start: int, length: int, rng: np.random.Generator) -> np.ndarray:
    """Sudden decrease (drop to 10–30% of baseline)."""
    factor = rng.uniform(0.1, 0.3)
    end = min(start + length, len(signal))
    signal[start:end] *= factor
    return signal


def _inject_level_shift(signal: np.ndarray, start: int, _length: int, rng: np.random.Generator) -> np.ndarray:
    """Permanent baseline change (1.5–3x shift from start onwards)."""
    shift = rng.uniform(1.5, 3.0)
    if rng.random() > 0.5:
        signal[start:] *= shift
    else:
        signal[start:] *= 1.0 / shift
    return signal


def _inject_trend(signal: np.ndarray, start: int, length: int, rng: np.random.Generator) -> np.ndarray:
    """Gradual increase (e.g., memory leak) over the anomaly window."""
    end = min(start + length, len(signal))
    trend = np.linspace(1.0, rng.uniform(2.0, 4.0), end - start)
    signal[start:end] *= trend
    return signal


def _inject_oscillation(signal: np.ndarray, start: int, length: int, rng: np.random.Generator) -> np.ndarray:
    """Periodic anomalous oscillation (high frequency)."""
    end = min(start + length, len(signal))
    freq = rng.uniform(0.1, 0.5)
    amplitude = np.mean(signal[start:end]) * rng.uniform(0.3, 0.8)
    t = np.arange(end - start)
    signal[start:end] += amplitude * np.sin(2 * np.pi * freq * t)
    return signal


def _inject_noise_burst(signal: np.ndarray, start: int, length: int, rng: np.random.Generator) -> np.ndarray:
    """Sudden variance increase (noisy signal)."""
    end = min(start + length, len(signal))
    burst = rng.normal(0, np.std(signal) * rng.uniform(3.0, 8.0), end - start)
    signal[start:end] += burst
    signal[start:end] = np.maximum(signal[start:end], 0)
    return signal


ANOMALY_INJECTORS = {
    "spike": _inject_spike,
    "dip": _inject_dip,
    "level_shift": _inject_level_shift,
    "trend": _inject_trend,
    "oscillation": _inject_oscillation,
    "noise_burst": _inject_noise_burst,
}


def _inject_anomalies(
    signal: np.ndarray,
    n_points: int,
    cfg: "TrainingDataConfig",
    rng: np.random.Generator,
) -> tuple[np.ndarray, np.ndarray, list[str]]:
    """Inject anomalies into a signal; return modified signal, labels, types."""
    from ml.config import TrainingDataConfig  # noqa: F811 — type hint only

    labels = np.zeros(n_points, dtype=np.int8)
    types = ["normal"] * n_points

    n_anomalies = max(1, int(n_points * cfg.anomaly_fraction / 200))

    for _ in range(n_anomalies):
        atype = rng.choice(list(cfg.anomaly_types))
        length = rng.integers(20, 240)  # 5 min to 1 hour at 15s intervals
        start = rng.integers(0, max(1, n_points - length))
        end = min(start + length, n_points)

        injector = ANOMALY_INJECTORS[atype]
        signal = injector(signal.copy(), start, length, rng)
        labels[start:end] = 1
        for i in range(start, end):
            types[i] = atype

    return signal, labels, types


# ---------------------------------------------------------------------------
# Correlated metric anomalies
# ---------------------------------------------------------------------------

def _correlate_anomalies(
    service_data: dict[str, tuple[np.ndarray, np.ndarray, list[str]]],
) -> dict[str, tuple[np.ndarray, np.ndarray, list[str]]]:
    """
    When CPU spikes, correlate with latency increase.
    When memory grows, correlate with GC pause increase.
    """
    correlation_map = {
        "cpu_usage_percent": ("http_request_duration_seconds", 0.6),
        "memory_usage_bytes": ("gc_pause_seconds", 0.5),
        "http_requests_total": ("connection_pool_active", 0.4),
        "kafka_consumer_lag": ("http_request_duration_seconds", 0.3),
    }

    for source_metric, (target_metric, factor) in correlation_map.items():
        if source_metric not in service_data or target_metric not in service_data:
            continue

        src_signal, src_labels, _ = service_data[source_metric]
        tgt_signal, tgt_labels, tgt_types = service_data[target_metric]

        anomaly_mask = src_labels == 1
        if not np.any(anomaly_mask):
            continue

        src_mean = np.mean(src_signal[~anomaly_mask]) if np.any(~anomaly_mask) else np.mean(src_signal)
        deviation = (src_signal - src_mean) / (src_mean + 1e-9)
        tgt_signal[anomaly_mask] *= 1 + factor * np.abs(deviation[anomaly_mask])
        tgt_labels[anomaly_mask] = 1
        for i in np.where(anomaly_mask)[0]:
            if tgt_types[i] == "normal":
                tgt_types[i] = "correlated"

        service_data[target_metric] = (tgt_signal, tgt_labels, tgt_types)

    return service_data


# ---------------------------------------------------------------------------
# Main generator
# ---------------------------------------------------------------------------

def generate_training_data(
    output_dir: Path | None = None,
    cfg: "PipelineConfig | None" = None,
) -> pd.DataFrame:
    """Generate synthetic training data and write to Parquet."""
    if cfg is None:
        cfg = config
    if output_dir is None:
        output_dir = DATA_DIR

    output_dir.mkdir(parents=True, exist_ok=True)
    tcfg = cfg.training_data
    rng = np.random.default_rng(tcfg.random_seed)

    n_points = (tcfg.duration_hours * 3600) // tcfg.metric_interval_seconds
    start_time = datetime(2026, 1, 1, tzinfo=timezone.utc)
    timestamps = [
        start_time + timedelta(seconds=i * tcfg.metric_interval_seconds)
        for i in range(n_points)
    ]
    ts_array = np.array(timestamps, dtype="datetime64[ns]")

    all_records: list[dict] = []
    anomaly_summary: dict[str, int] = {}

    for service in tcfg.services:
        logger.info("Generating data for service=%s (%d points)", service, n_points)
        profiles = SERVICE_PROFILES.get(service)
        if profiles is None:
            continue

        # Generate per-metric signals
        service_data: dict[str, tuple[np.ndarray, np.ndarray, list[str]]] = {}

        for metric in tcfg.metrics:
            profile = profiles.get(metric)
            if profile is None:
                continue

            signal = _generate_base_signal(n_points, profile, timestamps, rng)
            signal, labels, types = _inject_anomalies(signal, n_points, tcfg, rng)
            service_data[metric] = (signal, labels, types)

        # Apply cross-metric correlations
        service_data = _correlate_anomalies(service_data)

        # Collect records
        for metric, (signal, labels, types) in service_data.items():
            n_anom = int(np.sum(labels))
            anomaly_summary[f"{service}/{metric}"] = n_anom

            for i in range(n_points):
                all_records.append({
                    "timestamp": timestamps[i],
                    "service": service,
                    "metric": metric,
                    "value": float(signal[i]),
                    "is_anomaly": int(labels[i]),
                    "anomaly_type": types[i],
                })

    df = pd.DataFrame(all_records)
    df["timestamp"] = pd.to_datetime(df["timestamp"], utc=True)

    # Write outputs
    parquet_path = output_dir / "training_data.parquet"
    df.to_parquet(parquet_path, engine="pyarrow", index=False)
    logger.info("Wrote %d records to %s", len(df), parquet_path)

    # Summary
    summary = {
        "total_records": len(df),
        "total_anomalies": int(df["is_anomaly"].sum()),
        "anomaly_rate": float(df["is_anomaly"].mean()),
        "services": list(tcfg.services),
        "metrics": list(tcfg.metrics),
        "duration_hours": tcfg.duration_hours,
        "per_series_anomalies": anomaly_summary,
    }
    summary_path = output_dir / "data_summary.json"
    summary_path.write_text(json.dumps(summary, indent=2, default=str))
    logger.info(
        "Summary: %d total, %d anomalies (%.2f%%)",
        summary["total_records"],
        summary["total_anomalies"],
        summary["anomaly_rate"] * 100,
    )

    return df


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    generate_training_data()
