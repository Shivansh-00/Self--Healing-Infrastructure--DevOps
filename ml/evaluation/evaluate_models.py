#!/usr/bin/env python3
"""
Model Evaluation Framework — Self-Healing Infrastructure
========================================================
Comprehensive evaluation suite for both Isolation Forest and LSTM
Autoencoder models. Produces:
  - Classification metrics (P/R/F1, AUC-ROC, AP)
  - Threshold sweep analysis
  - Per-service comparison
  - Ensemble evaluation (IF + LSTM combined)
  - Latency benchmarks
  - Drift detection baseline
  - HTML/JSON evaluation report
"""

import json
import logging
import sys
import time
from dataclasses import dataclass, field
from pathlib import Path

import joblib
import numpy as np
import pandas as pd
from scipy.stats import ks_2samp
from sklearn.metrics import (
    average_precision_score,
    classification_report,
    confusion_matrix,
    f1_score,
    matthews_corrcoef,
    precision_recall_curve,
    roc_auc_score,
    roc_curve,
)

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from ml.config import config, DATA_DIR, MODELS_DIR, EVALUATION_DIR

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Data types
# ---------------------------------------------------------------------------

@dataclass
class ModelMetrics:
    """Full evaluation metrics for a single model."""
    model_type: str
    service: str
    precision: float = 0.0
    recall: float = 0.0
    f1: float = 0.0
    auc_roc: float = 0.0
    average_precision: float = 0.0
    mcc: float = 0.0
    confusion: dict = field(default_factory=dict)
    optimal_threshold: float = 0.0
    latency_p50_ms: float = 0.0
    latency_p90_ms: float = 0.0
    latency_p99_ms: float = 0.0
    threshold_sweep: list = field(default_factory=list)


# ---------------------------------------------------------------------------
# Score computation
# ---------------------------------------------------------------------------

def _compute_if_scores(model_dir: Path, X_scaled: np.ndarray) -> np.ndarray:
    """Compute Isolation Forest anomaly scores."""
    model = joblib.load(model_dir / "model.joblib")
    raw_scores = -model.score_samples(X_scaled)
    return (raw_scores - raw_scores.min()) / (raw_scores.max() - raw_scores.min() + 1e-9)


def _compute_lstm_scores(model_dir: Path, X_sequences: np.ndarray) -> np.ndarray:
    """Compute LSTM Autoencoder reconstruction error scores."""
    import tensorflow as tf
    model = tf.keras.models.load_model(model_dir / "model.keras")
    reconstructed = model.predict(X_sequences, verbose=0)
    mse_per_sample = np.mean(np.square(X_sequences - reconstructed), axis=(1, 2))
    tf.keras.backend.clear_session()
    return mse_per_sample


# ---------------------------------------------------------------------------
# Threshold sweep
# ---------------------------------------------------------------------------

def _sweep_thresholds(y_true: np.ndarray, scores: np.ndarray, n_steps: int = 100) -> list:
    """Sweep thresholds and compute metrics at each point."""
    thresholds = np.linspace(scores.min(), scores.max(), n_steps)
    sweep = []
    for t in thresholds:
        y_pred = (scores >= t).astype(int)
        tp = int(((y_pred == 1) & (y_true == 1)).sum())
        fp = int(((y_pred == 1) & (y_true == 0)).sum())
        fn = int(((y_pred == 0) & (y_true == 1)).sum())
        tn = int(((y_pred == 0) & (y_true == 0)).sum())
        prec = tp / (tp + fp) if (tp + fp) > 0 else 0
        rec = tp / (tp + fn) if (tp + fn) > 0 else 0
        f = 2 * prec * rec / (prec + rec) if (prec + rec) > 0 else 0
        sweep.append({
            "threshold": float(t),
            "precision": prec,
            "recall": rec,
            "f1": f,
            "tp": tp, "fp": fp, "fn": fn, "tn": tn,
            "fpr": fp / (fp + tn) if (fp + tn) > 0 else 0,
        })
    return sweep


# ---------------------------------------------------------------------------
# Single model evaluation
# ---------------------------------------------------------------------------

def evaluate_model(
    model_type: str,
    service: str,
    scores: np.ndarray,
    y_true: np.ndarray,
    threshold: float | None = None,
    n_sweep_steps: int = 100,
) -> ModelMetrics:
    """Evaluate a single model and return full metrics."""
    m = ModelMetrics(model_type=model_type, service=service)

    # Threshold sweep
    m.threshold_sweep = _sweep_thresholds(y_true, scores, n_sweep_steps)

    # Find optimal threshold (max F1) if not provided
    if threshold is None:
        best = max(m.threshold_sweep, key=lambda x: x["f1"])
        threshold = best["threshold"]
    m.optimal_threshold = threshold

    y_pred = (scores >= threshold).astype(int)

    # Classification metrics
    report = classification_report(y_true, y_pred, output_dict=True, zero_division=0)
    m.precision = report.get("1", {}).get("precision", 0)
    m.recall = report.get("1", {}).get("recall", 0)
    m.f1 = float(f1_score(y_true, y_pred, zero_division=0))
    m.mcc = float(matthews_corrcoef(y_true, y_pred))

    if y_true.sum() > 0:
        m.auc_roc = float(roc_auc_score(y_true, scores))
        m.average_precision = float(average_precision_score(y_true, scores))

    cm = confusion_matrix(y_true, y_pred)
    m.confusion = {
        "tn": int(cm[0, 0]),
        "fp": int(cm[0, 1]),
        "fn": int(cm[1, 0]),
        "tp": int(cm[1, 1]),
    }

    return m


# ---------------------------------------------------------------------------
# Ensemble evaluation
# ---------------------------------------------------------------------------

def evaluate_ensemble(
    if_scores: np.ndarray,
    lstm_scores: np.ndarray,
    y_true: np.ndarray,
    service: str,
    if_weight: float = 0.5,
    strategies: list[str] | None = None,
) -> dict:
    """
    Evaluate multiple ensemble strategies.

    Strategies:
      - "weighted_avg": weighted average of normalized scores
      - "max": max of normalized scores (union / OR-logic)
      - "min": min of normalized scores (intersection / AND-logic)
      - "voting": majority voting at individual optimal thresholds
    """
    if strategies is None:
        strategies = ["weighted_avg", "max", "min", "voting"]

    # Normalize each to [0, 1]
    if_norm = (if_scores - if_scores.min()) / (if_scores.max() - if_scores.min() + 1e-9)
    lstm_norm = (lstm_scores - lstm_scores.min()) / (lstm_scores.max() - lstm_scores.min() + 1e-9)

    results = {}

    for strategy in strategies:
        if strategy == "weighted_avg":
            combined = if_weight * if_norm + (1 - if_weight) * lstm_norm
        elif strategy == "max":
            combined = np.maximum(if_norm, lstm_norm)
        elif strategy == "min":
            combined = np.minimum(if_norm, lstm_norm)
        elif strategy == "voting":
            # Each model votes at its optimal threshold
            if_best_t = _find_optimal_threshold(y_true, if_norm)
            lstm_best_t = _find_optimal_threshold(y_true, lstm_norm)
            combined = ((if_norm >= if_best_t).astype(float) + (lstm_norm >= lstm_best_t).astype(float)) / 2
        else:
            continue

        m = evaluate_model(f"ensemble_{strategy}", service, combined, y_true)
        results[strategy] = {
            "f1": m.f1,
            "precision": m.precision,
            "recall": m.recall,
            "auc_roc": m.auc_roc,
            "average_precision": m.average_precision,
            "mcc": m.mcc,
            "optimal_threshold": m.optimal_threshold,
        }

    return results


def _find_optimal_threshold(y_true: np.ndarray, scores: np.ndarray) -> float:
    """Find threshold that maximizes F1."""
    precision, recall, thresholds = precision_recall_curve(y_true, scores)
    f1_scores = 2 * precision * recall / (precision + recall + 1e-9)
    best_idx = np.argmax(f1_scores)
    return float(thresholds[best_idx]) if best_idx < len(thresholds) else 0.5


# ---------------------------------------------------------------------------
# Drift detection baseline
# ---------------------------------------------------------------------------

def compute_drift_baseline(
    train_scores: np.ndarray,
    test_scores: np.ndarray,
) -> dict:
    """
    Compute KS-test statistics for model drift detection.
    Returns baseline stats that can be compared against future predictions.
    """
    ks_stat, ks_pvalue = ks_2samp(train_scores, test_scores)
    return {
        "ks_statistic": float(ks_stat),
        "ks_pvalue": float(ks_pvalue),
        "drift_detected": ks_pvalue < 0.01,
        "train_distribution": {
            "mean": float(np.mean(train_scores)),
            "std": float(np.std(train_scores)),
            "p50": float(np.percentile(train_scores, 50)),
            "p95": float(np.percentile(train_scores, 95)),
            "p99": float(np.percentile(train_scores, 99)),
        },
        "test_distribution": {
            "mean": float(np.mean(test_scores)),
            "std": float(np.std(test_scores)),
            "p50": float(np.percentile(test_scores, 50)),
            "p95": float(np.percentile(test_scores, 95)),
            "p99": float(np.percentile(test_scores, 99)),
        },
    }


# ---------------------------------------------------------------------------
# Full evaluation pipeline
# ---------------------------------------------------------------------------

def run_evaluation(
    features_dir: Path | None = None,
    models_dir: Path | None = None,
    output_dir: Path | None = None,
    cfg=None,
) -> dict:
    """
    Run full evaluation across all services for both IF and LSTM models.
    Produces JSON report + per-service comparison.
    """
    if cfg is None:
        cfg = config
    if features_dir is None:
        features_dir = DATA_DIR / "features"
    if models_dir is None:
        models_dir = MODELS_DIR
    if output_dir is None:
        output_dir = EVALUATION_DIR

    output_dir.mkdir(parents=True, exist_ok=True)

    services = [d.name for d in features_dir.iterdir() if d.is_dir()]
    full_report = {"services": {}, "summary": {}}

    for svc in services:
        logger.info("Evaluating models for service=%s", svc)
        svc_dir = features_dir / svc
        svc_report = {}

        # Load test data
        X_if = pd.read_parquet(svc_dir / "isolation_forest_features.parquet").values
        X_lstm = np.load(svc_dir / "lstm_sequences.npy")
        y_all = pd.read_parquet(svc_dir / "labels.parquet")["is_anomaly"].values

        # Isolation Forest evaluation
        if_model_dir = models_dir / "isolation_forest" / svc
        if if_model_dir.exists():
            scaler = joblib.load(if_model_dir / "scaler.joblib")
            X_if_scaled = scaler.transform(X_if)

            split_idx = int(len(X_if_scaled) * 0.8)
            X_if_test = X_if_scaled[split_idx:]
            y_if_test = y_all[split_idx:]

            if_scores = _compute_if_scores(if_model_dir, X_if_test)

            # Load optimal threshold from metadata
            meta = json.loads((if_model_dir / "model_metadata.json").read_text())
            if_threshold = meta.get("optimal_threshold", 0.5)

            if_metrics = evaluate_model("isolation_forest", svc, if_scores, y_if_test, if_threshold)
            svc_report["isolation_forest"] = {
                "f1": if_metrics.f1,
                "precision": if_metrics.precision,
                "recall": if_metrics.recall,
                "auc_roc": if_metrics.auc_roc,
                "average_precision": if_metrics.average_precision,
                "mcc": if_metrics.mcc,
                "confusion_matrix": if_metrics.confusion,
                "optimal_threshold": if_metrics.optimal_threshold,
            }

            # Drift baseline
            X_if_train = X_if_scaled[:split_idx]
            train_scores = _compute_if_scores(if_model_dir, X_if_train)
            svc_report["isolation_forest"]["drift_baseline"] = compute_drift_baseline(
                train_scores, if_scores
            )

        # LSTM Autoencoder evaluation
        lstm_model_dir = models_dir / "lstm_autoencoder" / svc
        if lstm_model_dir.exists():
            seq_len = X_lstm.shape[1]
            y_lstm = y_all[seq_len - 1:][:len(X_lstm)]

            val_end = int(len(X_lstm) * 0.85)
            X_lstm_test = X_lstm[val_end:]
            y_lstm_test = y_lstm[val_end:]

            lstm_scores = _compute_lstm_scores(lstm_model_dir, X_lstm_test)

            threshold_info = json.loads((lstm_model_dir / "threshold.json").read_text())
            lstm_threshold = threshold_info.get("selected_threshold", 0.5)

            lstm_metrics = evaluate_model("lstm_autoencoder", svc, lstm_scores, y_lstm_test, lstm_threshold)
            svc_report["lstm_autoencoder"] = {
                "f1": lstm_metrics.f1,
                "precision": lstm_metrics.precision,
                "recall": lstm_metrics.recall,
                "auc_roc": lstm_metrics.auc_roc,
                "average_precision": lstm_metrics.average_precision,
                "mcc": lstm_metrics.mcc,
                "confusion_matrix": lstm_metrics.confusion,
                "threshold": lstm_threshold,
            }

        # Ensemble evaluation (if both models available)
        if if_model_dir.exists() and lstm_model_dir.exists():
            # Align test sets (use shorter)
            min_len = min(len(if_scores), len(lstm_scores))
            if_aligned = if_scores[-min_len:]
            lstm_aligned = lstm_scores[-min_len:]
            y_aligned = y_if_test[-min_len:]

            ensemble_results = evaluate_ensemble(if_aligned, lstm_aligned, y_aligned, svc)
            svc_report["ensemble"] = ensemble_results

            # Find best ensemble strategy
            best_strategy = max(ensemble_results.items(), key=lambda x: x[1]["f1"])
            svc_report["recommended_strategy"] = {
                "name": best_strategy[0],
                "f1": best_strategy[1]["f1"],
            }

        # Latency benchmarks
        svc_report["latency"] = _benchmark_latency(if_model_dir, lstm_model_dir, svc_dir)

        full_report["services"][svc] = svc_report

    # Summary
    full_report["summary"] = _build_summary(full_report["services"])

    # Save
    report_path = output_dir / "evaluation_report.json"
    report_path.write_text(json.dumps(full_report, indent=2))
    logger.info("Evaluation report saved to %s", report_path)

    return full_report


def _benchmark_latency(if_dir: Path, lstm_dir: Path, features_dir: Path) -> dict:
    """Benchmark inference latency for each model."""
    latency = {}

    if if_dir.exists():
        model = joblib.load(if_dir / "model.joblib")
        X = pd.read_parquet(features_dir / "isolation_forest_features.parquet").values[:1]
        scaler = joblib.load(if_dir / "scaler.joblib")
        X_s = scaler.transform(X)
        times = []
        for _ in range(1000):
            t0 = time.perf_counter()
            model.score_samples(X_s)
            times.append((time.perf_counter() - t0) * 1000)
        latency["isolation_forest"] = {
            "p50_ms": float(np.percentile(times, 50)),
            "p90_ms": float(np.percentile(times, 90)),
            "p99_ms": float(np.percentile(times, 99)),
        }

    if lstm_dir.exists():
        import tensorflow as tf
        model = tf.keras.models.load_model(lstm_dir / "model.keras")
        X = np.load(features_dir / "lstm_sequences.npy")[:1]
        times = []
        for _ in range(500):
            t0 = time.perf_counter()
            model.predict(X, verbose=0)
            times.append((time.perf_counter() - t0) * 1000)
        latency["lstm_autoencoder"] = {
            "p50_ms": float(np.percentile(times, 50)),
            "p90_ms": float(np.percentile(times, 90)),
            "p99_ms": float(np.percentile(times, 99)),
        }
        tf.keras.backend.clear_session()

    return latency


def _build_summary(services: dict) -> dict:
    """Build cross-service summary."""
    summary = {
        "total_services": len(services),
        "models_evaluated": [],
        "per_model_avg": {},
    }

    for model_type in ["isolation_forest", "lstm_autoencoder"]:
        f1_scores = [
            s[model_type]["f1"]
            for s in services.values()
            if model_type in s
        ]
        if f1_scores:
            summary["models_evaluated"].append(model_type)
            summary["per_model_avg"][model_type] = {
                "avg_f1": float(np.mean(f1_scores)),
                "min_f1": float(np.min(f1_scores)),
                "max_f1": float(np.max(f1_scores)),
                "std_f1": float(np.std(f1_scores)),
            }

    # Best ensemble strategy across services
    strategies = {}
    for s in services.values():
        if "ensemble" in s:
            for strat, metrics in s["ensemble"].items():
                strategies.setdefault(strat, []).append(metrics["f1"])

    if strategies:
        best_strat = max(strategies.items(), key=lambda x: np.mean(x[1]))
        summary["recommended_ensemble"] = {
            "strategy": best_strat[0],
            "avg_f1": float(np.mean(best_strat[1])),
        }

    return summary


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    report = run_evaluation()

    print("\n" + "=" * 60)
    print("EVALUATION SUMMARY")
    print("=" * 60)
    for svc, data in report["services"].items():
        print(f"\n{svc}:")
        for model in ["isolation_forest", "lstm_autoencoder"]:
            if model in data:
                m = data[model]
                print(f"  {model}: F1={m['f1']:.4f} P={m['precision']:.4f} R={m['recall']:.4f} AUC={m['auc_roc']:.4f}")
        if "recommended_strategy" in data:
            rs = data["recommended_strategy"]
            print(f"  Best ensemble: {rs['name']} (F1={rs['f1']:.4f})")

    print(f"\nOverall: {json.dumps(report['summary'], indent=2)}")
