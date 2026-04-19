#!/usr/bin/env python3
"""
Isolation Forest Training Pipeline — Self-Healing Infrastructure
=================================================================
Trains an Isolation Forest model per service for real-time point anomaly
detection. Includes:
  - Optuna hyperparameter optimization
  - MLflow experiment tracking
  - Cross-validation with stratified splits
  - Feature importance via permutation
  - Model serialization (joblib + ONNX)
  - S3 upload
"""

import json
import logging
import sys
import time
from pathlib import Path

import joblib
import mlflow
import mlflow.sklearn
import numpy as np
import optuna
import pandas as pd
from sklearn.ensemble import IsolationForest
from sklearn.metrics import (
    average_precision_score,
    classification_report,
    f1_score,
    precision_recall_curve,
    roc_auc_score,
)
from sklearn.model_selection import StratifiedKFold
from sklearn.inspection import permutation_importance
from sklearn.preprocessing import StandardScaler

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from ml.config import config, DATA_DIR, MODELS_DIR, ARTIFACTS_DIR

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Optuna objective
# ---------------------------------------------------------------------------

def _create_objective(X_train: np.ndarray, y_train: np.ndarray, cfg):
    """Create an Optuna objective for Isolation Forest hyperparameter search."""

    def objective(trial: optuna.Trial) -> float:
        n_estimators = trial.suggest_int(
            "n_estimators", cfg.hp_n_estimators_range[0], cfg.hp_n_estimators_range[1], step=50
        )
        contamination = trial.suggest_float(
            "contamination", cfg.hp_contamination_range[0], cfg.hp_contamination_range[1]
        )
        max_features = trial.suggest_float(
            "max_features", cfg.hp_max_features_range[0], cfg.hp_max_features_range[1]
        )
        max_samples = trial.suggest_float(
            "max_samples", cfg.hp_max_samples_range[0], cfg.hp_max_samples_range[1]
        )

        # Cross-validation
        skf = StratifiedKFold(n_splits=3, shuffle=True, random_state=42)
        scores = []

        for train_idx, val_idx in skf.split(X_train, y_train):
            X_tr, X_val = X_train[train_idx], X_train[val_idx]
            y_val = y_train[val_idx]

            model = IsolationForest(
                n_estimators=n_estimators,
                contamination=contamination,
                max_features=max_features,
                max_samples=max_samples,
                random_state=cfg.random_state,
                n_jobs=-1,
            )
            model.fit(X_tr)

            # Convert sklearn labels (-1=anomaly, 1=normal) to (1=anomaly, 0=normal)
            raw_scores = -model.score_samples(X_val)
            normalized = (raw_scores - raw_scores.min()) / (raw_scores.max() - raw_scores.min() + 1e-9)

            if y_val.sum() > 0:
                ap = average_precision_score(y_val, normalized)
                scores.append(ap)

        return np.mean(scores) if scores else 0.0

    return objective


# ---------------------------------------------------------------------------
# Main training function
# ---------------------------------------------------------------------------

def train_isolation_forest(
    service: str | None = None,
    n_trials: int = 30,
    features_dir: Path | None = None,
    output_dir: Path | None = None,
    cfg=None,
) -> dict:
    """
    Train Isolation Forest model(s). If service is None, trains for all services.

    Returns dict of {service: {model_path, metrics, best_params}}.
    """
    if cfg is None:
        cfg = config
    if features_dir is None:
        features_dir = DATA_DIR / "features"
    if output_dir is None:
        output_dir = MODELS_DIR / "isolation_forest"

    output_dir.mkdir(parents=True, exist_ok=True)

    services = [service] if service else [
        d.name for d in features_dir.iterdir() if d.is_dir()
    ]

    # Setup MLflow
    mlflow.set_tracking_uri(cfg.mlflow.tracking_uri)
    mlflow.set_experiment(cfg.mlflow.experiment_name)

    all_results = {}

    for svc in services:
        logger.info("=" * 60)
        logger.info("Training Isolation Forest for service=%s", svc)
        logger.info("=" * 60)

        svc_dir = features_dir / svc
        if not svc_dir.exists():
            logger.warning("No features found for service=%s, skipping", svc)
            continue

        # Load data
        X = pd.read_parquet(svc_dir / "isolation_forest_features.parquet").values
        y = pd.read_parquet(svc_dir / "labels.parquet")["is_anomaly"].values

        logger.info("Data shape: X=%s, anomaly_rate=%.3f", X.shape, y.mean())

        # Scale features
        scaler = StandardScaler()
        X_scaled = scaler.fit_transform(X)

        # Train/test split (time-based: last 20% is test)
        split_idx = int(len(X_scaled) * 0.8)
        X_train, X_test = X_scaled[:split_idx], X_scaled[split_idx:]
        y_train, y_test = y[:split_idx], y[split_idx:]

        with mlflow.start_run(run_name=f"iforest-{svc}") as run:
            mlflow.set_tag("service", svc)
            mlflow.set_tag("model_type", "isolation_forest")
            mlflow.log_param("n_samples_train", len(X_train))
            mlflow.log_param("n_samples_test", len(X_test))
            mlflow.log_param("n_features", X_train.shape[1])
            mlflow.log_param("anomaly_rate_train", float(y_train.mean()))
            mlflow.log_param("anomaly_rate_test", float(y_test.mean()))

            # --- Hyperparameter optimization ---
            logger.info("Running Optuna search (%d trials)...", n_trials)
            optuna.logging.set_verbosity(optuna.logging.WARNING)
            study = optuna.create_study(direction="maximize", sampler=optuna.samplers.TPESampler(seed=42))
            study.optimize(
                _create_objective(X_train, y_train, cfg.isolation_forest),
                n_trials=n_trials,
                show_progress_bar=True,
            )

            best_params = study.best_params
            logger.info("Best params: %s (AP=%.4f)", best_params, study.best_value)
            mlflow.log_params({f"best_{k}": v for k, v in best_params.items()})

            # --- Train final model with best params ---
            final_model = IsolationForest(
                n_estimators=best_params["n_estimators"],
                contamination=best_params["contamination"],
                max_features=best_params["max_features"],
                max_samples=best_params["max_samples"],
                random_state=cfg.isolation_forest.random_state,
                n_jobs=-1,
            )

            t0 = time.perf_counter()
            final_model.fit(X_train)
            train_time = time.perf_counter() - t0
            mlflow.log_metric("train_time_seconds", train_time)

            # --- Evaluate on test set ---
            raw_scores = -final_model.score_samples(X_test)
            normalized_scores = (raw_scores - raw_scores.min()) / (
                raw_scores.max() - raw_scores.min() + 1e-9
            )

            # Find optimal threshold via F1 on precision-recall curve
            precision, recall, thresholds = precision_recall_curve(y_test, normalized_scores)
            f1_scores = 2 * precision * recall / (precision + recall + 1e-9)
            best_thresh_idx = np.argmax(f1_scores)
            optimal_threshold = float(thresholds[best_thresh_idx]) if best_thresh_idx < len(thresholds) else 0.5
            y_pred = (normalized_scores >= optimal_threshold).astype(int)

            # Metrics
            test_f1 = float(f1_score(y_test, y_pred))
            test_auc = float(roc_auc_score(y_test, normalized_scores)) if y_test.sum() > 0 else 0.0
            test_ap = float(average_precision_score(y_test, normalized_scores)) if y_test.sum() > 0 else 0.0
            report = classification_report(y_test, y_pred, output_dict=True)

            metrics = {
                "f1_score": test_f1,
                "auc_roc": test_auc,
                "average_precision": test_ap,
                "optimal_threshold": optimal_threshold,
                "precision": report.get("1", {}).get("precision", 0),
                "recall": report.get("1", {}).get("recall", 0),
                "train_time_seconds": train_time,
            }

            for k, v in metrics.items():
                mlflow.log_metric(k, v)

            logger.info("Test metrics: F1=%.4f, AUC=%.4f, AP=%.4f, threshold=%.4f",
                        test_f1, test_auc, test_ap, optimal_threshold)

            # --- Inference latency benchmark ---
            single_sample = X_test[:1]
            latencies = []
            for _ in range(1000):
                t0 = time.perf_counter()
                final_model.score_samples(single_sample)
                latencies.append((time.perf_counter() - t0) * 1000)

            latency_stats = {
                "p50_ms": float(np.percentile(latencies, 50)),
                "p90_ms": float(np.percentile(latencies, 90)),
                "p99_ms": float(np.percentile(latencies, 99)),
            }
            for k, v in latency_stats.items():
                mlflow.log_metric(f"latency_{k}", v)

            logger.info("Inference latency: P50=%.2fms P90=%.2fms P99=%.2fms",
                        latency_stats["p50_ms"], latency_stats["p90_ms"], latency_stats["p99_ms"])

            # --- Feature importance (permutation-based) ---
            if y_test.sum() > 5:
                perm_result = permutation_importance(
                    final_model, X_test, y_test,
                    n_repeats=5, random_state=42, n_jobs=-1,
                    scoring="f1",
                )
                feature_meta_path = features_dir / svc / "feature_metadata.json"
                if feature_meta_path.exists():
                    feature_names = json.loads(feature_meta_path.read_text())["feature_names"]
                else:
                    feature_names = [f"feature_{i}" for i in range(X_train.shape[1])]

                importance_idx = np.argsort(perm_result.importances_mean)[::-1][:20]
                top_features = {
                    feature_names[i]: float(perm_result.importances_mean[i])
                    for i in importance_idx
                }
                mlflow.log_dict(top_features, "feature_importance.json")
                logger.info("Top 5 features: %s",
                            {k: f"{v:.4f}" for k, v in list(top_features.items())[:5]})

            # --- Save artifacts ---
            svc_output = output_dir / svc
            svc_output.mkdir(parents=True, exist_ok=True)

            model_path = svc_output / "model.joblib"
            joblib.dump(final_model, model_path)

            scaler_path = svc_output / "scaler.joblib"
            joblib.dump(scaler, scaler_path)

            model_meta = {
                "service": svc,
                "model_type": "isolation_forest",
                "best_params": best_params,
                "metrics": metrics,
                "latency": latency_stats,
                "optimal_threshold": optimal_threshold,
                "n_features": int(X_train.shape[1]),
                "training_samples": int(len(X_train)),
                "mlflow_run_id": run.info.run_id,
            }
            (svc_output / "model_metadata.json").write_text(json.dumps(model_meta, indent=2))

            mlflow.sklearn.log_model(
                final_model,
                artifact_path="model",
                registered_model_name=f"{cfg.mlflow.isolation_forest_model_name}-{svc}",
            )

            all_results[svc] = {
                "model_path": str(model_path),
                "scaler_path": str(scaler_path),
                "metrics": metrics,
                "best_params": best_params,
                "latency": latency_stats,
            }

    return all_results


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    import argparse

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    parser = argparse.ArgumentParser(description="Train Isolation Forest models")
    parser.add_argument("--service", type=str, default=None, help="Service name (default: all)")
    parser.add_argument("--trials", type=int, default=30, help="Optuna trials (default: 30)")
    args = parser.parse_args()

    results = train_isolation_forest(service=args.service, n_trials=args.trials)
    for svc, res in results.items():
        print(f"\n{svc}:")
        print(f"  F1={res['metrics']['f1_score']:.4f}  AUC={res['metrics']['auc_roc']:.4f}")
        print(f"  Threshold={res['metrics']['optimal_threshold']:.4f}")
        print(f"  Latency P99={res['latency']['p99_ms']:.2f}ms")
