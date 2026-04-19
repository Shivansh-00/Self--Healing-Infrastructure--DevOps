#!/usr/bin/env python3
"""
LSTM Autoencoder Training Pipeline — Self-Healing Infrastructure
================================================================
Trains an LSTM Autoencoder per service for time-series anomaly
detection via reconstruction error. Includes:
  - Optuna hyperparameter optimization
  - MLflow experiment tracking
  - Dynamic threshold calibration (μ + σ*z_alpha)
  - TensorFlow/Keras model with EarlyStopping, ReduceLROnPlateau
  - Model serialization (.keras + ONNX)
  - S3 upload
"""

import json
import logging
import sys
import time
from pathlib import Path

import mlflow
import mlflow.tensorflow
import numpy as np
import optuna
import pandas as pd
from scipy.stats import norm

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from ml.config import config, DATA_DIR, MODELS_DIR, ARTIFACTS_DIR

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Model builder
# ---------------------------------------------------------------------------

def build_lstm_autoencoder(
    seq_len: int,
    n_features: int,
    encoding_dim: int = 32,
    lstm_units_1: int = 64,
    lstm_units_2: int = 32,
    latent_dim: int = 16,
    dropout: float = 0.2,
    learning_rate: float = 1e-3,
):
    """Build an LSTM autoencoder for time-series reconstruction."""
    import tensorflow as tf
    from tensorflow import keras
    from tensorflow.keras import layers

    # Encoder
    encoder_inputs = keras.Input(shape=(seq_len, n_features), name="encoder_input")
    x = layers.LSTM(lstm_units_1, return_sequences=True, name="encoder_lstm_1")(encoder_inputs)
    x = layers.Dropout(dropout, name="encoder_dropout_1")(x)
    x = layers.LSTM(lstm_units_2, return_sequences=False, name="encoder_lstm_2")(x)
    x = layers.Dropout(dropout, name="encoder_dropout_2")(x)
    encoded = layers.Dense(latent_dim, activation="relu", name="latent")(x)

    # Decoder
    x = layers.RepeatVector(seq_len, name="repeat_vector")(encoded)
    x = layers.LSTM(lstm_units_2, return_sequences=True, name="decoder_lstm_1")(x)
    x = layers.Dropout(dropout, name="decoder_dropout_1")(x)
    x = layers.LSTM(lstm_units_1, return_sequences=True, name="decoder_lstm_2")(x)
    x = layers.Dropout(dropout, name="decoder_dropout_2")(x)
    decoder_outputs = layers.TimeDistributed(
        layers.Dense(n_features), name="decoder_output"
    )(x)

    model = keras.Model(encoder_inputs, decoder_outputs, name="lstm_autoencoder")
    model.compile(
        optimizer=keras.optimizers.Adam(learning_rate=learning_rate),
        loss="mse",
    )
    return model


# ---------------------------------------------------------------------------
# Threshold calibration
# ---------------------------------------------------------------------------

def calibrate_threshold(
    model,
    X_normal: np.ndarray,
    sigma_multiplier: float = 3.0,
    alpha: float = 0.01,
) -> dict:
    """
    Compute dynamic threshold from reconstruction error on normal data.

    Uses μ + σ * z_alpha where z_alpha = norm.ppf(1 - alpha).
    Returns threshold stats dict.
    """
    reconstructed = model.predict(X_normal, verbose=0)
    mse_per_sample = np.mean(np.square(X_normal - reconstructed), axis=(1, 2))

    mu = float(np.mean(mse_per_sample))
    sigma = float(np.std(mse_per_sample))
    z_alpha = float(norm.ppf(1 - alpha))

    static_threshold = mu + sigma_multiplier * sigma
    dynamic_threshold = mu + z_alpha * sigma

    return {
        "mu": mu,
        "sigma": sigma,
        "z_alpha": z_alpha,
        "static_threshold": static_threshold,
        "dynamic_threshold": dynamic_threshold,
        "selected_threshold": dynamic_threshold,
        "calibration_samples": int(len(X_normal)),
        "error_percentiles": {
            "p50": float(np.percentile(mse_per_sample, 50)),
            "p90": float(np.percentile(mse_per_sample, 90)),
            "p95": float(np.percentile(mse_per_sample, 95)),
            "p99": float(np.percentile(mse_per_sample, 99)),
        },
    }


# ---------------------------------------------------------------------------
# Optuna objective
# ---------------------------------------------------------------------------

def _create_objective(
    X_train: np.ndarray,
    X_val: np.ndarray,
    y_val: np.ndarray,
    seq_len: int,
    n_features: int,
    cfg,
):
    """Optuna objective for LSTM Autoencoder hyperparameter search."""

    def objective(trial: optuna.Trial) -> float:
        import tensorflow as tf

        encoding_dim = trial.suggest_int(
            "encoding_dim", cfg.hp_encoding_dim_range[0], cfg.hp_encoding_dim_range[1], step=8
        )
        lstm_units_1 = trial.suggest_int(
            "lstm_units_1", cfg.hp_lstm_units_range[0], cfg.hp_lstm_units_range[1], step=16
        )
        lstm_units_2 = trial.suggest_int(
            "lstm_units_2", cfg.hp_lstm_units_range[0], min(lstm_units_1, cfg.hp_lstm_units_range[1]), step=16
        )
        dropout = trial.suggest_float("dropout", cfg.hp_dropout_range[0], cfg.hp_dropout_range[1])
        lr = trial.suggest_float("learning_rate", cfg.hp_lr_range[0], cfg.hp_lr_range[1], log=True)

        model = build_lstm_autoencoder(
            seq_len=seq_len,
            n_features=n_features,
            encoding_dim=encoding_dim,
            lstm_units_1=lstm_units_1,
            lstm_units_2=lstm_units_2,
            latent_dim=encoding_dim // 2,
            dropout=dropout,
            learning_rate=lr,
        )

        # Train only on normal samples
        X_train_normal = X_train[: int(len(X_train) * 0.95)]  # Assume <5% anomalies in train set

        early_stop = tf.keras.callbacks.EarlyStopping(
            monitor="val_loss", patience=5, restore_best_weights=True
        )

        model.fit(
            X_train_normal, X_train_normal,
            epochs=30,  # Quick search
            batch_size=cfg.batch_size,
            validation_split=0.15,
            callbacks=[early_stop],
            verbose=0,
        )

        # Evaluate: use reconstruction error as anomaly score
        reconstructed = model.predict(X_val, verbose=0)
        mse_per_sample = np.mean(np.square(X_val - reconstructed), axis=(1, 2))

        # Score with average precision
        if y_val.sum() > 0:
            from sklearn.metrics import average_precision_score
            ap = average_precision_score(y_val, mse_per_sample)
        else:
            ap = 0.0

        tf.keras.backend.clear_session()
        return ap

    return objective


# ---------------------------------------------------------------------------
# Main training function
# ---------------------------------------------------------------------------

def train_lstm_autoencoder(
    service: str | None = None,
    n_trials: int = 15,
    features_dir: Path | None = None,
    output_dir: Path | None = None,
    cfg=None,
) -> dict:
    """
    Train LSTM Autoencoder model(s). If service is None, trains for all services.

    Returns dict of {service: {model_path, metrics, threshold_info, best_params}}.
    """
    import tensorflow as tf

    if cfg is None:
        cfg = config
    if features_dir is None:
        features_dir = DATA_DIR / "features"
    if output_dir is None:
        output_dir = MODELS_DIR / "lstm_autoencoder"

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
        logger.info("Training LSTM Autoencoder for service=%s", svc)
        logger.info("=" * 60)

        svc_dir = features_dir / svc
        if not svc_dir.exists():
            logger.warning("No features found for service=%s, skipping", svc)
            continue

        # Load sequences
        X = np.load(svc_dir / "lstm_sequences.npy")
        y_labels_path = svc_dir / "labels.parquet"
        y_df = pd.read_parquet(y_labels_path)

        # Align labels with sequences (last label per sequence)
        seq_len = X.shape[1]
        y_seq = y_df["is_anomaly"].values[seq_len - 1:]
        y_seq = y_seq[:len(X)]

        n_features = X.shape[2]
        logger.info("Data: sequences=%d, seq_len=%d, features=%d, anomaly_rate=%.3f",
                     len(X), seq_len, n_features, y_seq.mean())

        # Train/val/test split (time-based)
        n = len(X)
        train_end = int(n * 0.7)
        val_end = int(n * 0.85)

        X_train, X_val, X_test = X[:train_end], X[train_end:val_end], X[val_end:]
        y_train, y_val, y_test = y_seq[:train_end], y_seq[train_end:val_end], y_seq[val_end:]

        # Isolate normal training data
        normal_mask = y_train == 0
        X_train_normal = X_train[normal_mask]
        logger.info("Normal training samples: %d / %d", len(X_train_normal), len(X_train))

        with mlflow.start_run(run_name=f"lstm-ae-{svc}") as run:
            mlflow.set_tag("service", svc)
            mlflow.set_tag("model_type", "lstm_autoencoder")
            mlflow.log_param("n_samples_train", len(X_train))
            mlflow.log_param("n_samples_val", len(X_val))
            mlflow.log_param("n_samples_test", len(X_test))
            mlflow.log_param("n_features", n_features)
            mlflow.log_param("seq_len", seq_len)
            mlflow.log_param("anomaly_rate_test", float(y_test.mean()))

            # --- Hyperparameter optimization ---
            logger.info("Running Optuna search (%d trials)...", n_trials)
            optuna.logging.set_verbosity(optuna.logging.WARNING)
            study = optuna.create_study(
                direction="maximize",
                sampler=optuna.samplers.TPESampler(seed=42),
            )
            study.optimize(
                _create_objective(X_train, X_val, y_val, seq_len, n_features, cfg.lstm_autoencoder),
                n_trials=n_trials,
                show_progress_bar=True,
            )

            best_params = study.best_params
            logger.info("Best params: %s (AP=%.4f)", best_params, study.best_value)
            mlflow.log_params({f"best_{k}": v for k, v in best_params.items()})

            # --- Train final model with best params ---
            final_model = build_lstm_autoencoder(
                seq_len=seq_len,
                n_features=n_features,
                encoding_dim=best_params.get("encoding_dim", cfg.lstm_autoencoder.encoding_dim),
                lstm_units_1=best_params.get("lstm_units_1", cfg.lstm_autoencoder.lstm_units[0]),
                lstm_units_2=best_params.get("lstm_units_2", cfg.lstm_autoencoder.lstm_units[1]),
                latent_dim=best_params.get("encoding_dim", cfg.lstm_autoencoder.encoding_dim) // 2,
                dropout=best_params.get("dropout", cfg.lstm_autoencoder.dropout),
                learning_rate=best_params.get("learning_rate", cfg.lstm_autoencoder.learning_rate),
            )

            callbacks = [
                tf.keras.callbacks.EarlyStopping(
                    monitor="val_loss",
                    patience=cfg.lstm_autoencoder.patience,
                    restore_best_weights=True,
                ),
                tf.keras.callbacks.ReduceLROnPlateau(
                    monitor="val_loss", factor=0.5, patience=7, min_lr=1e-6
                ),
            ]

            t0 = time.perf_counter()
            history = final_model.fit(
                X_train_normal, X_train_normal,
                epochs=cfg.lstm_autoencoder.epochs,
                batch_size=cfg.lstm_autoencoder.batch_size,
                validation_data=(X_val, X_val),
                callbacks=callbacks,
                verbose=1,
            )
            train_time = time.perf_counter() - t0
            mlflow.log_metric("train_time_seconds", train_time)
            mlflow.log_metric("final_train_loss", float(history.history["loss"][-1]))
            mlflow.log_metric("final_val_loss", float(history.history["val_loss"][-1]))
            mlflow.log_metric("epochs_trained", len(history.history["loss"]))

            # --- Threshold calibration on validation normal data ---
            normal_val_mask = y_val == 0
            X_val_normal = X_val[normal_val_mask]
            threshold_info = calibrate_threshold(
                final_model,
                X_val_normal,
                sigma_multiplier=cfg.lstm_autoencoder.reconstruction_threshold_sigma,
                alpha=cfg.lstm_autoencoder.dynamic_threshold_alpha,
            )
            selected_threshold = threshold_info["selected_threshold"]
            mlflow.log_metric("threshold", selected_threshold)
            mlflow.log_dict(threshold_info, "threshold_calibration.json")
            logger.info("Calibrated threshold: %.6f (μ=%.6f, σ=%.6f)",
                        selected_threshold, threshold_info["mu"], threshold_info["sigma"])

            # --- Evaluate on test set ---
            from sklearn.metrics import (
                average_precision_score,
                classification_report,
                f1_score,
                roc_auc_score,
            )

            reconstructed = final_model.predict(X_test, verbose=0)
            mse_per_sample = np.mean(np.square(X_test - reconstructed), axis=(1, 2))
            y_pred = (mse_per_sample > selected_threshold).astype(int)

            test_f1 = float(f1_score(y_test, y_pred))
            test_auc = float(roc_auc_score(y_test, mse_per_sample)) if y_test.sum() > 0 else 0.0
            test_ap = float(average_precision_score(y_test, mse_per_sample)) if y_test.sum() > 0 else 0.0
            report = classification_report(y_test, y_pred, output_dict=True)

            metrics = {
                "f1_score": test_f1,
                "auc_roc": test_auc,
                "average_precision": test_ap,
                "precision": report.get("1", {}).get("precision", 0),
                "recall": report.get("1", {}).get("recall", 0),
                "threshold": selected_threshold,
                "train_time_seconds": train_time,
                "epochs_trained": len(history.history["loss"]),
            }

            for k, v in metrics.items():
                mlflow.log_metric(k, v)

            logger.info("Test metrics: F1=%.4f, AUC=%.4f, AP=%.4f", test_f1, test_auc, test_ap)

            # --- Inference latency benchmark ---
            single_seq = X_test[:1]
            latencies = []
            for _ in range(500):
                t0 = time.perf_counter()
                final_model.predict(single_seq, verbose=0)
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

            # --- Per-feature reconstruction error analysis ---
            per_feature_mse = np.mean(np.square(X_test - reconstructed), axis=1)
            feature_errors = {
                f"feature_{i}": {
                    "mean_error": float(per_feature_mse[:, i].mean()),
                    "std_error": float(per_feature_mse[:, i].std()),
                }
                for i in range(n_features)
            }
            mlflow.log_dict(feature_errors, "per_feature_errors.json")

            # --- Save artifacts ---
            svc_output = output_dir / svc
            svc_output.mkdir(parents=True, exist_ok=True)

            model_path = svc_output / "model.keras"
            final_model.save(model_path)

            (svc_output / "threshold.json").write_text(json.dumps(threshold_info, indent=2))

            model_meta = {
                "service": svc,
                "model_type": "lstm_autoencoder",
                "architecture": {
                    "seq_len": seq_len,
                    "n_features": n_features,
                    "encoding_dim": best_params.get("encoding_dim", cfg.lstm_autoencoder.encoding_dim),
                    "lstm_units": [
                        best_params.get("lstm_units_1", cfg.lstm_autoencoder.lstm_units[0]),
                        best_params.get("lstm_units_2", cfg.lstm_autoencoder.lstm_units[1]),
                    ],
                    "dropout": best_params.get("dropout", cfg.lstm_autoencoder.dropout),
                    "latent_dim": best_params.get("encoding_dim", cfg.lstm_autoencoder.encoding_dim) // 2,
                },
                "best_params": best_params,
                "metrics": metrics,
                "latency": latency_stats,
                "threshold": threshold_info,
                "training_samples": int(len(X_train_normal)),
                "mlflow_run_id": run.info.run_id,
            }
            (svc_output / "model_metadata.json").write_text(json.dumps(model_meta, indent=2))

            mlflow.tensorflow.log_model(
                final_model,
                artifact_path="model",
                registered_model_name=f"{cfg.mlflow.lstm_model_name}-{svc}",
            )

            # --- ONNX export for production ---
            try:
                import tf2onnx
                import onnx

                onnx_path = svc_output / "model.onnx"
                spec = (tf.TensorSpec((None, seq_len, n_features), tf.float32, name="input"),)
                model_proto, _ = tf2onnx.convert.from_keras(final_model, input_signature=spec)
                onnx.save(model_proto, str(onnx_path))
                mlflow.log_artifact(str(onnx_path), "onnx")
                logger.info("ONNX model exported to %s", onnx_path)
            except ImportError:
                logger.warning("tf2onnx not available, skipping ONNX export")

            tf.keras.backend.clear_session()

            all_results[svc] = {
                "model_path": str(model_path),
                "metrics": metrics,
                "threshold_info": threshold_info,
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

    parser = argparse.ArgumentParser(description="Train LSTM Autoencoder models")
    parser.add_argument("--service", type=str, default=None, help="Service name (default: all)")
    parser.add_argument("--trials", type=int, default=15, help="Optuna trials (default: 15)")
    args = parser.parse_args()

    results = train_lstm_autoencoder(service=args.service, n_trials=args.trials)
    for svc, res in results.items():
        print(f"\n{svc}:")
        print(f"  F1={res['metrics']['f1_score']:.4f}  AUC={res['metrics']['auc_roc']:.4f}")
        print(f"  Threshold={res['threshold_info']['selected_threshold']:.6f}")
        print(f"  Latency P99={res['latency']['p99_ms']:.2f}ms")
