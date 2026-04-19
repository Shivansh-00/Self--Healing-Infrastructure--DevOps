# =============================================================================
# ML Pipeline Configuration — Self-Healing Infrastructure
# =============================================================================
# Central configuration for all ML training, evaluation, and serving components.

import os
from pathlib import Path
from dataclasses import dataclass, field
from typing import Optional


# ---------------------------------------------------------------------------
# Paths
# ---------------------------------------------------------------------------
ML_ROOT = Path(__file__).resolve().parent
PROJECT_ROOT = ML_ROOT.parent
MODELS_DIR = ML_ROOT / "models"
TRAINING_DIR = ML_ROOT / "training"
DATA_DIR = TRAINING_DIR / "data"
EVALUATION_DIR = ML_ROOT / "evaluation"
ARTIFACTS_DIR = ML_ROOT / "artifacts"


@dataclass(frozen=True)
class S3Config:
    """S3 bucket layout for model artifacts."""

    bucket: str = os.getenv("ML_MODEL_BUCKET", "self-healing-ml-artifacts")
    region: str = os.getenv("AWS_REGION", "us-east-1")
    prefix: str = "models"

    # Artifact keys
    isolation_forest_key: str = "isolation_forest/model.joblib"
    lstm_model_key: str = "lstm_autoencoder/model.keras"
    feature_config_key: str = "feature_config/features.json"
    evaluation_report_key: str = "evaluation/latest_report.json"
    metadata_key: str = "metadata/model_registry.json"


@dataclass(frozen=True)
class IsolationForestConfig:
    """Hyperparameters for the Isolation Forest model."""

    n_estimators: int = 200
    max_samples: str | float = "auto"
    contamination: float = 0.05
    max_features: float = 1.0
    random_state: int = 42
    n_jobs: int = -1

    # Hyperparameter search ranges (for Optuna)
    hp_n_estimators_range: tuple[int, int] = (100, 500)
    hp_contamination_range: tuple[float, float] = (0.01, 0.15)
    hp_max_features_range: tuple[float, float] = (0.5, 1.0)
    hp_max_samples_range: tuple[float, float] = (0.5, 1.0)

    # Inference
    anomaly_threshold: float = 0.7
    feature_window_size: int = 10


@dataclass(frozen=True)
class LSTMAutoencoderConfig:
    """Hyperparameters for the LSTM Autoencoder model."""

    # Architecture
    sequence_length: int = 60
    n_features: int = 12
    encoding_dim: int = 32
    lstm_units: tuple[int, ...] = (64, 32)
    dropout_rate: float = 0.2
    latent_dim: int = 16

    # Training
    epochs: int = 100
    batch_size: int = 64
    learning_rate: float = 1e-3
    patience: int = 15
    min_delta: float = 1e-4
    validation_split: float = 0.15

    # Anomaly detection
    reconstruction_sigma: float = 3.0
    dynamic_threshold_alpha: float = 0.01  # EMA smoothing for running stats

    # Hyperparameter search ranges
    hp_encoding_dim_range: tuple[int, int] = (16, 64)
    hp_lstm_units_range: tuple[int, int] = (16, 128)
    hp_dropout_range: tuple[float, float] = (0.1, 0.4)
    hp_learning_rate_range: tuple[float, float] = (1e-4, 1e-2)
    hp_batch_size_choices: tuple[int, ...] = (32, 64, 128)


@dataclass(frozen=True)
class TrainingDataConfig:
    """Configuration for synthetic training data generation."""

    # Time range
    duration_hours: int = 168  # 7 days
    metric_interval_seconds: int = 15  # Prometheus scrape interval

    # Services to simulate
    services: tuple[str, ...] = (
        "api-gateway",
        "metrics-collector",
        "anomaly-detector",
        "healing-controller",
        "notification-service",
        "cost-optimizer",
    )

    # Metrics per service
    metrics: tuple[str, ...] = (
        "http_requests_total",
        "http_request_duration_seconds",
        "http_errors_total",
        "cpu_usage_percent",
        "memory_usage_bytes",
        "goroutines_active",
        "kafka_consumer_lag",
        "connection_pool_active",
        "gc_pause_seconds",
        "disk_usage_percent",
        "open_file_descriptors",
        "thread_count",
    )

    # Anomaly injection
    anomaly_fraction: float = 0.05
    anomaly_types: tuple[str, ...] = (
        "spike",          # Sudden increase
        "dip",            # Sudden decrease
        "level_shift",    # Permanent baseline change
        "trend",          # Gradual increase / drift
        "oscillation",    # Periodic anomalous pattern
        "noise_burst",    # Sudden variance increase
    )

    # Noise
    base_noise_std: float = 0.02
    random_seed: int = 42


@dataclass(frozen=True)
class EvaluationConfig:
    """Configuration for model evaluation."""

    # Test split
    test_fraction: float = 0.2

    # Metrics to compute
    metrics: tuple[str, ...] = (
        "precision",
        "recall",
        "f1_score",
        "accuracy",
        "auc_roc",
        "auc_pr",
        "average_precision",
        "cohen_kappa",
        "matthews_corrcoef",
    )

    # Latency benchmarks
    latency_percentiles: tuple[float, ...] = (50.0, 90.0, 95.0, 99.0)
    latency_sample_size: int = 10_000

    # Detection thresholds to sweep
    threshold_steps: int = 100

    # Reports
    report_format: str = "json"  # json | html


@dataclass(frozen=True)
class MLflowConfig:
    """MLflow experiment tracking configuration."""

    tracking_uri: str = os.getenv(
        "MLFLOW_TRACKING_URI", "http://mlflow.observability.svc.cluster.local:5000"
    )
    experiment_name: str = "self-healing-anomaly-detection"
    registry_uri: str = os.getenv("MLFLOW_REGISTRY_URI", "")

    # Model registration
    isolation_forest_model_name: str = "isolation-forest-anomaly"
    lstm_model_name: str = "lstm-autoencoder-anomaly"

    # Auto-logging
    autolog_enabled: bool = True

    # Artifact storage (S3-backed)
    artifact_location: str = os.getenv(
        "MLFLOW_ARTIFACT_ROOT", "s3://self-healing-ml-artifacts/mlflow-artifacts"
    )


@dataclass(frozen=True)
class ABTestConfig:
    """A/B testing configuration for model deployment."""

    enabled: bool = True
    canary_traffic_percent: int = 10  # 10% canary, 90% champion
    promotion_criteria_min_samples: int = 1000
    promotion_criteria_min_f1_improvement: float = 0.02
    rollback_criteria_max_false_positive_rate: float = 0.10
    evaluation_window_hours: int = 24


@dataclass(frozen=True)
class FeedbackConfig:
    """Feedback loop configuration."""

    # Outcome tracking
    outcome_check_delay_seconds: int = 300  # 5 min after healing action
    outcome_metric_window_seconds: int = 600  # 10 min observation window

    # Retraining triggers
    retrain_on_false_positive_rate: float = 0.10  # Retrain if FP > 10%
    retrain_on_drift_pvalue: float = 0.01  # KS-test on feature distribution
    retrain_min_interval_hours: int = 24
    retrain_min_new_samples: int = 5000

    # PostgreSQL feedback table
    feedback_table: str = "ml_feedback"
    predictions_table: str = "ml_predictions"


@dataclass
class PipelineConfig:
    """Aggregate configuration — entry point for all ML config."""

    s3: S3Config = field(default_factory=S3Config)
    isolation_forest: IsolationForestConfig = field(default_factory=IsolationForestConfig)
    lstm: LSTMAutoencoderConfig = field(default_factory=LSTMAutoencoderConfig)
    training_data: TrainingDataConfig = field(default_factory=TrainingDataConfig)
    evaluation: EvaluationConfig = field(default_factory=EvaluationConfig)
    mlflow: MLflowConfig = field(default_factory=MLflowConfig)
    ab_test: ABTestConfig = field(default_factory=ABTestConfig)
    feedback: FeedbackConfig = field(default_factory=FeedbackConfig)


# Singleton
config = PipelineConfig()
