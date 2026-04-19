"""Anomaly Detector configuration."""

from pydantic import Field

from shared.config import BaseServiceSettings


class Settings(BaseServiceSettings):
    """Anomaly Detector specific settings."""

    service_name: str = "anomaly-detector"
    port: int = Field(8002, alias="PORT")

    # Kafka consumer
    consumer_group_id: str = Field(
        "anomaly-detector-group", alias="CONSUMER_GROUP_ID"
    )

    # Model settings
    model_s3_bucket: str = Field("selfhealing-models-dev", alias="MODEL_S3_BUCKET")
    isolation_forest_key: str = Field(
        "models/isolation_forest/latest/model.joblib",
        alias="ISOLATION_FOREST_S3_KEY",
    )
    lstm_model_key: str = Field(
        "models/lstm_autoencoder/latest/model.keras",
        alias="LSTM_MODEL_S3_KEY",
    )

    # Thresholds
    isolation_forest_threshold: float = Field(
        0.7, alias="ISOLATION_FOREST_THRESHOLD"
    )
    lstm_reconstruction_sigma: float = Field(
        3.0, alias="LSTM_RECONSTRUCTION_SIGMA"
    )

    # Time-series window
    time_window_size: int = Field(60, alias="TIME_WINDOW_SIZE")

    # A/B testing
    canary_traffic_percent: int = Field(10, alias="CANARY_TRAFFIC_PERCENT")


settings = Settings()
