"""API Gateway configuration."""

from pydantic import Field

from shared.config import BaseServiceSettings


class Settings(BaseServiceSettings):
    """API Gateway specific settings."""

    service_name: str = "api-gateway"
    port: int = Field(8000, alias="PORT")

    # JWT
    jwt_secret_key: str = Field("dev-secret-change-in-production", alias="JWT_SECRET_KEY")
    jwt_algorithm: str = Field("HS256", alias="JWT_ALGORITHM")
    jwt_expiration_minutes: int = Field(60, alias="JWT_EXPIRATION_MINUTES")

    # Rate limiting
    rate_limit_per_user: int = Field(100, alias="RATE_LIMIT_PER_USER")
    rate_limit_global: int = Field(1000, alias="RATE_LIMIT_GLOBAL")
    rate_limit_window_seconds: int = Field(60, alias="RATE_LIMIT_WINDOW_SECONDS")

    # Upstream service URLs
    metrics_collector_url: str = Field(
        "http://metrics-collector:8001", alias="METRICS_COLLECTOR_URL"
    )
    anomaly_detector_url: str = Field(
        "http://anomaly-detector:8002", alias="ANOMALY_DETECTOR_URL"
    )
    healing_controller_url: str = Field(
        "http://healing-controller:8003", alias="HEALING_CONTROLLER_URL"
    )


settings = Settings()
