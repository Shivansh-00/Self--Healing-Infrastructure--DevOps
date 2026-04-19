"""Base configuration shared across all microservices."""

from functools import lru_cache
from pydantic_settings import BaseSettings
from pydantic import Field


class DatabaseSettings(BaseSettings):
    """PostgreSQL connection settings."""

    db_host: str = Field("localhost", alias="DB_HOST")
    db_port: int = Field(5432, alias="DB_PORT")
    db_name: str = Field("selfhealing", alias="DB_NAME")
    db_user: str = Field("app", alias="DB_USER")
    db_password: str = Field("changeme", alias="DB_PASSWORD")
    db_pool_min: int = Field(5, alias="DB_POOL_MIN")
    db_pool_max: int = Field(20, alias="DB_POOL_MAX")

    @property
    def async_dsn(self) -> str:
        return (
            f"postgresql+asyncpg://{self.db_user}:{self.db_password}"
            f"@{self.db_host}:{self.db_port}/{self.db_name}"
        )

    @property
    def sync_dsn(self) -> str:
        return (
            f"postgresql+psycopg2://{self.db_user}:{self.db_password}"
            f"@{self.db_host}:{self.db_port}/{self.db_name}"
        )


class KafkaSettings(BaseSettings):
    """MSK / Kafka connection settings."""

    kafka_brokers: str = Field("localhost:9092", alias="KAFKA_BROKERS")
    kafka_security_protocol: str = Field("PLAINTEXT", alias="KAFKA_SECURITY_PROTOCOL")
    kafka_sasl_mechanism: str = Field("", alias="KAFKA_SASL_MECHANISM")
    kafka_sasl_username: str = Field("", alias="KAFKA_SASL_USERNAME")
    kafka_sasl_password: str = Field("", alias="KAFKA_SASL_PASSWORD")

    # Topics
    kafka_topic_metrics_raw: str = Field("metrics.raw", alias="KAFKA_TOPIC_METRICS_RAW")
    kafka_topic_anomalies: str = Field(
        "anomalies.detected", alias="KAFKA_TOPIC_ANOMALIES"
    )
    kafka_topic_actions: str = Field(
        "actions.results", alias="KAFKA_TOPIC_ACTIONS"
    )
    kafka_topic_notifications: str = Field(
        "notifications.outbound", alias="KAFKA_TOPIC_NOTIFICATIONS"
    )

    @property
    def broker_list(self) -> list[str]:
        return [b.strip() for b in self.kafka_brokers.split(",")]


class RedisSettings(BaseSettings):
    """ElastiCache Redis connection settings."""

    redis_host: str = Field("localhost", alias="REDIS_HOST")
    redis_port: int = Field(6379, alias="REDIS_PORT")
    redis_password: str = Field("", alias="REDIS_PASSWORD")
    redis_db: int = Field(0, alias="REDIS_DB")
    redis_ssl: bool = Field(False, alias="REDIS_SSL")

    @property
    def url(self) -> str:
        scheme = "rediss" if self.redis_ssl else "redis"
        auth = f":{self.redis_password}@" if self.redis_password else ""
        return f"{scheme}://{auth}{self.redis_host}:{self.redis_port}/{self.redis_db}"


class BaseServiceSettings(DatabaseSettings, KafkaSettings, RedisSettings):
    """Base settings inherited by every microservice."""

    environment: str = Field("dev", alias="ENVIRONMENT")
    log_level: str = Field("INFO", alias="LOG_LEVEL")
    service_name: str = "unknown"

    # AWS
    aws_region: str = Field("us-east-1", alias="AWS_REGION")
    aws_default_region: str = Field("us-east-1", alias="AWS_DEFAULT_REGION")

    # Observability
    otel_endpoint: str = Field("", alias="OTEL_EXPORTER_OTLP_ENDPOINT")
    enable_tracing: bool = Field(True, alias="ENABLE_TRACING")

    model_config = {"env_file": ".env", "extra": "ignore"}
