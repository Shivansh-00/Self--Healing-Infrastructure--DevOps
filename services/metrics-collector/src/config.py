"""Metrics Collector configuration."""

from pydantic import Field

from shared.config import BaseServiceSettings


class Settings(BaseServiceSettings):
    """Metrics Collector specific settings."""

    service_name: str = "metrics-collector"
    port: int = Field(8001, alias="PORT")

    # Prometheus scraping
    prometheus_url: str = Field(
        "http://prometheus-server:9090", alias="PROMETHEUS_URL"
    )
    prometheus_scrape_interval_seconds: int = Field(
        15, alias="PROMETHEUS_SCRAPE_INTERVAL"
    )

    # CloudWatch
    cloudwatch_scrape_interval_seconds: int = Field(
        60, alias="CLOUDWATCH_SCRAPE_INTERVAL"
    )
    cloudwatch_namespaces: str = Field(
        "AWS/EKS,AWS/RDS,AWS/ElastiCache,AWS/Kafka",
        alias="CLOUDWATCH_NAMESPACES",
    )

    # Buffering
    ring_buffer_size: int = Field(10000, alias="RING_BUFFER_SIZE")

    @property
    def cw_namespace_list(self) -> list[str]:
        return [ns.strip() for ns in self.cloudwatch_namespaces.split(",")]


settings = Settings()
