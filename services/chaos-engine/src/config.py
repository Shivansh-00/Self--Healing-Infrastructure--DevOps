"""Chaos Engine configuration."""

from __future__ import annotations

from pydantic import Field

from shared.config import BaseServiceSettings, KafkaSettings, RedisSettings


class Settings(BaseServiceSettings):
    """Chaos Engine service settings."""

    service_name: str = "chaos-engine"
    port: int = Field(8006, alias="PORT")

    # Kubernetes
    kube_namespace: str = Field("self-healing", alias="KUBE_NAMESPACE")
    chaos_namespace: str = Field("chaos-testing", alias="CHAOS_NAMESPACE")
    kube_in_cluster: bool = Field(True, alias="KUBE_IN_CLUSTER")

    # Experiment defaults
    default_experiment_duration: str = Field("60s", alias="DEFAULT_EXPERIMENT_DURATION")
    max_experiment_duration: str = Field("600s", alias="MAX_EXPERIMENT_DURATION")
    experiment_cooldown_seconds: int = Field(120, alias="EXPERIMENT_COOLDOWN_SECONDS")
    max_concurrent_experiments: int = Field(3, alias="MAX_CONCURRENT_EXPERIMENTS")

    # Steady-state probes
    steady_state_timeout_seconds: int = Field(30, alias="STEADY_STATE_TIMEOUT_SECONDS")
    steady_state_retries: int = Field(3, alias="STEADY_STATE_RETRIES")
    steady_state_retry_delay: float = Field(5.0, alias="STEADY_STATE_RETRY_DELAY")

    # GameDay
    max_gameday_duration_minutes: int = Field(60, alias="MAX_GAMEDAY_DURATION_MINUTES")
    abort_on_steady_state_failure: bool = Field(True, alias="ABORT_ON_STEADY_STATE_FAILURE")

    # Recovery
    recovery_wait_seconds: int = Field(60, alias="RECOVERY_WAIT_SECONDS")
    recovery_check_interval: float = Field(5.0, alias="RECOVERY_CHECK_INTERVAL")

    # Service endpoints
    healing_controller_url: str = Field(
        "http://healing-controller.self-healing.svc.cluster.local:8003",
        alias="HEALING_CONTROLLER_URL",
    )
    anomaly_detector_url: str = Field(
        "http://anomaly-detector.self-healing.svc.cluster.local:8002",
        alias="ANOMALY_DETECTOR_URL",
    )
    api_gateway_url: str = Field(
        "http://api-gateway.self-healing.svc.cluster.local:8000",
        alias="API_GATEWAY_URL",
    )
    prometheus_url: str = Field(
        "http://prometheus.monitoring.svc.cluster.local:9090",
        alias="PROMETHEUS_URL",
    )

    # Scoring weights
    score_weight_detection: float = Field(0.25, alias="SCORE_WEIGHT_DETECTION")
    score_weight_recovery: float = Field(0.30, alias="SCORE_WEIGHT_RECOVERY")
    score_weight_availability: float = Field(0.25, alias="SCORE_WEIGHT_AVAILABILITY")
    score_weight_data_integrity: float = Field(0.20, alias="SCORE_WEIGHT_DATA_INTEGRITY")

    # Kafka topics
    kafka_topic_chaos_events: str = Field(
        "chaos.events", alias="KAFKA_TOPIC_CHAOS_EVENTS"
    )
    kafka_topic_chaos_results: str = Field(
        "chaos.results", alias="KAFKA_TOPIC_CHAOS_RESULTS"
    )

    # Experiment YAML directory
    experiments_dir: str = Field("/app/experiments", alias="EXPERIMENTS_DIR")


settings = Settings()
