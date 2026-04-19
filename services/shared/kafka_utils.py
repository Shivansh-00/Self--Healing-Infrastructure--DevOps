"""Kafka producer and consumer helpers using aiokafka."""

from __future__ import annotations

import json
from typing import Any

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer

from .config import KafkaSettings
from .logging import get_logger

logger = get_logger(__name__)


def _make_ssl_context(settings: KafkaSettings):
    """Build an SSL context if security protocol requires it."""
    if "SSL" in settings.kafka_security_protocol.upper():
        import ssl

        ctx = ssl.create_default_context()
        return ctx
    return None


async def create_producer(settings: KafkaSettings) -> AIOKafkaProducer:
    """Create and start an async Kafka producer."""
    producer = AIOKafkaProducer(
        bootstrap_servers=settings.broker_list,
        security_protocol=settings.kafka_security_protocol,
        ssl_context=_make_ssl_context(settings),
        value_serializer=lambda v: json.dumps(v, default=str).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8") if k else None,
        compression_type="lz4",
        acks="all",
        enable_idempotence=True,
        max_batch_size=65536,
        linger_ms=10,
    )
    await producer.start()
    logger.info("kafka_producer_started", brokers=settings.kafka_brokers)
    return producer


async def create_consumer(
    settings: KafkaSettings,
    topic: str,
    group_id: str,
    auto_offset_reset: str = "latest",
) -> AIOKafkaConsumer:
    """Create and start an async Kafka consumer."""
    consumer = AIOKafkaConsumer(
        topic,
        bootstrap_servers=settings.broker_list,
        security_protocol=settings.kafka_security_protocol,
        ssl_context=_make_ssl_context(settings),
        group_id=group_id,
        auto_offset_reset=auto_offset_reset,
        enable_auto_commit=False,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        max_poll_records=100,
        session_timeout_ms=30000,
        heartbeat_interval_ms=10000,
    )
    await consumer.start()
    logger.info("kafka_consumer_started", topic=topic, group_id=group_id)
    return consumer


async def publish_event(
    producer: AIOKafkaProducer,
    topic: str,
    value: dict[str, Any],
    key: str | None = None,
) -> None:
    """Publish a single event to a Kafka topic."""
    await producer.send_and_wait(topic, value=value, key=key)
    logger.debug("kafka_event_published", topic=topic, key=key)
