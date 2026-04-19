"""SQLAlchemy ORM models for API Gateway (audit log, policies)."""

from __future__ import annotations

import uuid
from datetime import datetime, timezone

from sqlalchemy import DateTime, Enum as SAEnum, Float, Index, String, Text
from sqlalchemy.dialects.postgresql import JSON, UUID
from sqlalchemy.orm import Mapped, mapped_column

from shared.database import Base
from shared.schemas import ActionStatus, ActionType, Severity


class HealingActionLog(Base):
    """Persistent audit log of all healing actions."""

    __tablename__ = "healing_action_log"

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    timestamp: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=lambda: datetime.now(timezone.utc)
    )
    anomaly_event_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), nullable=True)
    policy_name: Mapped[str | None] = mapped_column(String(255), nullable=True)
    action_type: Mapped[str] = mapped_column(String(50), nullable=False)
    target: Mapped[str] = mapped_column(String(500), nullable=False)
    params: Mapped[dict] = mapped_column(JSON, default=dict)
    status: Mapped[str] = mapped_column(String(50), default=ActionStatus.QUEUED.value)
    result_message: Mapped[str | None] = mapped_column(Text, nullable=True)
    duration_ms: Mapped[float | None] = mapped_column(Float, nullable=True)
    executed_by: Mapped[str] = mapped_column(String(100), default="system")

    __table_args__ = (
        Index("ix_action_log_timestamp", "timestamp"),
        Index("ix_action_log_status", "status"),
    )


class AnomalyRecord(Base):
    """Stored anomaly events for querying via API."""

    __tablename__ = "anomaly_records"

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    event_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), unique=True)
    timestamp: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    anomaly_type: Mapped[str] = mapped_column(String(100))
    severity: Mapped[str] = mapped_column(String(20))
    source_metric: Mapped[str] = mapped_column(String(255))
    target_service: Mapped[str] = mapped_column(String(255))
    target_namespace: Mapped[str] = mapped_column(String(100), default="default")
    detection_model: Mapped[str] = mapped_column(String(100))
    confidence: Mapped[float] = mapped_column(Float)
    current_value: Mapped[float] = mapped_column(Float)
    expected_range: Mapped[dict] = mapped_column(JSON, default=dict)
    context: Mapped[dict] = mapped_column(JSON, default=dict)
    prediction: Mapped[dict] = mapped_column(JSON, default=dict)

    __table_args__ = (
        Index("ix_anomaly_timestamp", "timestamp"),
        Index("ix_anomaly_severity", "severity"),
        Index("ix_anomaly_service", "target_service"),
    )


class HealingPolicy(Base):
    """Healing policy stored in the database."""

    __tablename__ = "healing_policies"

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    name: Mapped[str] = mapped_column(String(255), unique=True, nullable=False)
    description: Mapped[str | None] = mapped_column(Text, nullable=True)
    enabled: Mapped[bool] = mapped_column(default=True)
    priority: Mapped[int] = mapped_column(default=100)
    spec: Mapped[dict] = mapped_column(JSON, nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=lambda: datetime.now(timezone.utc)
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=lambda: datetime.now(timezone.utc),
        onupdate=lambda: datetime.now(timezone.utc),
    )
