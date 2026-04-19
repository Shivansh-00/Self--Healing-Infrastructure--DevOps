"""Audit Trail — SQLAlchemy ORM models for persistent healing action history.

Stores every healing action, runbook execution, rollback, and health check
in PostgreSQL for full audit traceability, compliance, and analytics.

Tables:
    - ``healing_actions``    — Individual action executions
    - ``runbook_executions`` — Multi-step runbook runs with step details
    - ``rollback_events``    — Rollback attempts with per-action results

Repository class provides async CRUD with pagination and filtering.
"""

from __future__ import annotations

import uuid
from datetime import datetime, timezone
from typing import Any

from sqlalchemy import (
    Column,
    DateTime,
    Enum as SAEnum,
    Float,
    Index,
    Integer,
    String,
    Text,
    func,
    select,
)
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.ext.asyncio import AsyncSession

from shared.database import Base
from shared.logging import get_logger
from shared.schemas import ActionStatus, ActionType

logger = get_logger(__name__)


# ---------------------------------------------------------------------------
# ORM Models
# ---------------------------------------------------------------------------

class HealingActionModel(Base):
    """Persisted record of a single healing action execution."""

    __tablename__ = "healing_actions"

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    timestamp = Column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
        index=True,
    )
    anomaly_event_id = Column(UUID(as_uuid=True), nullable=True, index=True)
    policy_name = Column(String(255), nullable=True, index=True)
    action_type = Column(String(50), nullable=False, index=True)
    target = Column(String(255), nullable=False, index=True)
    namespace = Column(String(255), nullable=False, default="default")
    params = Column(JSONB, nullable=False, default=dict)
    status = Column(String(50), nullable=False, index=True)
    result_message = Column(Text, nullable=True)
    duration_ms = Column(Float, nullable=True)
    executed_by = Column(String(100), nullable=False, default="healing-controller")
    context = Column(JSONB, nullable=False, default=dict)

    __table_args__ = (
        Index("ix_healing_actions_target_ts", "target", "timestamp"),
        Index("ix_healing_actions_status_ts", "status", "timestamp"),
    )

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": str(self.id),
            "timestamp": self.timestamp.isoformat() if self.timestamp else None,
            "anomaly_event_id": str(self.anomaly_event_id) if self.anomaly_event_id else None,
            "policy_name": self.policy_name,
            "action_type": self.action_type,
            "target": self.target,
            "namespace": self.namespace,
            "params": self.params,
            "status": self.status,
            "result_message": self.result_message,
            "duration_ms": self.duration_ms,
            "executed_by": self.executed_by,
        }


class RunbookExecutionModel(Base):
    """Persisted record of a multi-step runbook execution."""

    __tablename__ = "runbook_executions"

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    run_id = Column(String(64), nullable=False, unique=True, index=True)
    runbook_name = Column(String(255), nullable=False, index=True)
    policy_name = Column(String(255), nullable=True, index=True)
    target = Column(String(255), nullable=False, index=True)
    namespace = Column(String(255), nullable=False, default="default")
    overall_status = Column(String(50), nullable=False, index=True)
    steps = Column(JSONB, nullable=False, default=list)
    rollback_performed = Column(String(5), nullable=False, default="false")
    duration_ms = Column(Float, nullable=True)
    started_at = Column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
        index=True,
    )
    finished_at = Column(DateTime(timezone=True), nullable=True)
    context = Column(JSONB, nullable=False, default=dict)

    __table_args__ = (
        Index("ix_runbook_exec_target_ts", "target", "started_at"),
    )

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": str(self.id),
            "run_id": self.run_id,
            "runbook_name": self.runbook_name,
            "policy_name": self.policy_name,
            "target": self.target,
            "namespace": self.namespace,
            "overall_status": self.overall_status,
            "steps": self.steps,
            "rollback_performed": self.rollback_performed,
            "duration_ms": self.duration_ms,
            "started_at": self.started_at.isoformat() if self.started_at else None,
            "finished_at": self.finished_at.isoformat() if self.finished_at else None,
        }


class RollbackEventModel(Base):
    """Persisted record of a rollback operation."""

    __tablename__ = "rollback_events"

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    plan_id = Column(String(64), nullable=False, index=True)
    session_id = Column(String(64), nullable=True, index=True)
    strategy = Column(String(20), nullable=False)
    total_actions = Column(Integer, nullable=False, default=0)
    rolled_back = Column(Integer, nullable=False, default=0)
    failed = Column(Integer, nullable=False, default=0)
    skipped = Column(Integer, nullable=False, default=0)
    duration_ms = Column(Float, nullable=True)
    details = Column(JSONB, nullable=False, default=list)
    timestamp = Column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
        index=True,
    )

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": str(self.id),
            "plan_id": self.plan_id,
            "session_id": self.session_id,
            "strategy": self.strategy,
            "total_actions": self.total_actions,
            "rolled_back": self.rolled_back,
            "failed": self.failed,
            "skipped": self.skipped,
            "duration_ms": self.duration_ms,
            "timestamp": self.timestamp.isoformat() if self.timestamp else None,
        }


# ---------------------------------------------------------------------------
# Repository (async data access)
# ---------------------------------------------------------------------------

class AuditRepository:
    """Async CRUD repository for the healing audit trail."""

    def __init__(self, session_factory):
        """
        Args:
            session_factory: An ``async_sessionmaker`` or callable that yields
                             an ``AsyncSession``.
        """
        self._session_factory = session_factory

    # ---- Healing actions ----

    async def record_action(
        self,
        anomaly_event_id: uuid.UUID | str | None,
        policy_name: str | None,
        action_type: str,
        target: str,
        namespace: str,
        params: dict[str, Any],
        status: str,
        result_message: str,
        duration_ms: float,
        context: dict[str, Any] | None = None,
    ) -> HealingActionModel:
        async with self._session_factory() as session:
            record = HealingActionModel(
                anomaly_event_id=(
                    uuid.UUID(str(anomaly_event_id)) if anomaly_event_id else None
                ),
                policy_name=policy_name,
                action_type=action_type,
                target=target,
                namespace=namespace,
                params=params,
                status=status,
                result_message=result_message,
                duration_ms=duration_ms,
                context=context or {},
            )
            session.add(record)
            await session.commit()
            await session.refresh(record)
            return record

    async def list_actions(
        self,
        target: str | None = None,
        status: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[list[HealingActionModel], int]:
        """Return paginated list of actions + total count."""
        async with self._session_factory() as session:
            query = select(HealingActionModel)
            count_query = select(func.count()).select_from(HealingActionModel)

            if target:
                query = query.where(HealingActionModel.target == target)
                count_query = count_query.where(HealingActionModel.target == target)
            if status:
                query = query.where(HealingActionModel.status == status)
                count_query = count_query.where(HealingActionModel.status == status)

            query = query.order_by(HealingActionModel.timestamp.desc())
            query = query.limit(limit).offset(offset)

            result = await session.execute(query)
            actions = list(result.scalars().all())

            count_result = await session.execute(count_query)
            total = count_result.scalar() or 0

            return actions, total

    async def get_action(self, action_id: uuid.UUID) -> HealingActionModel | None:
        async with self._session_factory() as session:
            result = await session.execute(
                select(HealingActionModel).where(HealingActionModel.id == action_id)
            )
            return result.scalar_one_or_none()

    # ---- Runbook executions ----

    async def record_runbook_execution(
        self,
        run_id: str,
        runbook_name: str,
        policy_name: str | None,
        target: str,
        namespace: str,
        overall_status: str,
        steps: list[dict[str, Any]],
        rollback_performed: bool,
        duration_ms: float,
        context: dict[str, Any] | None = None,
    ) -> RunbookExecutionModel:
        async with self._session_factory() as session:
            record = RunbookExecutionModel(
                run_id=run_id,
                runbook_name=runbook_name,
                policy_name=policy_name,
                target=target,
                namespace=namespace,
                overall_status=overall_status,
                steps=steps,
                rollback_performed=str(rollback_performed).lower(),
                duration_ms=duration_ms,
                finished_at=datetime.now(timezone.utc),
                context=context or {},
            )
            session.add(record)
            await session.commit()
            await session.refresh(record)
            return record

    async def list_runbook_executions(
        self,
        target: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[list[RunbookExecutionModel], int]:
        async with self._session_factory() as session:
            query = select(RunbookExecutionModel)
            count_query = select(func.count()).select_from(RunbookExecutionModel)

            if target:
                query = query.where(RunbookExecutionModel.target == target)
                count_query = count_query.where(RunbookExecutionModel.target == target)

            query = query.order_by(RunbookExecutionModel.started_at.desc())
            query = query.limit(limit).offset(offset)

            result = await session.execute(query)
            records = list(result.scalars().all())

            count_result = await session.execute(count_query)
            total = count_result.scalar() or 0

            return records, total

    # ---- Rollback events ----

    async def record_rollback(
        self,
        plan_id: str,
        session_id: str | None,
        strategy: str,
        total_actions: int,
        rolled_back: int,
        failed: int,
        skipped: int,
        duration_ms: float,
        details: list[dict[str, Any]] | None = None,
    ) -> RollbackEventModel:
        async with self._session_factory() as session:
            record = RollbackEventModel(
                plan_id=plan_id,
                session_id=session_id,
                strategy=strategy,
                total_actions=total_actions,
                rolled_back=rolled_back,
                failed=failed,
                skipped=skipped,
                duration_ms=duration_ms,
                details=details or [],
            )
            session.add(record)
            await session.commit()
            await session.refresh(record)
            return record

    # ---- Analytics ----

    async def action_counts_by_type(self, hours: int = 24) -> dict[str, int]:
        """Count actions by type within the last N hours."""
        async with self._session_factory() as session:
            cutoff = datetime.now(timezone.utc).replace(
                hour=datetime.now(timezone.utc).hour - min(hours, 23)
            )
            query = (
                select(
                    HealingActionModel.action_type,
                    func.count().label("cnt"),
                )
                .where(HealingActionModel.timestamp >= cutoff)
                .group_by(HealingActionModel.action_type)
            )
            result = await session.execute(query)
            return {row.action_type: row.cnt for row in result}

    async def action_counts_by_status(self, hours: int = 24) -> dict[str, int]:
        async with self._session_factory() as session:
            cutoff = datetime.now(timezone.utc).replace(
                hour=datetime.now(timezone.utc).hour - min(hours, 23)
            )
            query = (
                select(
                    HealingActionModel.status,
                    func.count().label("cnt"),
                )
                .where(HealingActionModel.timestamp >= cutoff)
                .group_by(HealingActionModel.status)
            )
            result = await session.execute(query)
            return {row.status: row.cnt for row in result}
