"""Anomaly listing and querying endpoints."""

from __future__ import annotations

from datetime import datetime
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Query
from sqlalchemy import func, select

from shared.database import DatabaseManager
from shared.schemas import Severity

from ..auth import UserContext, get_current_user
from ..models import AnomalyRecord

router = APIRouter(prefix="/api/v1/anomalies", tags=["anomalies"])


@router.get("")
async def list_anomalies(
    user: Annotated[UserContext, Depends(get_current_user)],
    page: int = Query(1, ge=1),
    page_size: int = Query(50, ge=1, le=200),
    severity: Severity | None = None,
    since: datetime | None = None,
    target_service: str | None = None,
):
    """List detected anomalies with filtering and pagination."""
    from ..main import app

    db: DatabaseManager = app.state.db

    async with db.session() as session:
        query = select(AnomalyRecord).order_by(AnomalyRecord.timestamp.desc())
        count_query = select(func.count()).select_from(AnomalyRecord)

        if severity:
            query = query.where(AnomalyRecord.severity == severity.value)
            count_query = count_query.where(AnomalyRecord.severity == severity.value)
        if since:
            query = query.where(AnomalyRecord.timestamp >= since)
            count_query = count_query.where(AnomalyRecord.timestamp >= since)
        if target_service:
            query = query.where(AnomalyRecord.target_service == target_service)
            count_query = count_query.where(
                AnomalyRecord.target_service == target_service
            )

        total = (await session.execute(count_query)).scalar_one()
        offset = (page - 1) * page_size
        results = (
            await session.execute(query.offset(offset).limit(page_size))
        ).scalars().all()

        items = [
            {
                "event_id": str(r.event_id),
                "timestamp": r.timestamp.isoformat(),
                "anomaly_type": r.anomaly_type,
                "severity": r.severity,
                "source_metric": r.source_metric,
                "target_service": r.target_service,
                "detection_model": r.detection_model,
                "confidence": r.confidence,
                "current_value": r.current_value,
            }
            for r in results
        ]

    return {"items": items, "total": total, "page": page, "page_size": page_size}


@router.get("/{event_id}")
async def get_anomaly(
    event_id: UUID,
    user: Annotated[UserContext, Depends(get_current_user)],
):
    """Get a single anomaly event by ID."""
    from fastapi import HTTPException

    from ..main import app

    db: DatabaseManager = app.state.db

    async with db.session() as session:
        result = await session.execute(
            select(AnomalyRecord).where(AnomalyRecord.event_id == event_id)
        )
        record = result.scalar_one_or_none()
        if not record:
            raise HTTPException(status_code=404, detail="Anomaly not found")

        return {
            "event_id": str(record.event_id),
            "timestamp": record.timestamp.isoformat(),
            "anomaly_type": record.anomaly_type,
            "severity": record.severity,
            "source_metric": record.source_metric,
            "target_service": record.target_service,
            "target_namespace": record.target_namespace,
            "detection_model": record.detection_model,
            "confidence": record.confidence,
            "current_value": record.current_value,
            "expected_range": record.expected_range,
            "context": record.context,
            "prediction": record.prediction,
        }
