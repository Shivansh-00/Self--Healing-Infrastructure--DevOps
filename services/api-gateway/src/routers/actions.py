"""Healing action audit log and manual trigger endpoints."""

from __future__ import annotations

from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy import func, select

from shared.database import DatabaseManager
from shared.schemas import ActionStatus, HealingActionRequest

from ..auth import Role, UserContext, get_current_user, require_role
from ..models import HealingActionLog

router = APIRouter(prefix="/api/v1/actions", tags=["actions"])


@router.get("")
async def list_actions(
    user: Annotated[UserContext, Depends(get_current_user)],
    page: int = Query(1, ge=1),
    page_size: int = Query(50, ge=1, le=200),
    status: ActionStatus | None = None,
):
    """List healing action audit log with pagination."""
    from ..main import app

    db: DatabaseManager = app.state.db

    async with db.session() as session:
        query = select(HealingActionLog).order_by(HealingActionLog.timestamp.desc())
        count_query = select(func.count()).select_from(HealingActionLog)

        if status:
            query = query.where(HealingActionLog.status == status.value)
            count_query = count_query.where(
                HealingActionLog.status == status.value
            )

        total = (await session.execute(count_query)).scalar_one()
        offset = (page - 1) * page_size
        results = (
            await session.execute(query.offset(offset).limit(page_size))
        ).scalars().all()

        items = [
            {
                "action_id": str(r.id),
                "timestamp": r.timestamp.isoformat(),
                "action_type": r.action_type,
                "target": r.target,
                "status": r.status,
                "policy_name": r.policy_name,
                "duration_ms": r.duration_ms,
                "executed_by": r.executed_by,
            }
            for r in results
        ]

    return {"items": items, "total": total, "page": page, "page_size": page_size}


@router.post("/execute", status_code=202)
async def execute_action(
    body: HealingActionRequest,
    user: Annotated[UserContext, Depends(require_role(Role.ADMIN))],
):
    """Manually trigger a healing action (admin only). Publishes to Kafka."""
    from shared.kafka_utils import publish_event

    from ..main import app

    db: DatabaseManager = app.state.db
    producer = app.state.kafka_producer

    action_record = HealingActionLog(
        action_type=body.action_type.value,
        target=body.target,
        params=body.params,
        status=ActionStatus.QUEUED.value,
        executed_by=user.user_id,
    )

    async with db.session() as session:
        session.add(action_record)
        await session.flush()
        action_id = action_record.id

    await publish_event(
        producer,
        "actions.manual",
        {
            "action_id": str(action_id),
            "action_type": body.action_type.value,
            "target": body.target,
            "params": body.params,
            "triggered_by": user.user_id,
        },
        key=body.target,
    )

    return {"action_id": str(action_id), "status": "queued"}
