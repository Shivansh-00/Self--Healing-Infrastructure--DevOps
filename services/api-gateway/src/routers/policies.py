"""Healing policy CRUD endpoints."""

from __future__ import annotations

from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel, Field
from sqlalchemy import select

from shared.database import DatabaseManager

from ..auth import Role, UserContext, get_current_user, require_role
from ..models import HealingPolicy

router = APIRouter(prefix="/api/v1/policies", tags=["policies"])


class PolicyCreateRequest(BaseModel):
    name: str = Field(..., max_length=255)
    description: str | None = None
    enabled: bool = True
    priority: int = Field(100, ge=1, le=10000)
    spec: dict = Field(..., description="Full healing policy specification")


class PolicyUpdateRequest(BaseModel):
    description: str | None = None
    enabled: bool | None = None
    priority: int | None = Field(None, ge=1, le=10000)
    spec: dict | None = None


@router.get("")
async def list_policies(
    user: Annotated[UserContext, Depends(get_current_user)],
    enabled_only: bool = Query(False),
):
    """List all healing policies."""
    from ..main import app

    db: DatabaseManager = app.state.db

    async with db.session() as session:
        query = select(HealingPolicy).order_by(HealingPolicy.priority)
        if enabled_only:
            query = query.where(HealingPolicy.enabled.is_(True))

        results = (await session.execute(query)).scalars().all()
        return [
            {
                "id": str(p.id),
                "name": p.name,
                "description": p.description,
                "enabled": p.enabled,
                "priority": p.priority,
                "created_at": p.created_at.isoformat(),
                "updated_at": p.updated_at.isoformat(),
            }
            for p in results
        ]


@router.post("", status_code=201)
async def create_policy(
    body: PolicyCreateRequest,
    user: Annotated[UserContext, Depends(require_role(Role.OPERATOR))],
):
    """Create a new healing policy."""
    from ..main import app

    db: DatabaseManager = app.state.db

    async with db.session() as session:
        existing = await session.execute(
            select(HealingPolicy).where(HealingPolicy.name == body.name)
        )
        if existing.scalar_one_or_none():
            raise HTTPException(status_code=409, detail="Policy already exists")

        policy = HealingPolicy(
            name=body.name,
            description=body.description,
            enabled=body.enabled,
            priority=body.priority,
            spec=body.spec,
        )
        session.add(policy)
        await session.flush()
        return {"id": str(policy.id), "status": "created"}


@router.put("/{policy_id}")
async def update_policy(
    policy_id: UUID,
    body: PolicyUpdateRequest,
    user: Annotated[UserContext, Depends(require_role(Role.OPERATOR))],
):
    """Update an existing healing policy."""
    from ..main import app

    db: DatabaseManager = app.state.db

    async with db.session() as session:
        result = await session.execute(
            select(HealingPolicy).where(HealingPolicy.id == policy_id)
        )
        policy = result.scalar_one_or_none()
        if not policy:
            raise HTTPException(status_code=404, detail="Policy not found")

        if body.description is not None:
            policy.description = body.description
        if body.enabled is not None:
            policy.enabled = body.enabled
        if body.priority is not None:
            policy.priority = body.priority
        if body.spec is not None:
            policy.spec = body.spec

        return {"id": str(policy.id), "status": "updated"}


@router.delete("/{policy_id}", status_code=204)
async def delete_policy(
    policy_id: UUID,
    user: Annotated[UserContext, Depends(require_role(Role.ADMIN))],
):
    """Delete a healing policy (admin only)."""
    from ..main import app

    db: DatabaseManager = app.state.db

    async with db.session() as session:
        result = await session.execute(
            select(HealingPolicy).where(HealingPolicy.id == policy_id)
        )
        policy = result.scalar_one_or_none()
        if not policy:
            raise HTTPException(status_code=404, detail="Policy not found")

        await session.delete(policy)
