"""Tests for the API Gateway service."""

from __future__ import annotations

import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient

# Ensure service root and project root are on sys.path
_service_root = str(Path(__file__).resolve().parent.parent)
_project_root = str(Path(__file__).resolve().parent.parent.parent.parent)
for p in [_service_root, _project_root]:
    if p not in sys.path:
        sys.path.insert(0, p)

# Patch settings before importing modules
os.environ.setdefault("JWT_SECRET_KEY", "test-secret-key-for-unit-tests-only")
os.environ.setdefault("DATABASE_URL", "postgresql+asyncpg://test:test@localhost/test")
os.environ.setdefault("REDIS_HOST", "localhost")

from src.auth import Role, UserContext, create_access_token, get_current_user
from src.rate_limiter import rate_limit


# ── Auth Tests ──────────────────────────────────────────────


class TestJWTAuth:
    def test_create_and_decode_token(self):
        token = create_access_token("user-1", Role.ADMIN)
        assert isinstance(token, str)
        parts = token.split(".")
        assert len(parts) == 3  # header.payload.signature

    def test_different_roles_produce_different_tokens(self):
        t1 = create_access_token("user-1", Role.VIEWER)
        t2 = create_access_token("user-1", Role.ADMIN)
        assert t1 != t2

    @pytest.mark.asyncio
    async def test_valid_token_returns_user_context(self):
        token = create_access_token("user-42", Role.OPERATOR)

        mock_creds = MagicMock()
        mock_creds.credentials = token

        user = await get_current_user(mock_creds)
        assert user.user_id == "user-42"
        assert user.role == Role.OPERATOR

    @pytest.mark.asyncio
    async def test_invalid_token_raises_401(self):
        mock_creds = MagicMock()
        mock_creds.credentials = "invalid.jwt.token"

        with pytest.raises(Exception) as exc_info:
            await get_current_user(mock_creds)
        assert exc_info.value.status_code == 401


# ── Rate Limiter Tests ──────────────────────────────────────


class TestRateLimiter:
    @pytest.mark.asyncio
    async def test_rate_limiter_permits_within_limit(self):
        """Verify that requests within the limit are not blocked."""
        mock_redis = AsyncMock()
        mock_pipe = AsyncMock()
        mock_redis.pipeline.return_value = mock_pipe
        mock_pipe.execute.return_value = [None, None, 1, None]  # zcard = 1

        mock_request = MagicMock()
        mock_request.client.host = "127.0.0.1"

        # Should not raise
        await rate_limit(mock_request, mock_redis)

    @pytest.mark.asyncio
    async def test_rate_limiter_blocks_over_limit(self):
        """Verify that requests exceeding the limit raise 429."""
        mock_redis = AsyncMock()
        mock_pipe = AsyncMock()
        mock_redis.pipeline.return_value = mock_pipe
        mock_pipe.execute.return_value = [None, None, 9999, None]  # way over limit

        mock_request = MagicMock()
        mock_request.client.host = "10.0.0.1"

        with pytest.raises(Exception) as exc_info:
            await rate_limit(mock_request, mock_redis)
        assert exc_info.value.status_code == 429
