"""Tests for Kubernetes Lease-based leader election."""

from __future__ import annotations

import asyncio
import os
import sys
from datetime import datetime, timezone, timedelta
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, PropertyMock, patch

import pytest

_service_root = str(Path(__file__).resolve().parent.parent)
_project_root = str(Path(__file__).resolve().parent.parent.parent.parent)
for p in [_service_root, _project_root]:
    if p not in sys.path:
        sys.path.insert(0, p)

os.environ.setdefault("DATABASE_URL", "postgresql+asyncpg://test:test@localhost/test")
os.environ.setdefault("REDIS_HOST", "localhost")

from src.leader import LeaderElection


# ── Helpers ──────────────────────────────────────────────────


def _make_lease_spec(
    holder: str = "other-host:999",
    renew_time: datetime | None = None,
    duration: int = 15,
    transitions: int = 1,
):
    """Create a mock V1LeaseSpec."""
    spec = MagicMock()
    spec.holder_identity = holder
    spec.renew_time = renew_time or datetime.now(timezone.utc)
    spec.lease_duration_seconds = duration
    spec.acquire_time = datetime.now(timezone.utc) - timedelta(seconds=duration)
    spec.lease_transitions = transitions
    return spec


def _make_lease(
    holder: str = "other-host:999",
    renew_time: datetime | None = None,
    duration: int = 15,
):
    """Create a mock V1Lease."""
    lease = MagicMock()
    lease.spec = _make_lease_spec(holder=holder, renew_time=renew_time, duration=duration)
    return lease


def _make_api_exception(status: int = 404):
    """Create a mock Kubernetes ApiException."""
    import kubernetes_asyncio as k8s
    exc = k8s.client.rest.ApiException(status=status)
    return exc


def _make_election(**kwargs) -> LeaderElection:
    """Create a LeaderElection with sensible test defaults."""
    defaults = {
        "lease_name": "test-leader",
        "namespace": "test-ns",
        "identity": "test-host:1234",
        "lease_duration_s": 15,
        "renew_deadline_s": 10,
        "retry_period_s": 1,
    }
    defaults.update(kwargs)
    return LeaderElection(**defaults)


# ── Construction Tests ───────────────────────────────────────


class TestLeaderElectionInit:
    """Tests for LeaderElection initialization."""

    def test_default_identity(self):
        le = LeaderElection(lease_name="test", namespace="ns")
        assert ":" in le.identity  # hostname:pid

    def test_custom_identity(self):
        le = _make_election(identity="my-pod:42")
        assert le.identity == "my-pod:42"

    def test_initial_state(self):
        le = _make_election()
        assert le.is_leader is False
        assert le.lease_name == "test-leader"
        assert le.namespace == "test-ns"


# ── Lease Ensure Tests ───────────────────────────────────────


class TestEnsureLeaseExists:
    """Tests for _ensure_lease_exists."""

    @pytest.mark.asyncio
    async def test_lease_already_exists(self):
        le = _make_election()
        le._coord_api = MagicMock()
        le._coord_api.read_namespaced_lease = AsyncMock(return_value=_make_lease())

        await le._ensure_lease_exists()

        le._coord_api.read_namespaced_lease.assert_called_once()
        le._coord_api.create_namespaced_lease.assert_not_called()

    @pytest.mark.asyncio
    async def test_lease_created_on_404(self):
        le = _make_election()
        le._coord_api = MagicMock()
        le._coord_api.read_namespaced_lease = AsyncMock(
            side_effect=_make_api_exception(404)
        )
        le._coord_api.create_namespaced_lease = AsyncMock()

        await le._ensure_lease_exists()

        le._coord_api.create_namespaced_lease.assert_called_once()
        call_kwargs = le._coord_api.create_namespaced_lease.call_args
        assert call_kwargs[1]["namespace"] == "test-ns"

    @pytest.mark.asyncio
    async def test_non_404_error_propagates(self):
        le = _make_election()
        le._coord_api = MagicMock()
        le._coord_api.read_namespaced_lease = AsyncMock(
            side_effect=_make_api_exception(500)
        )

        with pytest.raises(Exception):
            await le._ensure_lease_exists()


# ── Try Acquire Tests ────────────────────────────────────────


class TestTryAcquire:
    """Tests for _try_acquire."""

    @pytest.mark.asyncio
    async def test_acquire_expired_lease(self):
        """Should acquire a lease whose renew_time + duration is in the past."""
        le = _make_election()
        le._coord_api = MagicMock()

        expired_time = datetime.now(timezone.utc) - timedelta(seconds=60)
        lease = _make_lease(holder="old-leader:999", renew_time=expired_time, duration=15)
        le._coord_api.read_namespaced_lease = AsyncMock(return_value=lease)
        le._coord_api.replace_namespaced_lease = AsyncMock()

        result = await le._try_acquire()

        assert result is True
        le._coord_api.replace_namespaced_lease.assert_called_once()

    @pytest.mark.asyncio
    async def test_acquire_fails_lease_held(self):
        """Should not acquire a lease that is still valid."""
        le = _make_election()
        le._coord_api = MagicMock()

        recent = datetime.now(timezone.utc) - timedelta(seconds=2)
        lease = _make_lease(holder="active-leader:111", renew_time=recent, duration=15)
        le._coord_api.read_namespaced_lease = AsyncMock(return_value=lease)

        result = await le._try_acquire()

        assert result is False
        le._coord_api.replace_namespaced_lease.assert_not_called()

    @pytest.mark.asyncio
    async def test_acquire_conflict_returns_false(self):
        """On 409 conflict, acquire should return False."""
        le = _make_election()
        le._coord_api = MagicMock()

        expired = datetime.now(timezone.utc) - timedelta(seconds=60)
        lease = _make_lease(holder="old:999", renew_time=expired, duration=15)
        le._coord_api.read_namespaced_lease = AsyncMock(return_value=lease)
        le._coord_api.replace_namespaced_lease = AsyncMock(
            side_effect=_make_api_exception(409)
        )

        result = await le._try_acquire()

        assert result is False

    @pytest.mark.asyncio
    async def test_acquire_read_error_returns_false(self):
        """If reading the lease fails, acquire should return False."""
        le = _make_election()
        le._coord_api = MagicMock()
        le._coord_api.read_namespaced_lease = AsyncMock(
            side_effect=_make_api_exception(500)
        )

        result = await le._try_acquire()

        assert result is False


# ── Try Renew Tests ──────────────────────────────────────────


class TestTryRenew:
    """Tests for _try_renew."""

    @pytest.mark.asyncio
    async def test_renew_success(self):
        le = _make_election()
        le._coord_api = MagicMock()

        lease = _make_lease(holder="test-host:1234")
        le._coord_api.read_namespaced_lease = AsyncMock(return_value=lease)
        le._coord_api.replace_namespaced_lease = AsyncMock()

        result = await le._try_renew()

        assert result is True
        le._coord_api.replace_namespaced_lease.assert_called_once()

    @pytest.mark.asyncio
    async def test_renew_fails_identity_mismatch(self):
        """If someone else holds the lease now, renew should return False."""
        le = _make_election()
        le._coord_api = MagicMock()

        lease = _make_lease(holder="someone-else:999")
        le._coord_api.read_namespaced_lease = AsyncMock(return_value=lease)

        result = await le._try_renew()

        assert result is False
        le._coord_api.replace_namespaced_lease.assert_not_called()

    @pytest.mark.asyncio
    async def test_renew_conflict_returns_false(self):
        le = _make_election()
        le._coord_api = MagicMock()

        lease = _make_lease(holder="test-host:1234")
        le._coord_api.read_namespaced_lease = AsyncMock(return_value=lease)
        le._coord_api.replace_namespaced_lease = AsyncMock(
            side_effect=_make_api_exception(409)
        )

        result = await le._try_renew()

        assert result is False

    @pytest.mark.asyncio
    async def test_renew_read_error_returns_false(self):
        le = _make_election()
        le._coord_api = MagicMock()
        le._coord_api.read_namespaced_lease = AsyncMock(
            side_effect=_make_api_exception(500)
        )

        result = await le._try_renew()

        assert result is False


# ── Leadership Callback Tests ────────────────────────────────


class TestLeadershipCallbacks:
    """Tests for leadership gain/loss callbacks."""

    @pytest.mark.asyncio
    async def test_gain_leadership_calls_callback(self):
        started_cb = AsyncMock()
        le = _make_election(on_started_leading=started_cb)
        le._is_leader = False

        await le._gain_leadership()

        assert le.is_leader is True
        started_cb.assert_called_once()

    @pytest.mark.asyncio
    async def test_lose_leadership_calls_callback(self):
        stopped_cb = AsyncMock()
        le = _make_election(on_stopped_leading=stopped_cb)
        le._is_leader = True

        await le._lose_leadership()

        assert le.is_leader is False
        stopped_cb.assert_called_once()

    @pytest.mark.asyncio
    async def test_gain_without_callback(self):
        le = _make_election()
        le._is_leader = False

        await le._gain_leadership()

        assert le.is_leader is True

    @pytest.mark.asyncio
    async def test_lose_without_callback(self):
        le = _make_election()
        le._is_leader = True

        await le._lose_leadership()

        assert le.is_leader is False

    @pytest.mark.asyncio
    async def test_callback_error_does_not_crash(self):
        """Callback errors should be caught and logged."""
        started_cb = AsyncMock(side_effect=RuntimeError("startup failed"))
        le = _make_election(on_started_leading=started_cb)
        le._is_leader = False

        # Should not raise
        await le._gain_leadership()
        assert le.is_leader is True


# ── Full Election Loop Tests ─────────────────────────────────


class TestElectionLoop:
    """Tests for the full start/stop lifecycle."""

    @pytest.mark.asyncio
    async def test_stop_sets_event(self):
        le = _make_election()
        assert le._stop.is_set() is False

        await le.stop()

        assert le._stop.is_set() is True

    @pytest.mark.asyncio
    @patch("src.leader.k8s.client.ApiClient")
    @patch("src.leader.k8s.client.CoordinationV1Api")
    async def test_start_and_stop_lifecycle(self, mock_coord_cls, mock_api_cls):
        """Start the loop, let it run one cycle, then stop it."""
        mock_api = AsyncMock()
        mock_api.close = AsyncMock()
        mock_api_cls.return_value = mock_api

        mock_coord = MagicMock()
        mock_coord.read_namespaced_lease = AsyncMock(return_value=_make_lease())
        mock_coord_cls.return_value = mock_coord

        started_cb = AsyncMock()
        le = _make_election(
            on_started_leading=started_cb,
            retry_period_s=0,  # Fast loop
        )

        # Run the loop in a task
        task = asyncio.create_task(le.start())

        # Give it time to run at least one cycle
        await asyncio.sleep(0.2)
        await le.stop()

        # Wait for clean shutdown
        await asyncio.wait_for(task, timeout=5.0)

        assert le.is_leader is False  # Should have lost leadership on stop
