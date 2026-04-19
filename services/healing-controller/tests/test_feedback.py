"""Tests for the post-action feedback loop — outcome verification and ML signals."""

from __future__ import annotations

import asyncio
import os
import sys
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

_service_root = str(Path(__file__).resolve().parent.parent)
_project_root = str(Path(__file__).resolve().parent.parent.parent.parent)
for p in [_service_root, _project_root]:
    if p not in sys.path:
        sys.path.insert(0, p)

os.environ.setdefault("DATABASE_URL", "postgresql+asyncpg://test:test@localhost/test")
os.environ.setdefault("REDIS_HOST", "localhost")

from src.feedback import (
    FeedbackLoop,
    FeedbackOutcome,
    FeedbackRequest,
    FeedbackResult,
    KAFKA_TOPIC_FEEDBACK,
)
from shared.schemas import ActionStatus


# ── Helpers ──────────────────────────────────────────────────


def _make_request(
    action_id: str = "act-001",
    policy_name: str = "test-policy",
    target: str = "api-gateway",
    namespace: str = "production",
    action_status: str = ActionStatus.SUCCESS.value,
    observation_window_s: int = 0,  # Zero for fast tests
) -> FeedbackRequest:
    return FeedbackRequest(
        action_id=action_id,
        policy_name=policy_name,
        target=target,
        namespace=namespace,
        action_status=action_status,
        observation_window_s=observation_window_s,
    )


def _make_loop(
    verify_returns: bool = True,
    kafka_producer: MagicMock | None = None,
) -> FeedbackLoop:
    """Create a FeedbackLoop with a mocked HealthVerifier."""
    verifier = MagicMock()
    verifier.verify = AsyncMock(return_value=verify_returns)
    return FeedbackLoop(
        health_verifier=verifier,
        kafka_producer=kafka_producer,
        default_observation_window_s=1,
        max_concurrent=5,
    )


# ── Submit Tests ─────────────────────────────────────────────


class TestSubmit:
    """Tests for enqueuing feedback requests."""

    @pytest.mark.asyncio
    async def test_submit_returns_feedback_id(self):
        loop = _make_loop()
        req = _make_request()
        fid = await loop.submit(req)
        assert fid == req.feedback_id
        assert loop.pending_count == 1

    @pytest.mark.asyncio
    async def test_submit_sets_default_observation_window(self):
        loop = _make_loop()
        req = _make_request(observation_window_s=0)
        await loop.submit(req)
        # When observation_window_s <= 0, submit should set default
        assert req.observation_window_s == loop._default_obs_window

    @pytest.mark.asyncio
    async def test_submit_multiple(self):
        loop = _make_loop()
        for i in range(5):
            await loop.submit(_make_request(action_id=f"act-{i}"))
        assert loop.pending_count == 5


# ── Verification Tests ───────────────────────────────────────


class TestVerification:
    """Tests for the _verify method."""

    @pytest.mark.asyncio
    @patch("src.feedback.k8s.client.ApiClient")
    async def test_verify_effective(self, mock_api_cls):
        """When health check passes, outcome should be EFFECTIVE."""
        mock_ctx = AsyncMock()
        mock_api_cls.return_value.__aenter__ = AsyncMock(return_value=mock_ctx)
        mock_api_cls.return_value.__aexit__ = AsyncMock(return_value=False)

        loop = _make_loop(verify_returns=True)
        req = _make_request(observation_window_s=0)

        result = await loop._verify(req)

        assert result.outcome == FeedbackOutcome.EFFECTIVE
        assert result.health_score == 1.0

    @pytest.mark.asyncio
    @patch("src.feedback.k8s.client.ApiClient")
    async def test_verify_ineffective(self, mock_api_cls):
        """When health check fails, outcome should be INEFFECTIVE."""
        mock_ctx = AsyncMock()
        mock_api_cls.return_value.__aenter__ = AsyncMock(return_value=mock_ctx)
        mock_api_cls.return_value.__aexit__ = AsyncMock(return_value=False)

        loop = _make_loop(verify_returns=False)
        req = _make_request(observation_window_s=0)

        result = await loop._verify(req)

        assert result.outcome == FeedbackOutcome.INEFFECTIVE
        assert result.health_score == 0.0

    @pytest.mark.asyncio
    async def test_verify_skipped_on_failed_action(self):
        """When the original action failed, verification should be SKIPPED."""
        loop = _make_loop()
        req = _make_request(action_status=ActionStatus.FAILED.value)

        result = await loop._verify(req)

        assert result.outcome == FeedbackOutcome.SKIPPED
        assert "skipping" in result.details.lower()

    @pytest.mark.asyncio
    @patch("src.feedback.k8s.client.ApiClient")
    async def test_verify_handles_health_check_error(self, mock_api_cls):
        """When health check raises, outcome should be INEFFECTIVE."""
        mock_ctx = AsyncMock()
        mock_api_cls.return_value.__aenter__ = AsyncMock(return_value=mock_ctx)
        mock_api_cls.return_value.__aexit__ = AsyncMock(return_value=False)

        loop = _make_loop()
        loop._verifier.verify = AsyncMock(side_effect=RuntimeError("connection lost"))
        req = _make_request(observation_window_s=0)

        result = await loop._verify(req)

        assert result.outcome == FeedbackOutcome.INEFFECTIVE
        assert "error" in result.details.lower()


# ── Kafka Publishing Tests ───────────────────────────────────


class TestPublishFeedback:
    """Tests for publishing feedback events to Kafka."""

    @pytest.mark.asyncio
    @patch("src.feedback.publish_event", new_callable=AsyncMock)
    async def test_publish_calls_kafka(self, mock_publish):
        producer = MagicMock()
        loop = _make_loop(kafka_producer=producer)

        result = FeedbackResult(
            feedback_id="fb-001",
            action_id="act-001",
            policy_name="test-policy",
            target="api-gateway",
            outcome=FeedbackOutcome.EFFECTIVE,
            health_score=1.0,
            details="passed",
        )

        await loop._publish_feedback(result)

        mock_publish.assert_called_once()
        call_args = mock_publish.call_args
        assert call_args[0][1] == KAFKA_TOPIC_FEEDBACK
        event = call_args[0][2]
        assert event["outcome"] == "effective"
        assert event["action_id"] == "act-001"

    @pytest.mark.asyncio
    async def test_publish_noop_without_producer(self):
        """When no kafka_producer is set, publish should be a no-op."""
        loop = _make_loop(kafka_producer=None)
        result = FeedbackResult(
            feedback_id="fb-001",
            action_id="act-001",
            policy_name="p",
            target="t",
            outcome=FeedbackOutcome.EFFECTIVE,
        )
        # Should not raise
        await loop._publish_feedback(result)

    @pytest.mark.asyncio
    @patch("src.feedback.publish_event", new_callable=AsyncMock)
    async def test_publish_handles_error(self, mock_publish):
        """Kafka publish errors should be logged, not raised."""
        mock_publish.side_effect = Exception("broker down")
        loop = _make_loop(kafka_producer=MagicMock())

        result = FeedbackResult(
            feedback_id="fb-002",
            action_id="act-002",
            policy_name="p",
            target="t",
            outcome=FeedbackOutcome.INEFFECTIVE,
        )
        # Should not raise
        await loop._publish_feedback(result)


# ── CRD Status Update Tests ─────────────────────────────────


class TestUpdateCrdStatus:
    """Tests for incrementing CRD status counters."""

    @pytest.mark.asyncio
    @patch("src.feedback.k8s.client.ApiClient")
    async def test_update_increments_success(self, mock_api_cls):
        mock_ctx = AsyncMock()
        mock_api_cls.return_value.__aenter__ = AsyncMock(return_value=mock_ctx)
        mock_api_cls.return_value.__aexit__ = AsyncMock(return_value=False)

        mock_crd_api = MagicMock()
        mock_existing = {
            "status": {
                "totalExecutions": 10,
                "successCount": 8,
                "failureCount": 2,
            }
        }
        mock_crd_api.get_namespaced_custom_object = AsyncMock(return_value=mock_existing)
        mock_crd_api.patch_namespaced_custom_object_status = AsyncMock()

        with patch("src.feedback.k8s.client.CustomObjectsApi", return_value=mock_crd_api):
            loop = _make_loop()
            result = FeedbackResult(
                feedback_id="fb-001",
                action_id="act-001",
                policy_name="test-policy",
                target="t",
                outcome=FeedbackOutcome.EFFECTIVE,
            )
            await loop._update_crd_status(result)

            mock_crd_api.patch_namespaced_custom_object_status.assert_called_once()

    @pytest.mark.asyncio
    async def test_update_skipped_without_policy_name(self):
        """Should skip when policy_name is empty."""
        loop = _make_loop()
        result = FeedbackResult(
            feedback_id="fb-001",
            action_id="act-001",
            policy_name="",
            target="t",
            outcome=FeedbackOutcome.EFFECTIVE,
        )
        # Should not raise or call any API
        await loop._update_crd_status(result)


# ── Stats Tests ──────────────────────────────────────────────


class TestStats:
    """Tests for the stats property."""

    def test_empty_stats(self):
        loop = _make_loop()
        stats = loop.stats
        assert stats["total_verified"] == 0
        assert stats["effectiveness_rate"] == 0.0
        assert stats["pending"] == 0

    def test_stats_with_results(self):
        loop = _make_loop()
        loop._results = [
            FeedbackResult(feedback_id="1", action_id="a", policy_name="p", target="t",
                           outcome=FeedbackOutcome.EFFECTIVE),
            FeedbackResult(feedback_id="2", action_id="b", policy_name="p", target="t",
                           outcome=FeedbackOutcome.EFFECTIVE),
            FeedbackResult(feedback_id="3", action_id="c", policy_name="p", target="t",
                           outcome=FeedbackOutcome.INEFFECTIVE),
        ]
        stats = loop.stats
        assert stats["total_verified"] == 3
        assert stats["effective"] == 2
        assert stats["ineffective"] == 1
        assert stats["effectiveness_rate"] == pytest.approx(0.6667, abs=0.001)


# ── Worker Lifecycle Tests ───────────────────────────────────


class TestWorkerLifecycle:
    """Tests for starting and stopping the feedback loop workers."""

    @pytest.mark.asyncio
    async def test_start_creates_workers(self):
        loop = _make_loop()
        await loop.start(num_workers=3)
        assert len(loop._workers) == 3
        assert loop._running is True
        await loop.stop()

    @pytest.mark.asyncio
    async def test_stop_cancels_workers(self):
        loop = _make_loop()
        await loop.start(num_workers=2)
        await loop.stop()
        assert loop._running is False
        assert len(loop._workers) == 0

    @pytest.mark.asyncio
    async def test_double_start_is_noop(self):
        loop = _make_loop()
        await loop.start(num_workers=2)
        await loop.start(num_workers=2)  # Should not double-start
        assert len(loop._workers) == 2
        await loop.stop()

    @pytest.mark.asyncio
    @patch("src.feedback.k8s.client.ApiClient")
    @patch("src.feedback.publish_event", new_callable=AsyncMock)
    async def test_worker_processes_queue(self, mock_publish, mock_api_cls):
        """End-to-end: submit a request and verify the worker processes it."""
        mock_ctx = AsyncMock()
        mock_api_cls.return_value.__aenter__ = AsyncMock(return_value=mock_ctx)
        mock_api_cls.return_value.__aexit__ = AsyncMock(return_value=False)

        loop = _make_loop(verify_returns=True, kafka_producer=MagicMock())

        # Patch _update_crd_status to avoid real K8s calls
        loop._update_crd_status = AsyncMock()

        await loop.start(num_workers=1)
        req = _make_request(observation_window_s=0)
        await loop.submit(req)

        # Give worker time to process
        await asyncio.sleep(0.5)

        assert len(loop._results) >= 1
        assert loop._results[0].outcome == FeedbackOutcome.EFFECTIVE

        await loop.stop()
