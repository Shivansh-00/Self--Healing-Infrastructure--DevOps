"""Kubernetes Lease-based leader election for the Healing Controller.

Only the leader instance consumes Kafka anomaly events and runs the
kopf CRD operator.  Non-leaders stay in standby, continuously
contesting the lease, and take over automatically when the
current leader's lease expires.

Uses ``kubernetes-asyncio`` ``CoordinationV1Api`` — no extra deps.
"""

from __future__ import annotations

import asyncio
import os
import socket
from datetime import datetime, timezone, timedelta
from typing import Callable, Coroutine, Any

import kubernetes_asyncio as k8s

from shared.logging import get_logger

logger = get_logger(__name__)


class LeaderElection:
    """Async leader election via a Kubernetes Lease object.

    Parameters
    ----------
    lease_name:
        Name of the Lease resource.
    namespace:
        Namespace for the Lease.
    identity:
        Unique identity of this candidate (defaults to ``hostname:pid``).
    lease_duration_s:
        How long a lease is valid before other candidates may contest.
    renew_deadline_s:
        Max time the leader tries to renew before giving up leadership.
    retry_period_s:
        How often a non-leader retries to acquire.
    on_started_leading:
        Coroutine to call when this instance becomes the leader.
    on_stopped_leading:
        Coroutine to call when this instance loses leadership.
    """

    def __init__(
        self,
        *,
        lease_name: str = "healing-controller-leader",
        namespace: str = "production",
        identity: str | None = None,
        lease_duration_s: int = 15,
        renew_deadline_s: int = 10,
        retry_period_s: int = 2,
        on_started_leading: Callable[[], Coroutine[Any, Any, None]] | None = None,
        on_stopped_leading: Callable[[], Coroutine[Any, Any, None]] | None = None,
    ) -> None:
        self.lease_name = lease_name
        self.namespace = namespace
        self.identity = identity or f"{socket.gethostname()}:{os.getpid()}"
        self.lease_duration_s = lease_duration_s
        self.renew_deadline_s = renew_deadline_s
        self.retry_period_s = retry_period_s
        self._on_started_leading = on_started_leading
        self._on_stopped_leading = on_stopped_leading

        self._is_leader = False
        self._stop = asyncio.Event()
        self._coord_api: k8s.client.CoordinationV1Api | None = None
        self._api_client: k8s.client.ApiClient | None = None

    @property
    def is_leader(self) -> bool:
        return self._is_leader

    async def start(self) -> None:
        """Begin the leader election loop (run as a background task)."""
        self._api_client = k8s.client.ApiClient()
        self._coord_api = k8s.client.CoordinationV1Api(self._api_client)

        await self._ensure_lease_exists()

        logger.info(
            "leader_election_started",
            identity=self.identity,
            lease=self.lease_name,
            namespace=self.namespace,
        )

        while not self._stop.is_set():
            try:
                if self._is_leader:
                    renewed = await self._try_renew()
                    if not renewed:
                        await self._lose_leadership()
                else:
                    acquired = await self._try_acquire()
                    if acquired:
                        await self._gain_leadership()
            except Exception as exc:
                logger.warning("leader_election_error", error=str(exc))

            try:
                await asyncio.wait_for(
                    self._stop.wait(),
                    timeout=self.retry_period_s,
                )
                break  # stop requested
            except asyncio.TimeoutError:
                pass

        # Clean shutdown
        if self._is_leader:
            await self._lose_leadership()
        if self._api_client:
            await self._api_client.close()

        logger.info("leader_election_stopped", identity=self.identity)

    async def stop(self) -> None:
        """Signal the election loop to stop."""
        self._stop.set()

    # ------------------------------------------------------------------
    # Lease management
    # ------------------------------------------------------------------

    async def _ensure_lease_exists(self) -> None:
        """Create the Lease object if it doesn't exist."""
        assert self._coord_api is not None
        try:
            await self._coord_api.read_namespaced_lease(
                name=self.lease_name, namespace=self.namespace,
            )
        except k8s.client.rest.ApiException as exc:
            if exc.status == 404:
                now = datetime.now(timezone.utc)
                lease = k8s.client.V1Lease(
                    metadata=k8s.client.V1ObjectMeta(
                        name=self.lease_name,
                        namespace=self.namespace,
                    ),
                    spec=k8s.client.V1LeaseSpec(
                        holder_identity=self.identity,
                        lease_duration_seconds=self.lease_duration_s,
                        acquire_time=now,
                        renew_time=now,
                        lease_transitions=0,
                    ),
                )
                await self._coord_api.create_namespaced_lease(
                    namespace=self.namespace, body=lease,
                )
                logger.info("lease_created", lease=self.lease_name)
            else:
                raise

    async def _try_acquire(self) -> bool:
        """Attempt to acquire the lease."""
        assert self._coord_api is not None
        try:
            lease = await self._coord_api.read_namespaced_lease(
                name=self.lease_name, namespace=self.namespace,
            )
        except k8s.client.rest.ApiException:
            return False

        spec = lease.spec
        now = datetime.now(timezone.utc)

        holder = spec.holder_identity or ""
        renew_time = spec.renew_time

        # Lease is expired if renew_time + duration < now
        if holder and renew_time:
            if isinstance(renew_time, str):
                renew_time = datetime.fromisoformat(renew_time.replace("Z", "+00:00"))
            elif renew_time.tzinfo is None:
                renew_time = renew_time.replace(tzinfo=timezone.utc)
            expiry = renew_time + timedelta(seconds=spec.lease_duration_seconds or self.lease_duration_s)
            if now < expiry:
                return False  # Lease still held by someone else

        # Lease is free or expired — attempt to claim
        spec.holder_identity = self.identity
        spec.acquire_time = now
        spec.renew_time = now
        spec.lease_duration_seconds = self.lease_duration_s
        spec.lease_transitions = (spec.lease_transitions or 0) + 1

        try:
            await self._coord_api.replace_namespaced_lease(
                name=self.lease_name,
                namespace=self.namespace,
                body=lease,
            )
            return True
        except k8s.client.rest.ApiException as exc:
            if exc.status == 409:
                return False  # Conflict — another candidate won
            raise

    async def _try_renew(self) -> bool:
        """Try to renew the lease as the current holder."""
        assert self._coord_api is not None
        try:
            lease = await self._coord_api.read_namespaced_lease(
                name=self.lease_name, namespace=self.namespace,
            )
        except k8s.client.rest.ApiException:
            return False

        if lease.spec.holder_identity != self.identity:
            return False  # Someone else took it

        now = datetime.now(timezone.utc)
        lease.spec.renew_time = now

        try:
            await self._coord_api.replace_namespaced_lease(
                name=self.lease_name,
                namespace=self.namespace,
                body=lease,
            )
            return True
        except k8s.client.rest.ApiException as exc:
            if exc.status == 409:
                return False
            raise

    # ------------------------------------------------------------------
    # Callbacks
    # ------------------------------------------------------------------

    async def _gain_leadership(self) -> None:
        self._is_leader = True
        logger.info("leadership_gained", identity=self.identity)
        if self._on_started_leading:
            try:
                await self._on_started_leading()
            except Exception as exc:
                logger.error("on_started_leading_error", error=str(exc))

    async def _lose_leadership(self) -> None:
        self._is_leader = False
        logger.info("leadership_lost", identity=self.identity)
        if self._on_stopped_leading:
            try:
                await self._on_stopped_leading()
            except Exception as exc:
                logger.error("on_stopped_leading_error", error=str(exc))
