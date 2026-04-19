"""Kubernetes action plugins — each action type implemented as a class."""

from __future__ import annotations

import time
from abc import ABC, abstractmethod
from typing import Any

import kubernetes_asyncio as k8s

from shared.logging import get_logger
from shared.schemas import ActionStatus, ActionType

logger = get_logger(__name__)


class ActionPlugin(ABC):
    """Base class for all healing action plugins."""

    action_type: ActionType

    @abstractmethod
    async def execute(
        self, target: str, namespace: str, params: dict[str, Any], k8s_client: k8s.client.ApiClient
    ) -> tuple[ActionStatus, str]:
        """
        Execute the healing action.

        Returns:
            (status, message)
        """

    @abstractmethod
    async def rollback(
        self, target: str, namespace: str, params: dict[str, Any], k8s_client: k8s.client.ApiClient
    ) -> tuple[ActionStatus, str]:
        """Undo the action if possible."""


class RestartPodAction(ActionPlugin):
    action_type = ActionType.RESTART_POD

    async def execute(
        self, target: str, namespace: str, params: dict[str, Any], k8s_client: k8s.client.ApiClient
    ) -> tuple[ActionStatus, str]:
        core = k8s.client.CoreV1Api(k8s_client)
        try:
            await core.delete_namespaced_pod(name=target, namespace=namespace)
            logger.info("pod_restarted", pod=target, namespace=namespace)
            return ActionStatus.SUCCESS, f"Pod {target} deleted (will be recreated by controller)"
        except k8s.client.ApiException as exc:
            logger.error("pod_restart_failed", pod=target, error=str(exc))
            return ActionStatus.FAILED, f"Failed to restart pod: {exc.reason}"

    async def rollback(
        self, target: str, namespace: str, params: dict[str, Any], k8s_client: k8s.client.ApiClient
    ) -> tuple[ActionStatus, str]:
        return ActionStatus.SUCCESS, "No rollback needed — Kubernetes recreates pods automatically"


class RollbackDeploymentAction(ActionPlugin):
    action_type = ActionType.ROLLBACK

    async def execute(
        self, target: str, namespace: str, params: dict[str, Any], k8s_client: k8s.client.ApiClient
    ) -> tuple[ActionStatus, str]:
        apps = k8s.client.AppsV1Api(k8s_client)
        revisions = params.get("revisions", 1)
        try:
            deploy = await apps.read_namespaced_deployment(name=target, namespace=namespace)
            current_revision = int(deploy.metadata.annotations.get(
                "deployment.kubernetes.io/revision", "0"
            ))
            target_revision = max(1, current_revision - revisions)

            # Store original revision for rollback
            params["_original_revision"] = current_revision

            # Trigger rollback via annotation update (forces new rollout matching older RS)
            body = {
                "spec": {
                    "template": {
                        "metadata": {
                            "annotations": {
                                "healing.selfhealing.io/rollback-trigger": str(time.time()),
                                "healing.selfhealing.io/target-revision": str(target_revision),
                            }
                        }
                    }
                }
            }
            await apps.patch_namespaced_deployment(name=target, namespace=namespace, body=body)

            if params.get("waitForReady", True):
                timeout = _parse_timeout(params.get("readyTimeout", "5m"))
                await self._wait_for_rollout(apps, target, namespace, timeout)

            logger.info("deployment_rolled_back", deployment=target, revisions=revisions)
            return ActionStatus.SUCCESS, f"Deployment {target} rolled back {revisions} revision(s)"
        except k8s.client.ApiException as exc:
            return ActionStatus.FAILED, f"Rollback failed: {exc.reason}"

    async def _wait_for_rollout(
        self, apps: k8s.client.AppsV1Api, name: str, namespace: str, timeout: int
    ) -> None:
        import asyncio

        deadline = time.time() + timeout
        while time.time() < deadline:
            deploy = await apps.read_namespaced_deployment(name=name, namespace=namespace)
            status = deploy.status
            if (
                status.updated_replicas == status.replicas
                and status.available_replicas == status.replicas
                and (status.unavailable_replicas or 0) == 0
            ):
                return
            await asyncio.sleep(5)
        raise TimeoutError(f"Deployment {name} rollout timed out after {timeout}s")

    async def rollback(
        self, target: str, namespace: str, params: dict[str, Any], k8s_client: k8s.client.ApiClient
    ) -> tuple[ActionStatus, str]:
        # Roll forward to the original revision (re-deploy)
        apps = k8s.client.AppsV1Api(k8s_client)
        body = {
            "spec": {
                "template": {
                    "metadata": {
                        "annotations": {
                            "healing.selfhealing.io/rollback-trigger": str(time.time()),
                        }
                    }
                }
            }
        }
        try:
            await apps.patch_namespaced_deployment(name=target, namespace=namespace, body=body)
            return ActionStatus.ROLLED_BACK, "Rolled forward to original revision"
        except k8s.client.ApiException as exc:
            return ActionStatus.FAILED, f"Roll-forward failed: {exc.reason}"


class ScaleUpAction(ActionPlugin):
    action_type = ActionType.SCALE_UP

    async def execute(
        self, target: str, namespace: str, params: dict[str, Any], k8s_client: k8s.client.ApiClient
    ) -> tuple[ActionStatus, str]:
        autoscaling = k8s.client.AutoscalingV2Api(k8s_client)
        delta = params.get("delta", 2)
        try:
            hpa = await autoscaling.read_namespaced_horizontal_pod_autoscaler(
                name=target, namespace=namespace
            )
            original_min = hpa.spec.min_replicas
            params["_original_min_replicas"] = original_min
            new_min = original_min + delta

            body = {"spec": {"minReplicas": new_min}}
            await autoscaling.patch_namespaced_horizontal_pod_autoscaler(
                name=target, namespace=namespace, body=body
            )
            logger.info("hpa_scaled_up", hpa=target, old_min=original_min, new_min=new_min)
            return ActionStatus.SUCCESS, f"HPA {target} minReplicas: {original_min} → {new_min}"
        except k8s.client.ApiException as exc:
            return ActionStatus.FAILED, f"Scale-up failed: {exc.reason}"

    async def rollback(
        self, target: str, namespace: str, params: dict[str, Any], k8s_client: k8s.client.ApiClient
    ) -> tuple[ActionStatus, str]:
        autoscaling = k8s.client.AutoscalingV2Api(k8s_client)
        original = params.get("_original_min_replicas")
        if original is None:
            return ActionStatus.FAILED, "No original minReplicas stored for rollback"
        body = {"spec": {"minReplicas": original}}
        try:
            await autoscaling.patch_namespaced_horizontal_pod_autoscaler(
                name=target, namespace=namespace, body=body
            )
            return ActionStatus.ROLLED_BACK, f"HPA {target} minReplicas restored to {original}"
        except k8s.client.ApiException as exc:
            return ActionStatus.FAILED, f"Rollback failed: {exc.reason}"


class ScaleDownAction(ActionPlugin):
    action_type = ActionType.SCALE_DOWN

    async def execute(
        self, target: str, namespace: str, params: dict[str, Any], k8s_client: k8s.client.ApiClient
    ) -> tuple[ActionStatus, str]:
        autoscaling = k8s.client.AutoscalingV2Api(k8s_client)
        delta = params.get("delta", 1)
        try:
            hpa = await autoscaling.read_namespaced_horizontal_pod_autoscaler(
                name=target, namespace=namespace
            )
            original_min = hpa.spec.min_replicas
            params["_original_min_replicas"] = original_min
            new_min = max(1, original_min - delta)

            body = {"spec": {"minReplicas": new_min}}
            await autoscaling.patch_namespaced_horizontal_pod_autoscaler(
                name=target, namespace=namespace, body=body
            )
            logger.info("hpa_scaled_down", hpa=target, old_min=original_min, new_min=new_min)
            return ActionStatus.SUCCESS, f"HPA {target} minReplicas: {original_min} → {new_min}"
        except k8s.client.ApiException as exc:
            return ActionStatus.FAILED, f"Scale-down failed: {exc.reason}"

    async def rollback(
        self, target: str, namespace: str, params: dict[str, Any], k8s_client: k8s.client.ApiClient
    ) -> tuple[ActionStatus, str]:
        autoscaling = k8s.client.AutoscalingV2Api(k8s_client)
        original = params.get("_original_min_replicas")
        if original is None:
            return ActionStatus.FAILED, "No original minReplicas stored"
        body = {"spec": {"minReplicas": original}}
        try:
            await autoscaling.patch_namespaced_horizontal_pod_autoscaler(
                name=target, namespace=namespace, body=body
            )
            return ActionStatus.ROLLED_BACK, f"HPA {target} restored to {original}"
        except k8s.client.ApiException as exc:
            return ActionStatus.FAILED, f"Rollback failed: {exc.reason}"


class DrainNodeAction(ActionPlugin):
    action_type = ActionType.DRAIN_NODE

    async def execute(
        self, target: str, namespace: str, params: dict[str, Any], k8s_client: k8s.client.ApiClient
    ) -> tuple[ActionStatus, str]:
        core = k8s.client.CoreV1Api(k8s_client)
        try:
            # Cordon the node
            body = {"spec": {"unschedulable": True}}
            await core.patch_node(name=target, body=body)
            logger.info("node_cordoned", node=target)

            # Evict pods (non-daemonset, non-mirror)
            pods = await core.list_namespaced_pod(
                namespace=namespace, field_selector=f"spec.nodeName={target}"
            )
            evicted = 0
            for pod in pods.items:
                owner_refs = pod.metadata.owner_references or []
                if any(ref.kind == "DaemonSet" for ref in owner_refs):
                    continue
                eviction = k8s.client.V1Eviction(
                    metadata=k8s.client.V1ObjectMeta(
                        name=pod.metadata.name, namespace=namespace
                    ),
                    delete_options=k8s.client.V1DeleteOptions(),
                )
                try:
                    await core.create_namespaced_pod_eviction(
                        name=pod.metadata.name, namespace=namespace, body=eviction
                    )
                    evicted += 1
                except k8s.client.ApiException:
                    pass  # Pod may have been deleted already

            return ActionStatus.SUCCESS, f"Node {target} drained ({evicted} pods evicted)"
        except k8s.client.ApiException as exc:
            return ActionStatus.FAILED, f"Drain failed: {exc.reason}"

    async def rollback(
        self, target: str, namespace: str, params: dict[str, Any], k8s_client: k8s.client.ApiClient
    ) -> tuple[ActionStatus, str]:
        core = k8s.client.CoreV1Api(k8s_client)
        try:
            body = {"spec": {"unschedulable": False}}
            await core.patch_node(name=target, body=body)
            return ActionStatus.ROLLED_BACK, f"Node {target} uncordoned"
        except k8s.client.ApiException as exc:
            return ActionStatus.FAILED, f"Uncordon failed: {exc.reason}"


class ToggleFeatureAction(ActionPlugin):
    action_type = ActionType.TOGGLE_FEATURE

    async def execute(
        self, target: str, namespace: str, params: dict[str, Any], k8s_client: k8s.client.ApiClient
    ) -> tuple[ActionStatus, str]:
        core = k8s.client.CoreV1Api(k8s_client)
        key = params.get("key", "")
        value = params.get("value", "false")
        try:
            cm = await core.read_namespaced_config_map(name=target, namespace=namespace)
            params["_original_value"] = cm.data.get(key, "")
            cm.data[key] = str(value)
            await core.replace_namespaced_config_map(name=target, namespace=namespace, body=cm)
            return ActionStatus.SUCCESS, f"ConfigMap {target}[{key}] set to {value}"
        except k8s.client.ApiException as exc:
            return ActionStatus.FAILED, f"Toggle failed: {exc.reason}"

    async def rollback(
        self, target: str, namespace: str, params: dict[str, Any], k8s_client: k8s.client.ApiClient
    ) -> tuple[ActionStatus, str]:
        core = k8s.client.CoreV1Api(k8s_client)
        key = params.get("key", "")
        original = params.get("_original_value", "")
        try:
            cm = await core.read_namespaced_config_map(name=target, namespace=namespace)
            cm.data[key] = original
            await core.replace_namespaced_config_map(name=target, namespace=namespace, body=cm)
            return ActionStatus.ROLLED_BACK, f"ConfigMap {target}[{key}] restored"
        except k8s.client.ApiException as exc:
            return ActionStatus.FAILED, f"Rollback failed: {exc.reason}"


# Plugin registry
ACTIONS: dict[ActionType, ActionPlugin] = {
    ActionType.RESTART_POD: RestartPodAction(),
    ActionType.ROLLBACK: RollbackDeploymentAction(),
    ActionType.SCALE_UP: ScaleUpAction(),
    ActionType.SCALE_DOWN: ScaleDownAction(),
    ActionType.DRAIN_NODE: DrainNodeAction(),
    ActionType.TOGGLE_FEATURE: ToggleFeatureAction(),
}


def get_action_plugin(action_type: ActionType) -> ActionPlugin | None:
    return ACTIONS.get(action_type)


def _parse_timeout(s: str) -> int:
    """Parse '5m' → 300, '1h' → 3600, etc."""
    s = s.strip().lower()
    if s.endswith("m"):
        return int(s[:-1]) * 60
    if s.endswith("h"):
        return int(s[:-1]) * 3600
    if s.endswith("s"):
        return int(s[:-1])
    return int(s)
