"""Tests for the ExperimentRunner."""

from __future__ import annotations

import os
import sys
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


class TestExperimentRegistry:
    """Tests for loading and querying experiment definitions."""

    def test_load_from_yaml_files(self, tmp_path):
        from src.experiments import ExperimentRegistry

        # Create a simple chaos YAML
        manifest = tmp_path / "test-pod-kill.yaml"
        manifest.write_text(
            """apiVersion: chaos-mesh.org/v1alpha1
kind: PodChaos
metadata:
  name: test-kill
  namespace: chaos-testing
  labels:
    experiment: test
spec:
  action: pod-kill
  mode: one
  selector:
    namespaces:
      - self-healing
    labelSelectors:
      app.kubernetes.io/name: api-gateway
  duration: "30s"
"""
        )

        registry = ExperimentRegistry()
        registry.load_from_directory(str(tmp_path))

        definitions = registry.list_all()
        assert len(definitions) == 1
        assert definitions[0].name == "test-kill"
        assert definitions[0].experiment_type.value == "pod_kill"
        assert "api-gateway" in definitions[0].target_services

    def test_load_multi_document_yaml(self, tmp_path):
        from src.experiments import ExperimentRegistry

        manifest = tmp_path / "multi.yaml"
        manifest.write_text(
            """apiVersion: chaos-mesh.org/v1alpha1
kind: PodChaos
metadata:
  name: kill-one
  namespace: chaos-testing
spec:
  action: pod-kill
  mode: one
  selector:
    namespaces:
      - self-healing
    labelSelectors:
      app.kubernetes.io/name: api-gateway
  duration: "30s"
---
apiVersion: chaos-mesh.org/v1alpha1
kind: NetworkChaos
metadata:
  name: delay-one
  namespace: chaos-testing
spec:
  action: delay
  mode: one
  selector:
    namespaces:
      - self-healing
    labelSelectors:
      app.kubernetes.io/name: api-gateway
  duration: "60s"
  delay:
    latency: "200ms"
"""
        )

        registry = ExperimentRegistry()
        registry.load_from_directory(str(tmp_path))

        assert len(registry.list_all()) == 2
        assert registry.get("kill-one") is not None
        assert registry.get("delay-one") is not None

    def test_list_by_type(self, tmp_path):
        from src.experiments import ExperimentRegistry
        from src.schemas import ChaosExperimentType

        manifest = tmp_path / "multi.yaml"
        manifest.write_text(
            """apiVersion: chaos-mesh.org/v1alpha1
kind: PodChaos
metadata:
  name: kill-1
  namespace: chaos-testing
spec:
  action: pod-kill
  mode: one
  selector:
    namespaces: [self-healing]
    labelSelectors:
      app: test
  duration: "30s"
---
apiVersion: chaos-mesh.org/v1alpha1
kind: PodChaos
metadata:
  name: fail-1
  namespace: chaos-testing
spec:
  action: pod-failure
  mode: one
  selector:
    namespaces: [self-healing]
    labelSelectors:
      app: test
  duration: "30s"
---
apiVersion: chaos-mesh.org/v1alpha1
kind: NetworkChaos
metadata:
  name: net-1
  namespace: chaos-testing
spec:
  action: delay
  mode: one
  selector:
    namespaces: [self-healing]
    labelSelectors:
      app: test
  duration: "60s"
  delay:
    latency: "200ms"
"""
        )

        registry = ExperimentRegistry()
        registry.load_from_directory(str(tmp_path))

        pod_kills = registry.list_by_type(ChaosExperimentType.POD_KILL)
        assert len(pod_kills) == 1
        assert pod_kills[0].name == "kill-1"

        pod_failures = registry.list_by_type(ChaosExperimentType.POD_FAILURE)
        assert len(pod_failures) == 1

    def test_get_manifest(self, tmp_path):
        from src.experiments import ExperimentRegistry

        manifest = tmp_path / "test.yaml"
        manifest.write_text(
            """apiVersion: chaos-mesh.org/v1alpha1
kind: PodChaos
metadata:
  name: manifest-test
  namespace: chaos-testing
spec:
  action: pod-kill
  mode: one
  selector:
    namespaces: [self-healing]
    labelSelectors:
      app: test
  duration: "30s"
"""
        )

        registry = ExperimentRegistry()
        registry.load_from_directory(str(tmp_path))

        raw = registry.get_manifest("manifest-test")
        assert raw is not None
        assert "PodChaos" in raw

    def test_get_nonexistent_returns_none(self):
        from src.experiments import ExperimentRegistry

        registry = ExperimentRegistry()
        assert registry.get("nonexistent") is None
        assert registry.get_manifest("nonexistent") is None


class TestExperimentRunner:
    """Tests for the chaos experiment lifecycle."""

    def _make_runner(self):
        from src.experiments import ExperimentRegistry
        from src.runner import ExperimentRunner
        from src.steady_state import SteadyStateEngine

        registry = MagicMock(spec=ExperimentRegistry)
        steady_state = MagicMock(spec=SteadyStateEngine)
        steady_state.check = AsyncMock()
        return ExperimentRunner(registry=registry, steady_state=steady_state)

    def test_parse_duration(self):
        from src.runner import ExperimentRunner

        runner = self._make_runner()
        assert runner._parse_duration("30s") == 30
        assert runner._parse_duration("2m") == 120
        assert runner._parse_duration("1h") == 3600
        assert runner._parse_duration("") == 60  # default

    def test_kind_plural_map_complete(self):
        from src.runner import _KIND_PLURAL_MAP

        expected_kinds = [
            "PodChaos", "NetworkChaos", "StressChaos",
            "DNSChaos", "HTTPChaos", "Workflow",
        ]
        for kind in expected_kinds:
            assert kind in _KIND_PLURAL_MAP

    @pytest.mark.asyncio
    async def test_run_pre_check_failure_aborts(self):
        from src.schemas import (
            ChaosExperimentType,
            ExperimentDefinition,
            ExperimentStatus,
            SteadyStateCheckResult,
            SteadyStateResult,
        )
        from src.runner import ExperimentRunner

        runner = self._make_runner()

        # Pre-check fails
        runner._steady_state.check = AsyncMock(
            return_value=SteadyStateCheckResult(
                hypothesis="test",
                overall=SteadyStateResult.FAILED,
                probe_results=[],
            ),
        )

        defn = ExperimentDefinition(
            name="test-exp",
            experiment_type=ChaosExperimentType.POD_KILL,
            duration="30s",
        )

        result = await runner.run(defn)

        assert result.run.status == ExperimentStatus.FAILED
        assert "pre-check failed" in (result.run.error or "").lower()

    @pytest.mark.asyncio
    async def test_run_missing_manifest_fails(self):
        from src.schemas import (
            ChaosExperimentType,
            ExperimentDefinition,
            ExperimentStatus,
            SteadyStateCheckResult,
            SteadyStateResult,
        )
        from src.runner import ExperimentRunner

        runner = self._make_runner()

        # Pre-check passes
        runner._steady_state.check = AsyncMock(
            return_value=SteadyStateCheckResult(
                hypothesis="test",
                overall=SteadyStateResult.PASSED,
                probe_results=[],
            ),
        )

        # No manifest found
        runner._registry.get_manifest = MagicMock(return_value=None)

        defn = ExperimentDefinition(
            name="no-manifest",
            experiment_type=ChaosExperimentType.POD_KILL,
            duration="30s",
        )

        result = await runner.run(defn)

        assert result.run.status == ExperimentStatus.FAILED
        assert "manifest" in (result.run.error or "").lower()
