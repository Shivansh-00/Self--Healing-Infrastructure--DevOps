"""Experiment Registry — loads and manages chaos experiment definitions."""

from __future__ import annotations

import os
from pathlib import Path

import yaml

from shared.logging import get_logger

from .config import settings
from .schemas import (
    ChaosExperimentType,
    ExperimentDefinition,
    ProbeType,
    SteadyStateHypothesis,
    SteadyStateProbe,
)

logger = get_logger(__name__)

# Map Chaos Mesh CRD kinds to our experiment types
_KIND_MAP: dict[str, ChaosExperimentType] = {
    "PodChaos": ChaosExperimentType.POD_KILL,
    "NetworkChaos": ChaosExperimentType.NETWORK_DELAY,
    "StressChaos": ChaosExperimentType.CPU_STRESS,
    "DNSChaos": ChaosExperimentType.DNS_CHAOS,
    "HTTPChaos": ChaosExperimentType.HTTP_FAULT,
    "Workflow": ChaosExperimentType.CASCADE_FAILURE,
}

_ACTION_REFINE: dict[str, ChaosExperimentType] = {
    "pod-kill": ChaosExperimentType.POD_KILL,
    "pod-failure": ChaosExperimentType.POD_FAILURE,
    "delay": ChaosExperimentType.NETWORK_DELAY,
    "partition": ChaosExperimentType.NETWORK_PARTITION,
    "loss": ChaosExperimentType.NETWORK_LOSS,
    "error": ChaosExperimentType.DNS_CHAOS,
    "random": ChaosExperimentType.DNS_CHAOS,
}


class ExperimentRegistry:
    """Loads experiment definitions from YAML manifests and provides lookup."""

    def __init__(self) -> None:
        self._experiments: dict[str, ExperimentDefinition] = {}
        self._manifests: dict[str, str] = {}  # experiment_name -> raw YAML

    def load_from_directory(self, directory: str | None = None) -> int:
        """Load all YAML experiment files from a directory. Returns count loaded."""
        directory = directory or settings.experiments_dir
        exp_dir = Path(directory)
        if not exp_dir.exists():
            logger.warning("experiments_dir_not_found", path=str(exp_dir))
            return 0

        count = 0
        for yaml_file in sorted(exp_dir.glob("*.yaml")):
            loaded = self._load_file(yaml_file)
            count += loaded

        logger.info("experiments_loaded", count=count, directory=str(exp_dir))
        return count

    def _load_file(self, path: Path) -> int:
        """Load experiments from a single YAML file (may contain multiple docs)."""
        count = 0
        raw = path.read_text(encoding="utf-8")
        docs = list(yaml.safe_load_all(raw))

        for doc in docs:
            if not doc or not isinstance(doc, dict):
                continue

            kind = doc.get("kind", "")
            metadata = doc.get("metadata", {})
            spec = doc.get("spec", {})
            name = metadata.get("name", "")
            annotations = metadata.get("annotations", {})
            labels = metadata.get("labels", {})

            if not name or kind not in _KIND_MAP:
                continue

            # Determine experiment type
            exp_type = _KIND_MAP[kind]
            action = spec.get("action", "")
            if action in _ACTION_REFINE:
                exp_type = _ACTION_REFINE[action]

            # Extract target services from selector
            selector = spec.get("selector", {})
            target_services = self._extract_target_services(selector)
            target_ns = "self-healing"
            ns_list = selector.get("namespaces", [])
            if ns_list:
                target_ns = ns_list[0]

            # Build definition
            definition = ExperimentDefinition(
                name=name,
                experiment_type=exp_type,
                description=annotations.get(
                    "chaos.selfhealing.io/description", ""
                ),
                target_services=target_services,
                target_namespace=target_ns,
                duration=spec.get("duration", settings.default_experiment_duration),
                chaos_manifest=path.name,
                tags=labels,
            )

            self._experiments[name] = definition
            # Store raw YAML for this specific document
            self._manifests[name] = yaml.dump(doc, default_flow_style=False)
            count += 1

            logger.debug(
                "experiment_loaded",
                name=name,
                type=exp_type.value,
                targets=target_services,
            )

        return count

    def _extract_target_services(self, selector: dict) -> list[str]:
        """Extract target service names from a Chaos Mesh selector."""
        services = []
        label_selectors = selector.get("labelSelectors", {})
        svc_name = label_selectors.get("app.kubernetes.io/name", "")
        if svc_name:
            services.append(svc_name)

        expr_selectors = selector.get("expressionSelectors", [])
        for expr in expr_selectors:
            if (
                expr.get("key") == "app.kubernetes.io/name"
                and expr.get("operator") == "In"
            ):
                services.extend(expr.get("values", []))

        return services

    def get(self, name: str) -> ExperimentDefinition | None:
        return self._experiments.get(name)

    def get_manifest(self, name: str) -> str | None:
        return self._manifests.get(name)

    def list_all(self) -> list[ExperimentDefinition]:
        return list(self._experiments.values())

    def list_by_type(self, exp_type: ChaosExperimentType) -> list[ExperimentDefinition]:
        return [e for e in self._experiments.values() if e.experiment_type == exp_type]

    def list_by_target(self, service: str) -> list[ExperimentDefinition]:
        return [
            e for e in self._experiments.values()
            if service in e.target_services
        ]

    @property
    def count(self) -> int:
        return len(self._experiments)
