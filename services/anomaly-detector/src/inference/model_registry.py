"""
Model Registry Client — MLflow integration for model versioning and promotion.

Manages the lifecycle of ML models: discovery, staging, promotion to production,
and rollback. Integrates with MLflow Model Registry and S3 artifact store.
"""

from __future__ import annotations

import json
import os
import tempfile
from dataclasses import dataclass
from datetime import datetime, timezone
from enum import Enum
from pathlib import Path
from typing import Any

from shared.logging import get_logger

logger = get_logger(__name__)


class ModelStage(str, Enum):
    STAGING = "Staging"
    PRODUCTION = "Production"
    ARCHIVED = "Archived"
    NONE = "None"


@dataclass
class ModelVersion:
    """Metadata for a registered model version."""

    name: str
    version: int
    stage: ModelStage
    run_id: str
    artifact_uri: str
    created_at: str
    description: str = ""
    tags: dict[str, str] | None = None
    metrics: dict[str, float] | None = None


class ModelRegistryClient:
    """
    Facade over MLflow Model Registry for the anomaly detection pipeline.

    Provides:
      - Discovery of latest production/staging models
      - Model promotion (Staging → Production)
      - Rollback (archive current, restore previous)
      - Model artifact download for ONNX serving
    """

    def __init__(
        self,
        tracking_uri: str | None = None,
        s3_bucket: str | None = None,
    ) -> None:
        self._tracking_uri = tracking_uri or os.getenv(
            "MLFLOW_TRACKING_URI",
            "http://mlflow.observability.svc.cluster.local:5000",
        )
        self._s3_bucket = s3_bucket or os.getenv(
            "ML_MODEL_BUCKET", "self-healing-ml-artifacts"
        )
        self._client = None

    # ------------------------------------------------------------------
    # Lazy init (MLflow is optional at import time)
    # ------------------------------------------------------------------

    def _get_client(self):
        if self._client is None:
            import mlflow

            mlflow.set_tracking_uri(self._tracking_uri)
            self._client = mlflow.tracking.MlflowClient(self._tracking_uri)
        return self._client

    # ------------------------------------------------------------------
    # Discovery
    # ------------------------------------------------------------------

    def get_latest_version(
        self, model_name: str, stage: ModelStage = ModelStage.PRODUCTION
    ) -> ModelVersion | None:
        """Get the latest version of a model in the given stage."""
        try:
            client = self._get_client()
            versions = client.get_latest_versions(model_name, stages=[stage.value])
            if not versions:
                return None
            mv = versions[0]
            return ModelVersion(
                name=mv.name,
                version=int(mv.version),
                stage=ModelStage(mv.current_stage),
                run_id=mv.run_id,
                artifact_uri=mv.source,
                created_at=str(mv.creation_timestamp),
                description=mv.description or "",
                tags=mv.tags,
            )
        except Exception as exc:
            logger.error("registry_get_latest_failed", model=model_name, error=str(exc))
            return None

    def list_versions(
        self, model_name: str, max_results: int = 20
    ) -> list[ModelVersion]:
        """List recent versions of a model across all stages."""
        try:
            client = self._get_client()
            from mlflow.entities.model_registry import ModelVersionTag

            versions = client.search_model_versions(
                f"name='{model_name}'",
                max_results=max_results,
                order_by=["version_number DESC"],
            )
            return [
                ModelVersion(
                    name=mv.name,
                    version=int(mv.version),
                    stage=ModelStage(mv.current_stage),
                    run_id=mv.run_id,
                    artifact_uri=mv.source,
                    created_at=str(mv.creation_timestamp),
                    description=mv.description or "",
                    tags=mv.tags,
                )
                for mv in versions
            ]
        except Exception as exc:
            logger.error("registry_list_versions_failed", model=model_name, error=str(exc))
            return []

    # ------------------------------------------------------------------
    # Promotion / Rollback
    # ------------------------------------------------------------------

    def promote_to_production(
        self,
        model_name: str,
        version: int,
        archive_existing: bool = True,
    ) -> bool:
        """
        Promote a model version to Production stage.

        Optionally archives the current Production version first.
        """
        try:
            client = self._get_client()

            if archive_existing:
                # Archive current production versions
                current_prod = client.get_latest_versions(
                    model_name, stages=["Production"]
                )
                for mv in current_prod:
                    client.transition_model_version_stage(
                        name=model_name,
                        version=mv.version,
                        stage="Archived",
                        archive_existing_versions=False,
                    )
                    logger.info(
                        "model_archived",
                        model=model_name,
                        version=mv.version,
                    )

            client.transition_model_version_stage(
                name=model_name,
                version=str(version),
                stage="Production",
                archive_existing_versions=False,
            )
            logger.info(
                "model_promoted_to_production",
                model=model_name,
                version=version,
            )
            return True

        except Exception as exc:
            logger.error(
                "model_promotion_failed",
                model=model_name,
                version=version,
                error=str(exc),
            )
            return False

    def rollback(self, model_name: str) -> ModelVersion | None:
        """
        Roll back to the previous Production version.

        Archives the current Production model and restores the most
        recently Archived version.
        """
        try:
            client = self._get_client()

            # Archive current
            current = client.get_latest_versions(model_name, stages=["Production"])
            for mv in current:
                client.transition_model_version_stage(
                    name=model_name,
                    version=mv.version,
                    stage="Archived",
                    archive_existing_versions=False,
                )

            # Restore most recent archived
            archived = client.search_model_versions(
                f"name='{model_name}'",
                max_results=10,
                order_by=["version_number DESC"],
            )
            for mv in archived:
                if mv.current_stage == "Archived":
                    client.transition_model_version_stage(
                        name=model_name,
                        version=mv.version,
                        stage="Production",
                        archive_existing_versions=False,
                    )
                    logger.info(
                        "model_rolled_back",
                        model=model_name,
                        restored_version=mv.version,
                    )
                    return ModelVersion(
                        name=mv.name,
                        version=int(mv.version),
                        stage=ModelStage.PRODUCTION,
                        run_id=mv.run_id,
                        artifact_uri=mv.source,
                        created_at=str(mv.creation_timestamp),
                    )

            logger.warning("no_archived_version_to_restore", model=model_name)
            return None

        except Exception as exc:
            logger.error("model_rollback_failed", model=model_name, error=str(exc))
            return None

    # ------------------------------------------------------------------
    # Artifact download
    # ------------------------------------------------------------------

    def download_model_artifact(
        self,
        model_name: str,
        version: int | None = None,
        stage: ModelStage = ModelStage.PRODUCTION,
        dest_dir: str | Path | None = None,
    ) -> Path | None:
        """
        Download model artifacts (ONNX file) to local disk.

        By default downloads the latest Production version.
        Returns path to the downloaded artifact directory.
        """
        try:
            client = self._get_client()

            if version is None:
                versions = client.get_latest_versions(
                    model_name, stages=[stage.value]
                )
                if not versions:
                    logger.warning(
                        "no_model_found_in_stage",
                        model=model_name,
                        stage=stage.value,
                    )
                    return None
                mv = versions[0]
            else:
                mv = client.get_model_version(model_name, str(version))

            import mlflow

            dest = dest_dir or tempfile.mkdtemp(prefix=f"model_{model_name}_")
            path = mlflow.artifacts.download_artifacts(
                run_id=mv.run_id,
                artifact_path="model",
                dst_path=str(dest),
            )
            logger.info(
                "model_artifact_downloaded",
                model=model_name,
                version=mv.version,
                dest=str(path),
            )
            return Path(path)

        except Exception as exc:
            logger.error(
                "artifact_download_failed",
                model=model_name,
                error=str(exc),
            )
            return None

    # ------------------------------------------------------------------
    # Status
    # ------------------------------------------------------------------

    def status(self, model_names: list[str] | None = None) -> dict[str, Any]:
        """Get registry status for the anomaly detection models."""
        if model_names is None:
            model_names = [
                "isolation-forest-anomaly",
                "lstm-autoencoder-anomaly",
            ]

        result: dict[str, Any] = {"tracking_uri": self._tracking_uri, "models": {}}
        for name in model_names:
            prod = self.get_latest_version(name, ModelStage.PRODUCTION)
            staging = self.get_latest_version(name, ModelStage.STAGING)
            result["models"][name] = {
                "production": {
                    "version": prod.version if prod else None,
                    "run_id": prod.run_id if prod else None,
                },
                "staging": {
                    "version": staging.version if staging else None,
                    "run_id": staging.run_id if staging else None,
                },
            }
        return result
