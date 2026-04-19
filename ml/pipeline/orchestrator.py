"""
ML Pipeline Orchestrator — End-to-end training pipeline runner.

Chains the complete ML workflow:
  1. Generate synthetic training data
  2. Feature engineering
  3. Train Isolation Forest (with Optuna HPO)
  4. Train LSTM Autoencoder
  5. Evaluate models (individual + ensemble)
  6. Register in MLflow Model Registry
  7. Export ONNX artifacts to S3

Designed to run as:
  - K8s CronJob (scheduled retraining)
  - K8s Job (on-demand / triggered by drift detection)
  - CLI for local development (via Click)
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from pathlib import Path
from typing import Any

import structlog

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------
ML_ROOT = Path(__file__).resolve().parent.parent
SCRIPTS_DIR = ML_ROOT / "training" / "scripts"
DATA_DIR = ML_ROOT / "training" / "data"
ARTIFACTS_DIR = ML_ROOT / "artifacts"
EVALUATION_DIR = ML_ROOT / "evaluation"

logger = structlog.get_logger(__name__)


class PipelineStage(str, Enum):
    DATA_GENERATION = "data_generation"
    FEATURE_ENGINEERING = "feature_engineering"
    TRAIN_ISOLATION_FOREST = "train_isolation_forest"
    TRAIN_LSTM_AUTOENCODER = "train_lstm_autoencoder"
    EVALUATION = "evaluation"
    MODEL_REGISTRATION = "model_registration"
    ARTIFACT_EXPORT = "artifact_export"


class PipelineStatus(str, Enum):
    PENDING = "pending"
    RUNNING = "running"
    SUCCESS = "success"
    FAILED = "failed"
    SKIPPED = "skipped"


@dataclass
class StageResult:
    stage: PipelineStage
    status: PipelineStatus
    started_at: str | None = None
    finished_at: str | None = None
    duration_seconds: float = 0.0
    metrics: dict[str, Any] = field(default_factory=dict)
    error: str | None = None
    artifacts: list[str] = field(default_factory=list)


@dataclass
class PipelineRun:
    run_id: str
    trigger: str  # "scheduled", "drift_detected", "manual"
    started_at: str = ""
    finished_at: str = ""
    status: PipelineStatus = PipelineStatus.PENDING
    stages: dict[str, StageResult] = field(default_factory=dict)
    config_snapshot: dict[str, Any] = field(default_factory=dict)


class PipelineOrchestrator:
    """
    Orchestrates the complete ML training and deployment pipeline.

    Usage:
        orchestrator = PipelineOrchestrator()
        result = orchestrator.run_full_pipeline(trigger="scheduled")
        # Or individual stages:
        result = orchestrator.run_stage(PipelineStage.TRAIN_ISOLATION_FOREST)
    """

    # The canonical ordered list of stages
    STAGE_ORDER = [
        PipelineStage.DATA_GENERATION,
        PipelineStage.FEATURE_ENGINEERING,
        PipelineStage.TRAIN_ISOLATION_FOREST,
        PipelineStage.TRAIN_LSTM_AUTOENCODER,
        PipelineStage.EVALUATION,
        PipelineStage.MODEL_REGISTRATION,
        PipelineStage.ARTIFACT_EXPORT,
    ]

    def __init__(
        self,
        skip_data_gen: bool = False,
        skip_feature_eng: bool = False,
        resume_from: PipelineStage | None = None,
        dry_run: bool = False,
        python_executable: str | None = None,
    ) -> None:
        self._skip_data_gen = skip_data_gen
        self._skip_feature_eng = skip_feature_eng
        self._resume_from = resume_from
        self._dry_run = dry_run
        self._python = python_executable or sys.executable

        # Ensure output dirs exist
        ARTIFACTS_DIR.mkdir(parents=True, exist_ok=True)
        DATA_DIR.mkdir(parents=True, exist_ok=True)

    # ------------------------------------------------------------------
    # Full pipeline
    # ------------------------------------------------------------------

    def run_full_pipeline(self, trigger: str = "manual") -> PipelineRun:
        """Execute the complete pipeline end-to-end."""
        run_id = f"pipeline-{datetime.now(timezone.utc).strftime('%Y%m%d-%H%M%S')}"
        run = PipelineRun(
            run_id=run_id,
            trigger=trigger,
            started_at=datetime.now(timezone.utc).isoformat(),
        )

        logger.info(
            "pipeline_started",
            run_id=run_id,
            trigger=trigger,
            stages=len(self.STAGE_ORDER),
        )

        # Determine starting stage
        start_idx = 0
        if self._resume_from:
            for i, stage in enumerate(self.STAGE_ORDER):
                if stage == self._resume_from:
                    start_idx = i
                    break

        run.status = PipelineStatus.RUNNING

        for stage in self.STAGE_ORDER[start_idx:]:
            # Handle skip flags
            if stage == PipelineStage.DATA_GENERATION and self._skip_data_gen:
                run.stages[stage.value] = StageResult(
                    stage=stage, status=PipelineStatus.SKIPPED
                )
                logger.info("stage_skipped", stage=stage.value)
                continue
            if stage == PipelineStage.FEATURE_ENGINEERING and self._skip_feature_eng:
                run.stages[stage.value] = StageResult(
                    stage=stage, status=PipelineStatus.SKIPPED
                )
                logger.info("stage_skipped", stage=stage.value)
                continue

            result = self.run_stage(stage)
            run.stages[stage.value] = result

            if result.status == PipelineStatus.FAILED:
                logger.error(
                    "pipeline_stage_failed",
                    stage=stage.value,
                    error=result.error,
                )
                run.status = PipelineStatus.FAILED
                run.finished_at = datetime.now(timezone.utc).isoformat()
                self._save_run_report(run)
                return run

        run.status = PipelineStatus.SUCCESS
        run.finished_at = datetime.now(timezone.utc).isoformat()

        total_duration = sum(
            s.duration_seconds for s in run.stages.values()
        )
        logger.info(
            "pipeline_completed",
            run_id=run_id,
            total_duration_s=round(total_duration, 1),
        )

        self._save_run_report(run)
        return run

    # ------------------------------------------------------------------
    # Individual stage execution
    # ------------------------------------------------------------------

    def run_stage(self, stage: PipelineStage) -> StageResult:
        """Execute a single pipeline stage."""
        result = StageResult(stage=stage, status=PipelineStatus.RUNNING)
        result.started_at = datetime.now(timezone.utc).isoformat()
        start = time.monotonic()

        logger.info("stage_started", stage=stage.value)

        try:
            handler = self._get_stage_handler(stage)
            if self._dry_run:
                logger.info("stage_dry_run", stage=stage.value)
                result.status = PipelineStatus.SKIPPED
            else:
                handler(result)
                if result.status == PipelineStatus.RUNNING:
                    result.status = PipelineStatus.SUCCESS
        except Exception as exc:
            result.status = PipelineStatus.FAILED
            result.error = str(exc)
            logger.exception("stage_failed", stage=stage.value)

        result.duration_seconds = round(time.monotonic() - start, 2)
        result.finished_at = datetime.now(timezone.utc).isoformat()

        logger.info(
            "stage_finished",
            stage=stage.value,
            status=result.status.value,
            duration_s=result.duration_seconds,
        )
        return result

    def _get_stage_handler(self, stage: PipelineStage):
        handlers = {
            PipelineStage.DATA_GENERATION: self._stage_data_generation,
            PipelineStage.FEATURE_ENGINEERING: self._stage_feature_engineering,
            PipelineStage.TRAIN_ISOLATION_FOREST: self._stage_train_if,
            PipelineStage.TRAIN_LSTM_AUTOENCODER: self._stage_train_lstm,
            PipelineStage.EVALUATION: self._stage_evaluation,
            PipelineStage.MODEL_REGISTRATION: self._stage_model_registration,
            PipelineStage.ARTIFACT_EXPORT: self._stage_artifact_export,
        }
        return handlers[stage]

    # ------------------------------------------------------------------
    # Stage: Data Generation
    # ------------------------------------------------------------------

    def _stage_data_generation(self, result: StageResult) -> None:
        """Generate synthetic training data."""
        script = SCRIPTS_DIR / "generate_training_data.py"
        self._run_script(script, result)
        result.artifacts.append(str(DATA_DIR))

    # ------------------------------------------------------------------
    # Stage: Feature Engineering
    # ------------------------------------------------------------------

    def _stage_feature_engineering(self, result: StageResult) -> None:
        """Run feature extraction and engineering."""
        script = SCRIPTS_DIR / "feature_engineering.py"
        self._run_script(script, result)

        # Check output artifacts
        feature_files = list(DATA_DIR.glob("features_*.parquet")) + list(
            DATA_DIR.glob("features_*.npy")
        )
        result.metrics["feature_files_produced"] = len(feature_files)
        result.artifacts.extend(str(f) for f in feature_files)

    # ------------------------------------------------------------------
    # Stage: Train Isolation Forest
    # ------------------------------------------------------------------

    def _stage_train_if(self, result: StageResult) -> None:
        """Train Isolation Forest with Optuna hyperparameter optimization."""
        script = SCRIPTS_DIR / "train_isolation_forest.py"
        self._run_script(script, result)

        # Collect artifacts
        model_files = list(ARTIFACTS_DIR.glob("isolation_forest*")) + list(
            DATA_DIR.glob("isolation_forest*")
        )
        result.artifacts.extend(str(f) for f in model_files)

    # ------------------------------------------------------------------
    # Stage: Train LSTM Autoencoder
    # ------------------------------------------------------------------

    def _stage_train_lstm(self, result: StageResult) -> None:
        """Train LSTM Autoencoder."""
        script = SCRIPTS_DIR / "train_lstm_autoencoder.py"
        self._run_script(script, result)

        model_files = list(ARTIFACTS_DIR.glob("lstm*")) + list(
            DATA_DIR.glob("lstm*")
        )
        result.artifacts.extend(str(f) for f in model_files)

    # ------------------------------------------------------------------
    # Stage: Evaluation
    # ------------------------------------------------------------------

    def _stage_evaluation(self, result: StageResult) -> None:
        """Evaluate trained models (individual + ensemble)."""
        script = EVALUATION_DIR / "evaluate_models.py"
        self._run_script(script, result)

        report_files = list(EVALUATION_DIR.glob("*.json")) + list(
            ARTIFACTS_DIR.glob("evaluation*")
        )
        result.artifacts.extend(str(f) for f in report_files)

    # ------------------------------------------------------------------
    # Stage: Model Registration (MLflow)
    # ------------------------------------------------------------------

    def _stage_model_registration(self, result: StageResult) -> None:
        """Register trained models in MLflow Model Registry."""
        try:
            import mlflow
            from ml.config import config

            mlflow.set_tracking_uri(config.mlflow.tracking_uri)

            # Register IF model
            if_model_path = self._find_latest_artifact("isolation_forest", ".joblib")
            if if_model_path:
                with mlflow.start_run(run_name="register-isolation-forest") as run:
                    mlflow.log_artifact(str(if_model_path))
                    model_uri = f"runs:/{run.info.run_id}/{if_model_path.name}"
                    mv = mlflow.register_model(
                        model_uri, config.mlflow.isolation_forest_model_name
                    )
                    result.metrics["if_model_version"] = mv.version
                    result.artifacts.append(str(if_model_path))
                    logger.info(
                        "model_registered",
                        model=config.mlflow.isolation_forest_model_name,
                        version=mv.version,
                    )

            # Register LSTM model
            lstm_model_path = self._find_latest_artifact("lstm", ".onnx")
            if lstm_model_path is None:
                lstm_model_path = self._find_latest_artifact("lstm", ".keras")
            if lstm_model_path:
                with mlflow.start_run(run_name="register-lstm-autoencoder") as run:
                    mlflow.log_artifact(str(lstm_model_path))
                    model_uri = f"runs:/{run.info.run_id}/{lstm_model_path.name}"
                    mv = mlflow.register_model(
                        model_uri, config.mlflow.lstm_model_name
                    )
                    result.metrics["lstm_model_version"] = mv.version
                    result.artifacts.append(str(lstm_model_path))
                    logger.info(
                        "model_registered",
                        model=config.mlflow.lstm_model_name,
                        version=mv.version,
                    )
        except ImportError:
            logger.warning("mlflow_not_available_skipping_registration")
            result.status = PipelineStatus.SKIPPED

    # ------------------------------------------------------------------
    # Stage: Artifact Export to S3
    # ------------------------------------------------------------------

    def _stage_artifact_export(self, result: StageResult) -> None:
        """Upload model artifacts to S3 for serving."""
        try:
            import boto3
            from ml.config import config

            s3 = boto3.client("s3", region_name=config.s3.region)

            upload_map = {
                config.s3.isolation_forest_key: self._find_latest_artifact(
                    "isolation_forest", ".joblib"
                ),
                config.s3.lstm_model_key: self._find_latest_artifact(
                    "lstm", ".onnx"
                ),
            }

            uploaded = 0
            for s3_key, local_path in upload_map.items():
                if local_path and local_path.exists():
                    full_key = f"{config.s3.prefix}/{s3_key}"
                    s3.upload_file(str(local_path), config.s3.bucket, full_key)
                    result.artifacts.append(f"s3://{config.s3.bucket}/{full_key}")
                    uploaded += 1
                    logger.info(
                        "artifact_uploaded",
                        local=str(local_path),
                        s3_key=full_key,
                    )

            # Upload metadata
            metadata = {
                "upload_time": datetime.now(timezone.utc).isoformat(),
                "artifacts_uploaded": uploaded,
            }
            metadata_key = f"{config.s3.prefix}/{config.s3.metadata_key}"
            s3.put_object(
                Bucket=config.s3.bucket,
                Key=metadata_key,
                Body=json.dumps(metadata),
                ContentType="application/json",
            )

            result.metrics["artifacts_uploaded"] = uploaded
        except ImportError:
            logger.warning("boto3_not_available_skipping_s3_export")
            result.status = PipelineStatus.SKIPPED

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    def _run_script(self, script: Path, result: StageResult) -> None:
        """Run a Python script as a subprocess, capturing output."""
        if not script.exists():
            raise FileNotFoundError(f"Script not found: {script}")

        cmd = [self._python, str(script)]
        logger.info("running_script", script=script.name, cmd=" ".join(cmd))

        proc = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            cwd=str(ML_ROOT),
            env={**os.environ, "PYTHONPATH": str(ML_ROOT.parent)},
            timeout=3600,  # 1 hour max per stage
        )

        if proc.stdout:
            for line in proc.stdout.strip().split("\n")[-20:]:
                logger.debug("script_stdout", line=line)

        if proc.returncode != 0:
            error_msg = proc.stderr[-2000:] if proc.stderr else "Unknown error"
            result.error = error_msg
            result.status = PipelineStatus.FAILED
            raise RuntimeError(
                f"Script {script.name} failed (rc={proc.returncode}): {error_msg}"
            )

    def _find_latest_artifact(
        self, prefix: str, suffix: str
    ) -> Path | None:
        """Find the most recently modified artifact matching prefix/suffix."""
        candidates: list[Path] = []

        for search_dir in [ARTIFACTS_DIR, DATA_DIR, ML_ROOT / "models"]:
            if search_dir.exists():
                candidates.extend(
                    f
                    for f in search_dir.rglob(f"{prefix}*{suffix}")
                    if f.is_file()
                )

        if not candidates:
            return None

        return max(candidates, key=lambda p: p.stat().st_mtime)

    def _save_run_report(self, run: PipelineRun) -> None:
        """Save pipeline run report to disk."""
        report_dir = ARTIFACTS_DIR / "pipeline_runs"
        report_dir.mkdir(parents=True, exist_ok=True)

        report = {
            "run_id": run.run_id,
            "trigger": run.trigger,
            "started_at": run.started_at,
            "finished_at": run.finished_at,
            "status": run.status.value,
            "stages": {
                name: {
                    "stage": s.stage.value,
                    "status": s.status.value,
                    "started_at": s.started_at,
                    "finished_at": s.finished_at,
                    "duration_seconds": s.duration_seconds,
                    "metrics": s.metrics,
                    "error": s.error,
                    "artifacts": s.artifacts,
                }
                for name, s in run.stages.items()
            },
        }

        report_path = report_dir / f"{run.run_id}.json"
        report_path.write_text(json.dumps(report, indent=2))
        logger.info("pipeline_report_saved", path=str(report_path))


# ---------------------------------------------------------------------------
# CLI entry point
# ---------------------------------------------------------------------------

def main() -> None:
    """CLI entry point for the pipeline."""
    import click

    @click.command("ml-pipeline")
    @click.option("--trigger", default="manual", help="Trigger reason")
    @click.option("--skip-data-gen", is_flag=True, help="Skip data generation")
    @click.option("--skip-feature-eng", is_flag=True, help="Skip feature engineering")
    @click.option(
        "--resume-from",
        type=click.Choice([s.value for s in PipelineStage]),
        default=None,
        help="Resume from a specific stage",
    )
    @click.option("--dry-run", is_flag=True, help="Validate pipeline without executing")
    def run(
        trigger: str,
        skip_data_gen: bool,
        skip_feature_eng: bool,
        resume_from: str | None,
        dry_run: bool,
    ) -> None:
        """Run the end-to-end ML training pipeline."""
        resume_stage = PipelineStage(resume_from) if resume_from else None
        orchestrator = PipelineOrchestrator(
            skip_data_gen=skip_data_gen,
            skip_feature_eng=skip_feature_eng,
            resume_from=resume_stage,
            dry_run=dry_run,
        )
        result = orchestrator.run_full_pipeline(trigger=trigger)

        # Summary
        click.echo(f"\nPipeline {result.status.value.upper()}: {result.run_id}")
        for name, stage in result.stages.items():
            status_icon = {
                "success": "✓",
                "failed": "✗",
                "skipped": "○",
            }.get(stage.status.value, "?")
            click.echo(
                f"  {status_icon} {name}: {stage.status.value} "
                f"({stage.duration_seconds}s)"
            )

        sys.exit(0 if result.status == PipelineStatus.SUCCESS else 1)

    run()


if __name__ == "__main__":
    main()
