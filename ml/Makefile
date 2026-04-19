# =============================================================================
# ML Pipeline — Makefile
# =============================================================================
# Targets for local development, training, evaluation, and Docker builds.

.PHONY: help install train-data features train-if train-lstm evaluate \
        pipeline pipeline-skip-data docker-build docker-push clean

# ---- Config ----------------------------------------------------------------
IMAGE_NAME     ?= self-healing-ml-pipeline
IMAGE_TAG      ?= $(shell git rev-parse --short HEAD 2>/dev/null || echo "latest")
REGISTRY       ?= $(AWS_ACCOUNT_ID).dkr.ecr.$(AWS_REGION).amazonaws.com
PYTHON         ?= python
SCRIPTS_DIR    := training/scripts
EVAL_DIR       := evaluation
PIPELINE_MOD   := ml.pipeline.orchestrator
DATA_DIR       := training/data
ARTIFACTS_DIR  := artifacts

# ---- Help ------------------------------------------------------------------
help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | \
		awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-22s\033[0m %s\n", $$1, $$2}'

# ---- Local Development -----------------------------------------------------
install: ## Install ML dependencies
	pip install -r requirements.txt

lint: ## Lint ML code
	ruff check . --fix
	ruff format .

# ---- Individual Stages ------------------------------------------------------
train-data: ## Generate synthetic training data
	$(PYTHON) $(SCRIPTS_DIR)/generate_training_data.py

features: ## Run feature engineering
	$(PYTHON) $(SCRIPTS_DIR)/feature_engineering.py

train-if: ## Train Isolation Forest (with Optuna HPO)
	$(PYTHON) $(SCRIPTS_DIR)/train_isolation_forest.py

train-lstm: ## Train LSTM Autoencoder
	$(PYTHON) $(SCRIPTS_DIR)/train_lstm_autoencoder.py

evaluate: ## Evaluate models (individual + ensemble)
	$(PYTHON) $(EVAL_DIR)/evaluate_models.py

# ---- Full Pipeline ----------------------------------------------------------
pipeline: ## Run full pipeline end-to-end
	cd .. && PYTHONPATH=. $(PYTHON) -m $(PIPELINE_MOD) --trigger=manual

pipeline-skip-data: ## Run pipeline (skip data generation)
	cd .. && PYTHONPATH=. $(PYTHON) -m $(PIPELINE_MOD) --trigger=manual --skip-data-gen

pipeline-from-training: ## Run pipeline from IF training onward
	cd .. && PYTHONPATH=. $(PYTHON) -m $(PIPELINE_MOD) --trigger=manual \
		--skip-data-gen --skip-feature-eng \
		--resume-from=train_isolation_forest

pipeline-dry-run: ## Dry-run the pipeline (no execution)
	cd .. && PYTHONPATH=. $(PYTHON) -m $(PIPELINE_MOD) --dry-run

# ---- Docker -----------------------------------------------------------------
docker-build: ## Build ML pipeline Docker image
	cd .. && docker build -f ml/Dockerfile -t $(IMAGE_NAME):$(IMAGE_TAG) .
	docker tag $(IMAGE_NAME):$(IMAGE_TAG) $(IMAGE_NAME):latest

docker-push: ## Push to container registry
	docker tag $(IMAGE_NAME):$(IMAGE_TAG) $(REGISTRY)/$(IMAGE_NAME):$(IMAGE_TAG)
	docker push $(REGISTRY)/$(IMAGE_NAME):$(IMAGE_TAG)
	docker tag $(IMAGE_NAME):latest $(REGISTRY)/$(IMAGE_NAME):latest
	docker push $(REGISTRY)/$(IMAGE_NAME):latest

docker-run-pipeline: ## Run pipeline in Docker
	docker run --rm \
		-e MLFLOW_TRACKING_URI=$${MLFLOW_TRACKING_URI:-http://localhost:5000} \
		-e AWS_ACCESS_KEY_ID=$${AWS_ACCESS_KEY_ID} \
		-e AWS_SECRET_ACCESS_KEY=$${AWS_SECRET_ACCESS_KEY} \
		-e AWS_REGION=$${AWS_REGION:-us-east-1} \
		$(IMAGE_NAME):latest --trigger=docker

# ---- Cleanup ----------------------------------------------------------------
clean: ## Remove generated data and artifacts
	rm -rf $(DATA_DIR)/*.parquet $(DATA_DIR)/*.npy $(DATA_DIR)/*.csv
	rm -rf $(ARTIFACTS_DIR)/*
	rm -rf models/*
	find . -name "__pycache__" -type d -exec rm -rf {} + 2>/dev/null || true
	find . -name "*.pyc" -delete 2>/dev/null || true

clean-all: clean ## Remove everything including pip cache
	pip cache purge 2>/dev/null || true
