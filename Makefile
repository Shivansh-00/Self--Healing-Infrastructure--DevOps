# ==============================================================================
# Self-Healing Cloud Infrastructure — Makefile
# ==============================================================================
# Usage:
#   make help          — Show all available targets
#   make dev-up        — Start local development infrastructure
#   make test          — Run all tests
#   make infra-plan    — Plan Terraform changes (ENV=dev|staging|prod)
# ==============================================================================

SHELL := /bin/bash
.DEFAULT_GOAL := help

# ------------------------------------------------------------------------------
# Configuration
# ------------------------------------------------------------------------------
ENV ?= dev
AWS_REGION ?= us-east-1
PROJECT_NAME := self-healing-infra
DOCKER_REGISTRY ?= $(shell aws sts get-caller-identity --query Account --output text).dkr.ecr.$(AWS_REGION).amazonaws.com

# Service list
SERVICES := api-gateway metrics-collector anomaly-detector healing-controller notification-service cost-optimizer chaos-engine

# Terraform
TF_DIR := infrastructure/terraform/environments/$(ENV)
TF_VARS := -var-file=terraform.tfvars

# Helm
HELM_NAMESPACE := self-healing

# Colors
GREEN  := \033[0;32m
YELLOW := \033[0;33m
RED    := \033[0;31m
NC     := \033[0m

# ==============================================================================
# Help
# ==============================================================================
.PHONY: help
help: ## Show this help message
	@echo "$(GREEN)Self-Healing Infrastructure — Available Commands$(NC)"
	@echo ""
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | sort | \
		awk 'BEGIN {FS = ":.*?## "}; {printf "  $(YELLOW)%-20s$(NC) %s\n", $$1, $$2}'
	@echo ""
	@echo "Environment: $(ENV) (override with ENV=staging|prod)"

# ==============================================================================
# Local Development
# ==============================================================================
.PHONY: dev-up dev-down dev-services dev-logs

dev-up: ## Start local infrastructure (Kafka, PostgreSQL, Redis, Prometheus)
	@echo "$(GREEN)Starting local infrastructure...$(NC)"
	docker compose up -d kafka postgres redis prometheus grafana elasticsearch
	@echo "$(GREEN)Waiting for services to be healthy...$(NC)"
	@sleep 10
	@docker compose ps
	@echo ""
	@echo "$(GREEN)Local infrastructure ready:$(NC)"
	@echo "  Kafka:         localhost:9092"
	@echo "  PostgreSQL:    localhost:5432"
	@echo "  Redis:         localhost:6379"
	@echo "  Prometheus:    http://localhost:9090"
	@echo "  Grafana:       http://localhost:3000 (admin/admin)"
	@echo "  Elasticsearch: http://localhost:9200"

dev-down: ## Stop local infrastructure
	docker compose down -v

dev-services: ## Run all microservices locally
	@echo "$(GREEN)Starting services...$(NC)"
	@for svc in $(SERVICES); do \
		echo "  Starting $$svc..."; \
		cd services/$$svc && pip install -r requirements.txt > /dev/null 2>&1 && \
		python -m uvicorn src.main:app --host 0.0.0.0 --port $$(cat .port) --reload & \
		cd ../..; \
	done
	@echo "$(GREEN)All services started$(NC)"

dev-logs: ## View logs from all local services
	docker compose logs -f

# ==============================================================================
# Testing
# ==============================================================================
.PHONY: test test-unit test-integration test-e2e lint

test: lint test-unit ## Run linting and unit tests
	@echo "$(GREEN)All tests passed$(NC)"

test-unit: ## Run unit tests for all services
	@echo "$(GREEN)Running unit tests...$(NC)"
	@for svc in $(SERVICES); do \
		echo "  Testing $$svc..."; \
		cd services/$$svc && python -m pytest tests/ -v --tb=short && cd ../..; \
	done

test-integration: ## Run integration tests (requires local infra)
	@echo "$(GREEN)Running integration tests...$(NC)"
	python -m pytest tests/integration/ -v --tb=short

test-e2e: ## Run end-to-end tests (requires deployed environment)
	@echo "$(GREEN)Running e2e tests against $(ENV)...$(NC)"
	python -m pytest tests/e2e/ -v --tb=short -k "$(ENV)"

lint: ## Run linting on all Python code
	@echo "$(GREEN)Running linters...$(NC)"
	ruff check services/ ml/
	ruff format --check services/ ml/
	mypy services/ --ignore-missing-imports

# ==============================================================================
# Docker
# ==============================================================================
.PHONY: docker-build docker-push docker-login

docker-login: ## Login to ECR
	aws ecr get-login-password --region $(AWS_REGION) | \
		docker login --username AWS --password-stdin $(DOCKER_REGISTRY)

docker-build: ## Build all service Docker images
	@echo "$(GREEN)Building Docker images...$(NC)"
	@for svc in $(SERVICES); do \
		echo "  Building $$svc..."; \
		docker build -t $(PROJECT_NAME)/$$svc:latest \
			-t $(DOCKER_REGISTRY)/$(PROJECT_NAME)/$$svc:latest \
			-f services/$$svc/Dockerfile services/$$svc; \
	done
	@echo "$(GREEN)All images built$(NC)"

docker-push: docker-login ## Push all images to ECR
	@echo "$(GREEN)Pushing images to ECR...$(NC)"
	@for svc in $(SERVICES); do \
		echo "  Pushing $$svc..."; \
		docker push $(DOCKER_REGISTRY)/$(PROJECT_NAME)/$$svc:latest; \
	done

# ==============================================================================
# Terraform (Infrastructure)
# ==============================================================================
.PHONY: infra-init infra-plan infra-apply infra-destroy infra-output

infra-init: ## Initialize Terraform for environment
	@echo "$(GREEN)Initializing Terraform for $(ENV)...$(NC)"
	cd $(TF_DIR) && terraform init -backend-config=backend.hcl

infra-plan: infra-init ## Plan Terraform changes
	@echo "$(GREEN)Planning infrastructure for $(ENV)...$(NC)"
	cd $(TF_DIR) && terraform plan $(TF_VARS) -out=tfplan

infra-apply: ## Apply Terraform changes (requires plan)
	@echo "$(YELLOW)Applying infrastructure for $(ENV)...$(NC)"
	cd $(TF_DIR) && terraform apply tfplan

infra-destroy: ## Destroy infrastructure (DANGEROUS)
	@echo "$(RED)WARNING: Destroying $(ENV) infrastructure$(NC)"
	@read -p "Type '$(ENV)' to confirm: " confirm && \
		[ "$$confirm" = "$(ENV)" ] || (echo "Aborted" && exit 1)
	cd $(TF_DIR) && terraform destroy $(TF_VARS) -auto-approve

infra-output: ## Show Terraform outputs
	cd $(TF_DIR) && terraform output -json

# ==============================================================================
# Kubernetes
# ==============================================================================
.PHONY: k8s-setup k8s-context deploy verify

k8s-setup: ## Configure kubectl and install cluster dependencies
	@echo "$(GREEN)Setting up Kubernetes for $(ENV)...$(NC)"
	aws eks update-kubeconfig --region $(AWS_REGION) --name $(PROJECT_NAME)-$(ENV)
	kubectl create namespace $(HELM_NAMESPACE) --dry-run=client -o yaml | kubectl apply -f -
	kubectl apply -k kubernetes/base/
	kubectl apply -k kubernetes/overlays/$(ENV)/

k8s-context: ## Switch kubectl context to environment
	aws eks update-kubeconfig --region $(AWS_REGION) --name $(PROJECT_NAME)-$(ENV)

deploy: ## Deploy all services via Helm
	@echo "$(GREEN)Deploying services to $(ENV)...$(NC)"
	@for svc in $(SERVICES); do \
		echo "  Deploying $$svc..."; \
		helm upgrade --install $$svc infrastructure/helm-charts/$$svc \
			--namespace $(HELM_NAMESPACE) \
			--values infrastructure/helm-charts/$$svc/values-$(ENV).yaml \
			--wait --timeout 5m; \
	done
	@echo "$(GREEN)All services deployed$(NC)"

verify: ## Verify deployment health
	@echo "$(GREEN)Verifying $(ENV) deployment...$(NC)"
	kubectl get pods -n $(HELM_NAMESPACE) -o wide
	@echo ""
	kubectl get svc -n $(HELM_NAMESPACE)
	@echo ""
	@echo "$(GREEN)Running health checks...$(NC)"
	@kubectl exec -n $(HELM_NAMESPACE) deploy/api-gateway -- \
		curl -sf http://localhost:8000/api/v1/health || \
		echo "$(RED)Health check failed$(NC)"

# ==============================================================================
# Monitoring
# ==============================================================================
.PHONY: monitoring-setup monitoring-port-forward

monitoring-setup: ## Install Prometheus + Grafana stack
	helm repo add prometheus-community https://prometheus-community.github.io/helm-charts
	helm repo update
	helm upgrade --install monitoring prometheus-community/kube-prometheus-stack \
		--namespace monitoring --create-namespace \
		--values scripts/monitoring/prometheus-values.yaml \
		--wait --timeout 10m

monitoring-port-forward: ## Port-forward Grafana and Prometheus
	@echo "$(GREEN)Port-forwarding monitoring services...$(NC)"
	@echo "  Grafana:    http://localhost:3000"
	@echo "  Prometheus: http://localhost:9090"
	kubectl port-forward -n monitoring svc/monitoring-grafana 3000:80 &
	kubectl port-forward -n monitoring svc/monitoring-kube-prometheus-prometheus 9090:9090 &

# ==============================================================================
# ML
# ==============================================================================
.PHONY: ml-train ml-evaluate ml-deploy

ml-train: ## Train ML models
	@echo "$(GREEN)Training anomaly detection models...$(NC)"
	cd ml/training && python scripts/train_isolation_forest.py
	cd ml/training && python scripts/train_lstm_autoencoder.py
	@echo "$(GREEN)Models saved to ml/models/$(NC)"

ml-evaluate: ## Evaluate ML models
	cd ml/evaluation && python evaluate_models.py

ml-deploy: ## Deploy trained models to S3
	@echo "$(GREEN)Deploying models to S3...$(NC)"
	aws s3 sync ml/models/ s3://$(PROJECT_NAME)-$(ENV)-models/latest/ --delete

# ==============================================================================
# Chaos Engineering
# ==============================================================================
.PHONY: chaos-install chaos-pod-kill chaos-network-delay chaos-cpu-stress

chaos-install: ## Install Chaos Mesh
	helm repo add chaos-mesh https://charts.chaos-mesh.org
	helm upgrade --install chaos-mesh chaos-mesh/chaos-mesh \
		--namespace chaos-testing --create-namespace \
		--set chaosDaemon.runtime=containerd \
		--set chaosDaemon.socketPath=/run/containerd/containerd.sock

chaos-pod-kill: ## Run pod kill chaos experiment
	kubectl apply -f scripts/chaos/pod-kill.yaml

chaos-network-delay: ## Run network delay chaos experiment
	kubectl apply -f scripts/chaos/network-delay.yaml

chaos-cpu-stress: ## Run CPU stress chaos experiment
	kubectl apply -f scripts/chaos/cpu-stress.yaml

# ==============================================================================
# Cleanup
# ==============================================================================
.PHONY: clean

clean: ## Remove build artifacts, caches, virtualenvs
	find . -type d -name __pycache__ -exec rm -rf {} + 2>/dev/null || true
	find . -type d -name .pytest_cache -exec rm -rf {} + 2>/dev/null || true
	find . -type d -name .mypy_cache -exec rm -rf {} + 2>/dev/null || true
	find . -type f -name "*.pyc" -delete 2>/dev/null || true
	rm -rf infrastructure/terraform/environments/*/tfplan
	rm -rf infrastructure/terraform/environments/*/.terraform
