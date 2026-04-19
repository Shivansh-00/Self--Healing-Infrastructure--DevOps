#!/usr/bin/env bash
# =============================================================================
# Self-Healing Infrastructure — Monitoring & Observability Stack Setup
# Deploys: Prometheus, Grafana, Alertmanager, Fluent Bit, Elasticsearch,
#          Kibana, OpenTelemetry Collector
# =============================================================================
set -euo pipefail

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
MONITORING_DIR="${PROJECT_ROOT}/monitoring"

PROMETHEUS_NAMESPACE="monitoring"
LOGGING_NAMESPACE="logging"
OTEL_NAMESPACE="observability"

KUBE_PROMETHEUS_CHART_VERSION="57.0.0"
FLUENT_BIT_CHART_VERSION="0.43.0"
ELASTICSEARCH_CHART_VERSION="8.5.1"
KIBANA_CHART_VERSION="8.5.1"

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m'

# ---------------------------------------------------------------------------
# Helper Functions
# ---------------------------------------------------------------------------
log_info()    { echo -e "${BLUE}[INFO]${NC}  $*"; }
log_success() { echo -e "${GREEN}[OK]${NC}    $*"; }
log_warn()    { echo -e "${YELLOW}[WARN]${NC}  $*"; }
log_error()   { echo -e "${RED}[ERROR]${NC} $*"; }

wait_for_pods() {
    local namespace="$1"
    local label="$2"
    local timeout="${3:-300}"

    log_info "Waiting for pods with label '${label}' in namespace '${namespace}'..."
    if kubectl wait --for=condition=Ready pod \
        -l "${label}" \
        -n "${namespace}" \
        --timeout="${timeout}s" 2>/dev/null; then
        log_success "Pods ready in ${namespace}"
    else
        log_warn "Some pods may not be ready yet in ${namespace}. Continuing..."
    fi
}

check_prerequisites() {
    log_info "Checking prerequisites..."

    local missing=()
    for cmd in kubectl helm jq curl; do
        if ! command -v "${cmd}" &>/dev/null; then
            missing+=("${cmd}")
        fi
    done

    if [[ ${#missing[@]} -gt 0 ]]; then
        log_error "Missing required tools: ${missing[*]}"
        exit 1
    fi

    # Verify cluster connectivity
    if ! kubectl cluster-info &>/dev/null; then
        log_error "Cannot connect to Kubernetes cluster"
        exit 1
    fi

    log_success "All prerequisites met"
}

# ---------------------------------------------------------------------------
# Step 1: Create Namespaces
# ---------------------------------------------------------------------------
setup_namespaces() {
    log_info "=== Step 1: Creating Namespaces ==="

    kubectl apply -f "${MONITORING_DIR}/logging/namespace.yaml"

    for ns in "${PROMETHEUS_NAMESPACE}" "${OTEL_NAMESPACE}"; do
        kubectl create namespace "${ns}" --dry-run=client -o yaml | \
            kubectl apply -f -
        kubectl label namespace "${ns}" \
            app.kubernetes.io/part-of=self-healing-infra \
            purpose="${ns}" \
            --overwrite
    done

    log_success "Namespaces created"
}

# ---------------------------------------------------------------------------
# Step 2: Create Secrets (placeholder — replace with real values)
# ---------------------------------------------------------------------------
setup_secrets() {
    log_info "=== Step 2: Creating Secrets ==="

    # Grafana admin credentials
    if ! kubectl get secret grafana-admin-credentials -n "${PROMETHEUS_NAMESPACE}" &>/dev/null; then
        kubectl create secret generic grafana-admin-credentials \
            -n "${PROMETHEUS_NAMESPACE}" \
            --from-literal=admin-user=admin \
            --from-literal=admin-password="$(openssl rand -base64 24)"
        log_success "Grafana admin credentials created"
    else
        log_warn "Grafana admin credentials already exist, skipping"
    fi

    # Alertmanager Slack webhook
    if ! kubectl get secret slack-webhook-url -n "${PROMETHEUS_NAMESPACE}" &>/dev/null; then
        kubectl create secret generic slack-webhook-url \
            -n "${PROMETHEUS_NAMESPACE}" \
            --from-literal=url="${SLACK_WEBHOOK_URL:-https://hooks.slack.com/services/PLACEHOLDER}"
        log_warn "Slack webhook created with placeholder — update with real webhook URL"
    fi

    # PagerDuty service key
    if ! kubectl get secret pagerduty-service-key -n "${PROMETHEUS_NAMESPACE}" &>/dev/null; then
        kubectl create secret generic pagerduty-service-key \
            -n "${PROMETHEUS_NAMESPACE}" \
            --from-literal=service-key="${PAGERDUTY_SERVICE_KEY:-PLACEHOLDER}"
        log_warn "PagerDuty key created with placeholder — update with real service key"
    fi

    # Thanos object store config
    if ! kubectl get secret thanos-objstore-config -n "${PROMETHEUS_NAMESPACE}" &>/dev/null; then
        cat <<EOF | kubectl apply -f -
apiVersion: v1
kind: Secret
metadata:
  name: thanos-objstore-config
  namespace: ${PROMETHEUS_NAMESPACE}
type: Opaque
stringData:
  objstore.yml: |
    type: S3
    config:
      bucket: ${THANOS_S3_BUCKET:-self-healing-thanos-metrics}
      endpoint: s3.${AWS_REGION:-us-west-2}.amazonaws.com
      region: ${AWS_REGION:-us-west-2}
EOF
        log_success "Thanos object store config created"
    fi

    # Prometheus basic auth
    if ! kubectl get secret prometheus-basic-auth -n "${PROMETHEUS_NAMESPACE}" &>/dev/null; then
        PROM_PASSWORD="$(openssl rand -base64 24)"
        PROM_HTPASSWD="$(htpasswd -nbB admin "${PROM_PASSWORD}" 2>/dev/null || echo "admin:$(openssl passwd -apr1 "${PROM_PASSWORD}")")"
        kubectl create secret generic prometheus-basic-auth \
            -n "${PROMETHEUS_NAMESPACE}" \
            --from-literal=auth="${PROM_HTPASSWD}"
        log_success "Prometheus basic auth created"
    fi

    log_success "Secrets setup complete"
}

# ---------------------------------------------------------------------------
# Step 3: Add Helm Repositories
# ---------------------------------------------------------------------------
setup_helm_repos() {
    log_info "=== Step 3: Adding Helm Repositories ==="

    helm repo add prometheus-community https://prometheus-community.github.io/helm-charts 2>/dev/null || true
    helm repo add fluent https://fluent.github.io/helm-charts 2>/dev/null || true
    helm repo add elastic https://helm.elastic.co 2>/dev/null || true
    helm repo update

    log_success "Helm repositories updated"
}

# ---------------------------------------------------------------------------
# Step 4: Deploy kube-prometheus-stack (Prometheus + Grafana + Alertmanager)
# ---------------------------------------------------------------------------
deploy_prometheus_stack() {
    log_info "=== Step 4: Deploying kube-prometheus-stack ==="

    # Extract values from ConfigMap (the file itself is a valid values file wrapped in a ConfigMap)
    # We use the raw values.yaml file path for helm
    local VALUES_FILE="${MONITORING_DIR}/prometheus/kube-prometheus-stack-values.yaml"

    helm upgrade --install self-healing-monitoring \
        prometheus-community/kube-prometheus-stack \
        --version "${KUBE_PROMETHEUS_CHART_VERSION}" \
        --namespace "${PROMETHEUS_NAMESPACE}" \
        --values "${VALUES_FILE}" \
        --timeout 10m \
        --wait

    log_success "kube-prometheus-stack deployed"

    # Apply PrometheusRules
    log_info "Applying PrometheusRules..."
    kubectl apply -f "${MONITORING_DIR}/prometheus/rules/" -n "${PROMETHEUS_NAMESPACE}"
    log_success "PrometheusRules applied"

    # Apply ServiceMonitors
    log_info "Applying ServiceMonitors..."
    kubectl apply -f "${MONITORING_DIR}/prometheus/service-monitors/" -n self-healing
    log_success "ServiceMonitors applied"

    # Apply Grafana dashboards
    log_info "Applying Grafana dashboards..."
    kubectl apply -f "${MONITORING_DIR}/grafana/dashboards/" -n "${PROMETHEUS_NAMESPACE}"
    log_success "Grafana dashboards applied"

    # Apply Grafana datasources
    log_info "Applying Grafana datasources..."
    kubectl apply -f "${MONITORING_DIR}/grafana/datasources.yaml" -n "${PROMETHEUS_NAMESPACE}"
    log_success "Grafana datasources applied"

    wait_for_pods "${PROMETHEUS_NAMESPACE}" "app.kubernetes.io/instance=self-healing-monitoring"
}

# ---------------------------------------------------------------------------
# Step 5: Deploy Elasticsearch
# ---------------------------------------------------------------------------
deploy_elasticsearch() {
    log_info "=== Step 5: Deploying Elasticsearch ==="

    local VALUES_FILE="${MONITORING_DIR}/logging/elasticsearch-values.yaml"

    helm upgrade --install elasticsearch \
        elastic/elasticsearch \
        --version "${ELASTICSEARCH_CHART_VERSION}" \
        --namespace "${LOGGING_NAMESPACE}" \
        --values "${VALUES_FILE}" \
        --timeout 10m \
        --wait

    log_success "Elasticsearch deployed"

    wait_for_pods "${LOGGING_NAMESPACE}" "app=elasticsearch-master" 600

    # Wait for Elasticsearch to be fully ready before applying templates
    log_info "Waiting for Elasticsearch cluster health..."
    local ES_HOST="https://elasticsearch-master.${LOGGING_NAMESPACE}.svc.cluster.local:9200"
    local retries=30
    while [[ ${retries} -gt 0 ]]; do
        if kubectl exec -n "${LOGGING_NAMESPACE}" elasticsearch-master-0 -- \
            curl -sk "${ES_HOST}/_cluster/health" 2>/dev/null | jq -e '.status == "green" or .status == "yellow"' &>/dev/null; then
            log_success "Elasticsearch cluster is healthy"
            break
        fi
        retries=$((retries - 1))
        sleep 10
    done

    # Apply ILM policies
    log_info "Applying ILM policies..."
    for policy_file in self-healing-logs-policy system-logs-policy healing-audit-policy; do
        local policy_name="${policy_file}"
        local policy_json
        policy_json=$(kubectl get configmap elasticsearch-ilm-policies -n "${LOGGING_NAMESPACE}" -o jsonpath="{.data.${policy_file}\.json}" 2>/dev/null)
        if [[ -n "${policy_json}" ]]; then
            kubectl exec -n "${LOGGING_NAMESPACE}" elasticsearch-master-0 -- \
                curl -sk -X PUT "${ES_HOST}/_ilm/policy/${policy_name}" \
                -H 'Content-Type: application/json' \
                -d "${policy_json}"
            log_success "ILM policy '${policy_name}' applied"
        fi
    done

    # Apply index templates
    log_info "Applying index templates..."
    for template_file in self-healing-logs-template system-logs-template healing-audit-template; do
        local template_name="${template_file}"
        local template_json
        template_json=$(kubectl get configmap elasticsearch-index-templates -n "${LOGGING_NAMESPACE}" -o jsonpath="{.data.${template_file}\.json}" 2>/dev/null)
        if [[ -n "${template_json}" ]]; then
            kubectl exec -n "${LOGGING_NAMESPACE}" elasticsearch-master-0 -- \
                curl -sk -X PUT "${ES_HOST}/_index_template/${template_name}" \
                -H 'Content-Type: application/json' \
                -d "${template_json}"
            log_success "Index template '${template_name}' applied"
        fi
    done

    # Create initial indices with write aliases
    log_info "Creating initial indices..."
    for index_alias in self-healing self-healing-system healing-audit; do
        kubectl exec -n "${LOGGING_NAMESPACE}" elasticsearch-master-0 -- \
            curl -sk -X PUT "${ES_HOST}/${index_alias}-000001" \
            -H 'Content-Type: application/json' \
            -d "{\"aliases\":{\"${index_alias}\":{\"is_write_index\":true}}}" || true
    done
    log_success "Initial indices created"
}

# ---------------------------------------------------------------------------
# Step 6: Deploy Kibana
# ---------------------------------------------------------------------------
deploy_kibana() {
    log_info "=== Step 6: Deploying Kibana ==="

    local VALUES_FILE="${MONITORING_DIR}/logging/kibana-values.yaml"

    helm upgrade --install kibana \
        elastic/kibana \
        --version "${KIBANA_CHART_VERSION}" \
        --namespace "${LOGGING_NAMESPACE}" \
        --values "${VALUES_FILE}" \
        --timeout 10m \
        --wait

    log_success "Kibana deployed"

    wait_for_pods "${LOGGING_NAMESPACE}" "app=kibana" 300

    # Import saved objects
    log_info "Importing Kibana saved objects..."
    local KIBANA_HOST="http://kibana.${LOGGING_NAMESPACE}.svc.cluster.local:5601"
    local retries=20
    while [[ ${retries} -gt 0 ]]; do
        if kubectl exec -n "${LOGGING_NAMESPACE}" deployment/kibana -- \
            curl -s "${KIBANA_HOST}/kibana/api/status" 2>/dev/null | jq -e '.status.overall.level == "available"' &>/dev/null; then
            break
        fi
        retries=$((retries - 1))
        sleep 15
    done

    local ndjson
    ndjson=$(kubectl get configmap kibana-saved-objects -n "${LOGGING_NAMESPACE}" -o jsonpath='{.data.saved-objects\.ndjson}' 2>/dev/null)
    if [[ -n "${ndjson}" ]]; then
        kubectl exec -n "${LOGGING_NAMESPACE}" deployment/kibana -- \
            curl -s -X POST "${KIBANA_HOST}/kibana/api/saved_objects/_import?overwrite=true" \
            -H "kbn-xsrf: true" \
            --form file="@/dev/stdin" <<< "${ndjson}" || true
        log_success "Kibana saved objects imported"
    fi
}

# ---------------------------------------------------------------------------
# Step 7: Deploy Fluent Bit
# ---------------------------------------------------------------------------
deploy_fluent_bit() {
    log_info "=== Step 7: Deploying Fluent Bit ==="

    local VALUES_FILE="${MONITORING_DIR}/logging/fluent-bit-values.yaml"

    # Apply pipeline ConfigMaps first
    kubectl apply -f "${MONITORING_DIR}/logging/fluent-bit-pipelines.yaml" -n "${LOGGING_NAMESPACE}"

    # Apply ILM and index template ConfigMaps
    kubectl apply -f "${MONITORING_DIR}/logging/elasticsearch-ilm-policies.yaml" -n "${LOGGING_NAMESPACE}"
    kubectl apply -f "${MONITORING_DIR}/logging/elasticsearch-index-templates.yaml" -n "${LOGGING_NAMESPACE}"

    helm upgrade --install fluent-bit \
        fluent/fluent-bit \
        --version "${FLUENT_BIT_CHART_VERSION}" \
        --namespace "${LOGGING_NAMESPACE}" \
        --values "${VALUES_FILE}" \
        --timeout 5m \
        --wait

    log_success "Fluent Bit deployed"

    wait_for_pods "${LOGGING_NAMESPACE}" "app.kubernetes.io/name=fluent-bit" 120
}

# ---------------------------------------------------------------------------
# Step 8: Deploy OpenTelemetry Collector
# ---------------------------------------------------------------------------
deploy_otel_collector() {
    log_info "=== Step 8: Deploying OpenTelemetry Collector ==="

    # Apply all OTel manifests
    kubectl apply -f "${MONITORING_DIR}/otel/" -n "${OTEL_NAMESPACE}"

    log_success "OpenTelemetry Collector deployed"

    wait_for_pods "${OTEL_NAMESPACE}" "app=otel-collector" 120
}

# ---------------------------------------------------------------------------
# Step 9: Verify Deployment
# ---------------------------------------------------------------------------
verify_deployment() {
    log_info "=== Step 9: Verifying Deployment ==="

    echo ""
    echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
    echo "                  DEPLOYMENT VERIFICATION REPORT"
    echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"

    # Monitoring namespace
    echo ""
    echo "📊 Monitoring Namespace (${PROMETHEUS_NAMESPACE}):"
    echo "──────────────────────────────────────────────"
    kubectl get pods -n "${PROMETHEUS_NAMESPACE}" --no-headers 2>/dev/null | \
        awk '{printf "  %-55s %s\n", $1, $3}'

    # Logging namespace
    echo ""
    echo "📝 Logging Namespace (${LOGGING_NAMESPACE}):"
    echo "──────────────────────────────────────────────"
    kubectl get pods -n "${LOGGING_NAMESPACE}" --no-headers 2>/dev/null | \
        awk '{printf "  %-55s %s\n", $1, $3}'

    # Observability namespace
    echo ""
    echo "🔭 Observability Namespace (${OTEL_NAMESPACE}):"
    echo "──────────────────────────────────────────────"
    kubectl get pods -n "${OTEL_NAMESPACE}" --no-headers 2>/dev/null | \
        awk '{printf "  %-55s %s\n", $1, $3}'

    # ServiceMonitors
    echo ""
    echo "📡 ServiceMonitors:"
    echo "──────────────────────────────────────────────"
    kubectl get servicemonitors --all-namespaces --no-headers 2>/dev/null | \
        awk '{printf "  %-20s %s\n", $1, $2}'

    # PrometheusRules
    echo ""
    echo "📏 PrometheusRules:"
    echo "──────────────────────────────────────────────"
    kubectl get prometheusrules -n "${PROMETHEUS_NAMESPACE}" --no-headers 2>/dev/null | \
        awk '{printf "  %s\n", $1}'

    # Grafana dashboards (ConfigMaps)
    echo ""
    echo "📈 Grafana Dashboards:"
    echo "──────────────────────────────────────────────"
    kubectl get configmaps -n "${PROMETHEUS_NAMESPACE}" -l grafana_dashboard=1 --no-headers 2>/dev/null | \
        awk '{printf "  %s\n", $1}'

    # Elasticsearch indices
    echo ""
    echo "🗂️  Elasticsearch Indices:"
    echo "──────────────────────────────────────────────"
    kubectl exec -n "${LOGGING_NAMESPACE}" elasticsearch-master-0 -- \
        curl -sk "https://localhost:9200/_cat/indices/self-healing*,healing-audit*?v&h=index,health,status,docs.count,store.size" 2>/dev/null || \
        echo "  (Elasticsearch not reachable or not yet ready)"

    echo ""
    echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
    echo "                    DEPLOYMENT COMPLETE"
    echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
    echo ""
    echo "  Grafana:       https://grafana.self-healing.internal"
    echo "  Prometheus:    https://prometheus.self-healing.internal"
    echo "  Alertmanager:  https://alertmanager.self-healing.internal"
    echo "  Kibana:        https://kibana.self-healing.internal/kibana"
    echo ""
    echo "  Grafana admin password:"
    echo "    kubectl get secret grafana-admin-credentials -n ${PROMETHEUS_NAMESPACE} -o jsonpath='{.data.admin-password}' | base64 -d"
    echo ""

    log_success "Monitoring & Observability stack fully deployed!"
}

# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
main() {
    echo ""
    echo "╔═══════════════════════════════════════════════════════════════════╗"
    echo "║   Self-Healing Infrastructure — Monitoring & Observability       ║"
    echo "║   Phase 5 Setup Script                                          ║"
    echo "╚═══════════════════════════════════════════════════════════════════╝"
    echo ""

    check_prerequisites
    setup_namespaces
    setup_secrets
    setup_helm_repos
    deploy_prometheus_stack
    deploy_elasticsearch
    deploy_kibana
    deploy_fluent_bit
    deploy_otel_collector
    verify_deployment
}

# Handle arguments
case "${1:-deploy}" in
    deploy)
        main
        ;;
    verify)
        verify_deployment
        ;;
    prometheus)
        setup_helm_repos
        deploy_prometheus_stack
        ;;
    logging)
        setup_helm_repos
        deploy_elasticsearch
        deploy_kibana
        deploy_fluent_bit
        ;;
    otel)
        deploy_otel_collector
        ;;
    *)
        echo "Usage: $0 {deploy|verify|prometheus|logging|otel}"
        echo ""
        echo "  deploy      Full deployment (default)"
        echo "  verify      Verify existing deployment"
        echo "  prometheus  Deploy only Prometheus stack"
        echo "  logging     Deploy only logging stack (ES + Kibana + Fluent Bit)"
        echo "  otel        Deploy only OpenTelemetry Collector"
        exit 1
        ;;
esac
