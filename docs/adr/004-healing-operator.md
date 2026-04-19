# ADR-004: Healing Controller as Kubernetes Operator

**Date:** 2026-04-18  
**Status:** Accepted  
**Deciders:** Platform Engineering Team  

## Context

The healing controller needs to:
1. React to anomaly events
2. Evaluate remediation policies
3. Execute actions against Kubernetes (restart pods, rollback deployments, scale replicas)
4. Execute actions against AWS (terminate instances, modify ASGs)
5. Maintain safety mechanisms (blast radius, circuit breakers)
6. Provide declarative configuration (policies as code)

Options:
- A: Standard microservice that calls K8s API
- B: Kubernetes Operator with CRDs
- C: AWS Lambda functions triggered by events

## Decision

**Option B: Kubernetes Operator with Custom Resource Definitions (CRDs).**

## Rationale

1. **Declarative policies:** `HealingPolicy` CRDs are GitOps-friendly. Policies are version-controlled, reviewed in PRs, and applied via ArgoCD. The Operator watches for CRD changes and reconciles automatically.

2. **Leader election:** K8s provides native leader election. Only one controller instance is active. Passive replica takes over instantly if active crashes.

3. **Event-driven reconciliation:** Operator Framework (kopf) provides watch/reconcile loop pattern — the same pattern used by every production controller in K8s.

4. **RBAC integration:** The operator's ServiceAccount gets precise RBAC (can restart pods, patch deployments). No external credential management.

5. **Status reporting:** CRD `.status` field shows last action, health, and outcome — visible via `kubectl get healingpolicies`.

## Why Not Lambda (Option C)

- Cold start latency (500ms–5s) is unacceptable for urgent remediations
- No native K8s API access (would need VPC endpoint + IRSA complexity)
- Stateless — can't maintain circuit breaker state without external DynamoDB
- Testing is harder (no local K8s context)

## Trade-offs

- **Operator complexity:** Writing a K8s operator is harder than a simple microservice. Mitigated by using `kopf` (Python) which abstracts most complexity.
- **Deployment coupling:** Operator must run in-cluster. Cannot be deployed independently. Acceptable — the operator IS the cluster's immune system.

## Consequences

- `HealingPolicy` CRD defined and installed via Helm
- Operator image built and deployed via standard CI/CD
- RBAC role with precise verb/resource permissions
- Operator health monitored by separate Prometheus alerts (quis custodiet ipsos custodes)
