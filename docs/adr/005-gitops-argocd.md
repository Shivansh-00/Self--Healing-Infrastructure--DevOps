# ADR-005: GitOps with ArgoCD for Deployment

**Date:** 2026-04-18  
**Status:** Accepted  
**Deciders:** Platform Engineering Team  

## Context

Need a deployment strategy that:
1. Supports multi-environment (dev, staging, prod)
2. Provides audit trail for all changes
3. Enables fast rollback
4. Integrates with PR-based review workflow
5. Handles both application code and infrastructure config

Options: ArgoCD, Flux, Spinnaker, plain kubectl in CI/CD.

## Decision

**Use ArgoCD for GitOps-based deployments.**

## Rationale

1. **Git as source of truth:** Every deployment is a Git commit. Full audit trail via `git log`. Rollback = `git revert`.

2. **Drift detection:** ArgoCD continuously compares desired state (Git) with actual state (cluster). Alerts on drift, can auto-sync.

3. **Multi-environment:** Kustomize overlays for dev/staging/prod. ArgoCD ApplicationSets generate per-environment Applications.

4. **UI:** ArgoCD provides a production dashboard showing sync status, health, and diff for every application.

5. **Progressive delivery:** Integrates with Argo Rollouts for canary/blue-green deployments.

### Why Not Flux

- Flux is excellent but ArgoCD's UI is stronger for cross-team visibility
- ArgoCD's ApplicationSet controller handles multi-env better
- More mature RBAC model for multi-tenant clusters

## Trade-offs

- **Another component to run:** ArgoCD itself needs HA deployment (3 replicas). Adds ~1.5 vCPU + 2GB RAM.
- **Learning curve:** Team needs to learn ArgoCD concepts (Application, AppProject, sync policies).
- **Secret management:** ArgoCD stores repo credentials. Must use sealed-secrets or external-secrets operator.

## Consequences

- All deployment manifests live in `kubernetes/` directory (Kustomize)
- ArgoCD Applications defined in `deploy/argocd/`
- CI pushes images to ECR + updates image tags in Git
- ArgoCD detects Git change → syncs to cluster
- No `kubectl apply` in CI/CD pipelines (all through ArgoCD)
