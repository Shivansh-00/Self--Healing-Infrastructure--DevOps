# ADR-001: Use EKS over ECS for Container Orchestration

**Date:** 2026-04-18  
**Status:** Accepted  
**Deciders:** Platform Engineering Team  

## Context

We need a container orchestration platform for running our microservices. The primary candidates are:
1. Amazon EKS (Managed Kubernetes)
2. Amazon ECS (AWS-native container service)
3. Self-managed Kubernetes on EC2

## Decision

**Use Amazon EKS (Managed Kubernetes).**

## Rationale

1. **Custom Resource Definitions (CRDs):** Our Healing Controller is a Kubernetes Operator that watches custom `HealingPolicy` resources. This is a native K8s pattern with no equivalent in ECS.

2. **Ecosystem:** We depend on Prometheus Operator, KEDA, Chaos Mesh, and ArgoCD — all Kubernetes-native tools with no ECS equivalents.

3. **Portability:** If we need to run on GKE or AKS in the future (multi-cloud DR), the migration cost is minimal.

4. **Hiring:** K8s expertise is more transferable and easier to hire for than ECS.

## Trade-offs

- **Higher complexity** than ECS. Mitigated by using managed node groups and Terraform modules.
- **Cost:** EKS control plane costs $73/mo (ECS control plane is free). Acceptable for the capabilities gained.
- **Learning curve:** Team needs K8s expertise. Mitigated by extensive runbooks.

## Consequences

- All services deployed as Kubernetes Deployments/StatefulSets
- Must maintain Kubernetes version upgrades (quarterly)
- Need dedicated monitoring for K8s control plane health
