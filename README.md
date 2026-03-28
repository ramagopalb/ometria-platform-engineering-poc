# Ometria Platform Engineering POC

**Candidate:** Ram Gopal Reddy Basireddy
**Role:** Senior Platform Engineer — Ometria
**GitHub:** [ramagopalb](https://github.com/ramagopalb)

---

## Overview

This POC demonstrates platform engineering capabilities aligned to Ometria's retail marketing SaaS platform: data pipeline infrastructure, Kubernetes platform automation, AWS infrastructure management, and observability for data-intensive workloads.

## Modules

| Module | Description |
|---|---|
| `kafka_pipeline/` | Retail event streaming simulation — event producer, consumer lag monitoring, SLO tracking |
| `k8s_platform/` | Kubernetes platform automation — Helm templating, namespace provisioning, RBAC policy generation |
| `aws_infra/` | AWS infrastructure automation — Terraform validation, OPA tag policy, EKS/MSK config, cost optimisation |
| `observability/` | Prometheus/Grafana observability — alert rules, SLO definitions, dashboard provisioning |

## Key Demonstrations

- **Retail Data Pipeline Infrastructure**: Kafka event routing, consumer lag monitoring, SLO compliance tracking, and throughput validation for billions of retail events
- **Internal Developer Platform**: Self-service Helm values generation, Kubernetes namespace provisioning with resource quotas, RBAC policy generation for multi-tenant workloads
- **AWS Platform Engineering**: EKS cluster config validation, MSK Kafka cluster provisioning, Terraform remote state, OPA tag policy enforcement, cost optimisation analysis
- **Platform Observability**: Prometheus alert rules, SLO definitions with error budget tracking, Grafana dashboard provisioning for data-heavy SaaS systems

## Tests

186 pytest tests across 4 test files — all passing.

```bash
python -m pytest tests/ -v
```

## Tech Stack

- AWS (EKS, MSK, RDS, S3, IAM)
- Kubernetes (Helm, ArgoCD, RBAC)
- Terraform / Terragrunt
- Kafka event streaming
- Prometheus / Grafana / OpenTelemetry
- Python 3.13
