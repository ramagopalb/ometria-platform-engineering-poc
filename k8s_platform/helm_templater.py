"""
Kubernetes platform automation for Ometria's developer platform.
Generates Helm values, validates Kubernetes manifests, and manages
namespace provisioning for multi-tenant workloads.
"""
import json
import re
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Any
from enum import Enum


class Environment(Enum):
    DEVELOPMENT = "development"
    STAGING = "staging"
    PRODUCTION = "production"
    PREVIEW = "preview"


class WorkloadType(Enum):
    API_SERVICE = "api_service"
    DATA_PIPELINE = "data_pipeline"
    WORKER = "worker"
    CRONJOB = "cronjob"
    BATCH = "batch"


@dataclass
class ResourceRequirements:
    cpu_request: str
    memory_request: str
    cpu_limit: str
    memory_limit: str

    def validate(self) -> List[str]:
        errors = []
        cpu_pattern = re.compile(r"^\d+m?$")
        mem_pattern = re.compile(r"^\d+(?:Mi|Gi|Ki|m)?$")
        for val, name in [(self.cpu_request, "cpu_request"), (self.cpu_limit, "cpu_limit")]:
            if not cpu_pattern.match(val):
                errors.append(f"Invalid CPU value '{val}' for {name}")
        for val, name in [(self.memory_request, "memory_request"), (self.memory_limit, "memory_limit")]:
            if not mem_pattern.match(val):
                errors.append(f"Invalid memory value '{val}' for {name}")
        return errors

    def to_dict(self) -> Dict[str, Any]:
        return {
            "requests": {"cpu": self.cpu_request, "memory": self.memory_request},
            "limits": {"cpu": self.cpu_limit, "memory": self.memory_limit},
        }


# Preset resource profiles for Ometria workload types
RESOURCE_PROFILES = {
    "small": ResourceRequirements("100m", "128Mi", "200m", "256Mi"),
    "medium": ResourceRequirements("250m", "256Mi", "500m", "512Mi"),
    "large": ResourceRequirements("500m", "512Mi", "1000m", "1Gi"),
    "xlarge": ResourceRequirements("1000m", "1Gi", "2000m", "2Gi"),
    "data_pipeline": ResourceRequirements("500m", "1Gi", "2000m", "4Gi"),
}


@dataclass
class HpaConfig:
    min_replicas: int
    max_replicas: int
    cpu_target_percent: int = 70
    memory_target_percent: Optional[int] = None
    scale_down_stabilization_seconds: int = 300

    def validate(self) -> List[str]:
        errors = []
        if self.min_replicas < 1:
            errors.append("min_replicas must be >= 1")
        if self.max_replicas < self.min_replicas:
            errors.append("max_replicas must be >= min_replicas")
        if not (1 <= self.cpu_target_percent <= 100):
            errors.append("cpu_target_percent must be between 1 and 100")
        if self.memory_target_percent is not None and not (1 <= self.memory_target_percent <= 100):
            errors.append("memory_target_percent must be between 1 and 100")
        return errors


@dataclass
class ServiceDeploymentSpec:
    name: str
    namespace: str
    environment: str
    workload_type: str
    image_repository: str
    image_tag: str
    replicas: int = 2
    resources: Optional[ResourceRequirements] = None
    hpa: Optional[HpaConfig] = None
    env_vars: Dict[str, str] = field(default_factory=dict)
    labels: Dict[str, str] = field(default_factory=dict)
    annotations: Dict[str, str] = field(default_factory=dict)
    port: int = 8080
    health_check_path: str = "/health"

    def validate(self) -> List[str]:
        errors = []
        if not re.match(r"^[a-z0-9-]+$", self.name):
            errors.append(f"Service name '{self.name}' must be lowercase alphanumeric with hyphens")
        if not re.match(r"^[a-z0-9-]+$", self.namespace):
            errors.append(f"Namespace '{self.namespace}' must be lowercase alphanumeric with hyphens")
        if self.environment not in [e.value for e in Environment]:
            errors.append(f"Environment '{self.environment}' is not valid")
        if self.workload_type not in [w.value for w in WorkloadType]:
            errors.append(f"Workload type '{self.workload_type}' is not valid")
        if not self.image_repository:
            errors.append("image_repository is required")
        if not self.image_tag:
            errors.append("image_tag is required")
        if self.replicas < 1:
            errors.append("replicas must be >= 1")
        if not (1 <= self.port <= 65535):
            errors.append(f"port {self.port} must be between 1 and 65535")
        if self.resources:
            errors.extend(self.resources.validate())
        if self.hpa:
            errors.extend(self.hpa.validate())
        return errors


class HelmValuesGenerator:
    """Generates Helm values YAML structure for Ometria services."""

    DEFAULT_LABELS = {
        "managed-by": "platform-team",
        "part-of": "ometria-platform",
    }

    def generate(self, spec: ServiceDeploymentSpec) -> Dict[str, Any]:
        errors = spec.validate()
        if errors:
            raise ValueError(f"Invalid deployment spec: {'; '.join(errors)}")

        resources = spec.resources or RESOURCE_PROFILES.get("medium")
        labels = {**self.DEFAULT_LABELS, "environment": spec.environment, **spec.labels}

        values: Dict[str, Any] = {
            "nameOverride": spec.name,
            "fullnameOverride": spec.name,
            "replicaCount": spec.replicas,
            "image": {
                "repository": spec.image_repository,
                "tag": spec.image_tag,
                "pullPolicy": "Always" if spec.environment == "production" else "IfNotPresent",
            },
            "service": {
                "type": "ClusterIP",
                "port": spec.port,
            },
            "resources": resources.to_dict() if resources else {},
            "env": [{"name": k, "value": v} for k, v in spec.env_vars.items()],
            "labels": labels,
            "annotations": spec.annotations,
            "livenessProbe": {
                "httpGet": {"path": spec.health_check_path, "port": spec.port},
                "initialDelaySeconds": 30,
                "periodSeconds": 10,
            },
            "readinessProbe": {
                "httpGet": {"path": spec.health_check_path, "port": spec.port},
                "initialDelaySeconds": 10,
                "periodSeconds": 5,
            },
        }

        if spec.hpa:
            values["autoscaling"] = {
                "enabled": True,
                "minReplicas": spec.hpa.min_replicas,
                "maxReplicas": spec.hpa.max_replicas,
                "targetCPUUtilizationPercentage": spec.hpa.cpu_target_percent,
            }
            if spec.hpa.memory_target_percent:
                values["autoscaling"]["targetMemoryUtilizationPercentage"] = spec.hpa.memory_target_percent
        else:
            values["autoscaling"] = {"enabled": False}

        return values


class NamespaceProvisioner:
    """Provisions Kubernetes namespaces for Ometria's multi-tenant platform."""

    REQUIRED_LABELS = {"managed-by", "environment", "team"}
    SYSTEM_NAMESPACES = {"kube-system", "kube-public", "kube-node-lease", "default"}

    @dataclass
    class NamespaceSpec:
        name: str
        environment: str
        team: str
        resource_quota: Optional[Dict[str, str]] = None
        labels: Dict[str, str] = field(default_factory=dict)
        annotations: Dict[str, str] = field(default_factory=dict)
        ttl_hours: Optional[int] = None  # For preview environments

    def validate_namespace_spec(self, spec: "NamespaceProvisioner.NamespaceSpec") -> List[str]:
        errors = []
        if spec.name in self.SYSTEM_NAMESPACES:
            errors.append(f"Cannot provision system namespace '{spec.name}'")
        if not re.match(r"^[a-z0-9-]{1,63}$", spec.name):
            errors.append(f"Namespace name '{spec.name}' is invalid")
        if spec.environment not in [e.value for e in Environment]:
            errors.append(f"Environment '{spec.environment}' is not valid")
        if not spec.team:
            errors.append("Team label is required")
        return errors

    def generate_namespace_manifest(self, spec: "NamespaceProvisioner.NamespaceSpec") -> Dict[str, Any]:
        errors = self.validate_namespace_spec(spec)
        if errors:
            raise ValueError(f"Invalid namespace spec: {'; '.join(errors)}")

        labels = {
            "managed-by": "platform-team",
            "environment": spec.environment,
            "team": spec.team,
            **spec.labels,
        }
        if spec.ttl_hours:
            from datetime import datetime, timezone, timedelta
            expiry = datetime.now(timezone.utc) + timedelta(hours=spec.ttl_hours)
            labels["preview-expiry"] = expiry.isoformat()

        manifest: Dict[str, Any] = {
            "apiVersion": "v1",
            "kind": "Namespace",
            "metadata": {
                "name": spec.name,
                "labels": labels,
                "annotations": spec.annotations,
            },
        }

        result = {"namespace": manifest}
        if spec.resource_quota:
            result["resource_quota"] = {
                "apiVersion": "v1",
                "kind": "ResourceQuota",
                "metadata": {"name": f"{spec.name}-quota", "namespace": spec.name},
                "spec": {"hard": spec.resource_quota},
            }
        return result

    def is_preview_namespace(self, spec: "NamespaceProvisioner.NamespaceSpec") -> bool:
        return spec.environment == Environment.PREVIEW.value or spec.ttl_hours is not None


class RbacPolicyGenerator:
    """Generates RBAC policies for Ometria's Kubernetes platform."""

    PLATFORM_TEAM_RULES = [
        {"apiGroups": ["*"], "resources": ["*"], "verbs": ["*"]},
    ]

    SERVICE_TEAM_RULES = [
        {"apiGroups": ["apps"], "resources": ["deployments", "replicasets", "statefulsets"],
         "verbs": ["get", "list", "watch", "create", "update", "patch"]},
        {"apiGroups": [""], "resources": ["pods", "services", "configmaps", "secrets"],
         "verbs": ["get", "list", "watch"]},
        {"apiGroups": [""], "resources": ["pods/log", "pods/exec"],
         "verbs": ["get", "create"]},
    ]

    READ_ONLY_RULES = [
        {"apiGroups": ["apps"], "resources": ["deployments", "replicasets"],
         "verbs": ["get", "list", "watch"]},
        {"apiGroups": [""], "resources": ["pods", "services", "configmaps"],
         "verbs": ["get", "list", "watch"]},
    ]

    def generate_role(self, name: str, namespace: str, rules: List[Dict]) -> Dict[str, Any]:
        return {
            "apiVersion": "rbac.authorization.k8s.io/v1",
            "kind": "Role",
            "metadata": {"name": name, "namespace": namespace},
            "rules": rules,
        }

    def generate_rolebinding(self, name: str, namespace: str,
                              role_name: str, subjects: List[Dict]) -> Dict[str, Any]:
        return {
            "apiVersion": "rbac.authorization.k8s.io/v1",
            "kind": "RoleBinding",
            "metadata": {"name": name, "namespace": namespace},
            "roleRef": {
                "apiGroup": "rbac.authorization.k8s.io",
                "kind": "Role",
                "name": role_name,
            },
            "subjects": subjects,
        }

    def validate_rules(self, rules: List[Dict]) -> List[str]:
        errors = []
        valid_verbs = {"get", "list", "watch", "create", "update", "patch", "delete", "deletecollection", "*"}
        for i, rule in enumerate(rules):
            if "verbs" not in rule:
                errors.append(f"Rule {i} missing 'verbs'")
                continue
            invalid_verbs = set(rule["verbs"]) - valid_verbs
            if invalid_verbs:
                errors.append(f"Rule {i} has invalid verbs: {invalid_verbs}")
            if "resources" not in rule:
                errors.append(f"Rule {i} missing 'resources'")
        return errors
