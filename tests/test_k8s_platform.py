"""
Tests for Kubernetes platform automation: Helm templating, namespace provisioning, RBAC.
"""
import pytest
import sys
import os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from k8s_platform.helm_templater import (
    ResourceRequirements, HpaConfig, ServiceDeploymentSpec,
    HelmValuesGenerator, NamespaceProvisioner, RbacPolicyGenerator,
    RESOURCE_PROFILES, Environment, WorkloadType,
)


# ===== ResourceRequirements tests =====

class TestResourceRequirements:
    def test_valid_resources(self):
        r = ResourceRequirements("100m", "128Mi", "200m", "256Mi")
        errors = r.validate()
        assert errors == []

    def test_invalid_cpu_fails(self):
        r = ResourceRequirements("abc", "128Mi", "200m", "256Mi")
        errors = r.validate()
        assert any("cpu" in e.lower() for e in errors)

    def test_invalid_memory_fails(self):
        r = ResourceRequirements("100m", "128XX", "200m", "256Mi")
        errors = r.validate()
        assert any("memory" in e.lower() for e in errors)

    def test_to_dict_structure(self):
        r = ResourceRequirements("100m", "128Mi", "500m", "512Mi")
        d = r.to_dict()
        assert "requests" in d
        assert "limits" in d
        assert d["requests"]["cpu"] == "100m"
        assert d["limits"]["memory"] == "512Mi"

    def test_gi_memory_is_valid(self):
        r = ResourceRequirements("500m", "1Gi", "2000m", "4Gi")
        assert r.validate() == []

    def test_resource_profiles_exist(self):
        for profile in ["small", "medium", "large", "xlarge", "data_pipeline"]:
            assert profile in RESOURCE_PROFILES
            assert RESOURCE_PROFILES[profile].validate() == []


# ===== HpaConfig tests =====

class TestHpaConfig:
    def test_valid_hpa(self):
        hpa = HpaConfig(min_replicas=2, max_replicas=10, cpu_target_percent=70)
        assert hpa.validate() == []

    def test_min_replicas_zero_fails(self):
        hpa = HpaConfig(min_replicas=0, max_replicas=5)
        errors = hpa.validate()
        assert any("min_replicas" in e for e in errors)

    def test_max_less_than_min_fails(self):
        hpa = HpaConfig(min_replicas=5, max_replicas=2)
        errors = hpa.validate()
        assert any("max_replicas" in e for e in errors)

    def test_cpu_target_out_of_range_fails(self):
        hpa = HpaConfig(min_replicas=1, max_replicas=5, cpu_target_percent=110)
        errors = hpa.validate()
        assert any("cpu_target_percent" in e for e in errors)

    def test_memory_target_validation(self):
        hpa = HpaConfig(1, 5, 70, memory_target_percent=150)
        errors = hpa.validate()
        assert any("memory_target_percent" in e for e in errors)

    def test_valid_hpa_with_memory(self):
        hpa = HpaConfig(2, 10, 70, memory_target_percent=80)
        assert hpa.validate() == []


# ===== ServiceDeploymentSpec tests =====

class TestServiceDeploymentSpec:
    def _valid_spec(self, **kwargs):
        defaults = dict(
            name="my-service",
            namespace="ometria-prod",
            environment=Environment.PRODUCTION.value,
            workload_type=WorkloadType.API_SERVICE.value,
            image_repository="123456789.dkr.ecr.eu-west-1.amazonaws.com/my-service",
            image_tag="v1.2.3",
            replicas=2,
        )
        defaults.update(kwargs)
        return ServiceDeploymentSpec(**defaults)

    def test_valid_spec_passes(self):
        spec = self._valid_spec()
        assert spec.validate() == []

    def test_uppercase_name_fails(self):
        spec = self._valid_spec(name="MyService")
        errors = spec.validate()
        assert any("name" in e.lower() for e in errors)

    def test_invalid_environment_fails(self):
        spec = self._valid_spec(environment="prod")
        errors = spec.validate()
        assert any("nvironment" in e for e in errors)

    def test_invalid_workload_type_fails(self):
        spec = self._valid_spec(workload_type="undefined_type")
        errors = spec.validate()
        assert any("workload" in e.lower() for e in errors)

    def test_empty_image_repo_fails(self):
        spec = self._valid_spec(image_repository="")
        errors = spec.validate()
        assert any("image_repository" in e for e in errors)

    def test_zero_replicas_fails(self):
        spec = self._valid_spec(replicas=0)
        errors = spec.validate()
        assert any("replicas" in e for e in errors)

    def test_invalid_port_fails(self):
        spec = self._valid_spec(port=99999)
        errors = spec.validate()
        assert any("port" in e for e in errors)


# ===== HelmValuesGenerator tests =====

class TestHelmValuesGenerator:
    def setup_method(self):
        self.gen = HelmValuesGenerator()

    def _valid_spec(self):
        return ServiceDeploymentSpec(
            name="event-enricher",
            namespace="ometria-data",
            environment=Environment.PRODUCTION.value,
            workload_type=WorkloadType.DATA_PIPELINE.value,
            image_repository="123456789.dkr.ecr.eu-west-1.amazonaws.com/event-enricher",
            image_tag="v2.1.0",
            replicas=3,
            resources=RESOURCE_PROFILES["data_pipeline"],
            hpa=HpaConfig(min_replicas=3, max_replicas=20, cpu_target_percent=65),
            env_vars={"KAFKA_BROKERS": "broker1:9092,broker2:9092"},
        )

    def test_generates_values_dict(self):
        values = self.gen.generate(self._valid_spec())
        assert isinstance(values, dict)
        assert "image" in values
        assert "resources" in values

    def test_image_pull_policy_always_in_prod(self):
        values = self.gen.generate(self._valid_spec())
        assert values["image"]["pullPolicy"] == "Always"

    def test_image_pull_policy_if_not_present_in_dev(self):
        spec = self._valid_spec()
        spec.environment = Environment.DEVELOPMENT.value
        values = self.gen.generate(spec)
        assert values["image"]["pullPolicy"] == "IfNotPresent"

    def test_hpa_enabled_when_configured(self):
        values = self.gen.generate(self._valid_spec())
        assert values["autoscaling"]["enabled"] is True
        assert values["autoscaling"]["minReplicas"] == 3
        assert values["autoscaling"]["maxReplicas"] == 20

    def test_hpa_disabled_when_not_configured(self):
        spec = self._valid_spec()
        spec.hpa = None
        values = self.gen.generate(spec)
        assert values["autoscaling"]["enabled"] is False

    def test_env_vars_included(self):
        values = self.gen.generate(self._valid_spec())
        env_names = [e["name"] for e in values["env"]]
        assert "KAFKA_BROKERS" in env_names

    def test_labels_include_environment(self):
        values = self.gen.generate(self._valid_spec())
        assert values["labels"]["environment"] == "production"

    def test_resources_structure(self):
        values = self.gen.generate(self._valid_spec())
        r = values["resources"]
        assert "requests" in r
        assert "limits" in r

    def test_invalid_spec_raises_value_error(self):
        spec = self._valid_spec()
        spec.name = "InvalidName"
        with pytest.raises(ValueError):
            self.gen.generate(spec)

    def test_health_check_paths_present(self):
        values = self.gen.generate(self._valid_spec())
        assert "livenessProbe" in values
        assert "readinessProbe" in values


# ===== NamespaceProvisioner tests =====

class TestNamespaceProvisioner:
    def setup_method(self):
        self.provisioner = NamespaceProvisioner()

    def _make_spec(self, **kwargs):
        defaults = dict(
            name="ometria-data",
            environment=Environment.PRODUCTION.value,
            team="platform",
        )
        defaults.update(kwargs)
        return NamespaceProvisioner.NamespaceSpec(**defaults)

    def test_valid_spec_no_errors(self):
        spec = self._make_spec()
        assert self.provisioner.validate_namespace_spec(spec) == []

    def test_system_namespace_rejected(self):
        spec = self._make_spec(name="kube-system")
        errors = self.provisioner.validate_namespace_spec(spec)
        assert any("system" in e.lower() or "kube" in e.lower() for e in errors)

    def test_uppercase_namespace_rejected(self):
        spec = self._make_spec(name="OmetriaData")
        errors = self.provisioner.validate_namespace_spec(spec)
        assert len(errors) > 0

    def test_generates_namespace_manifest(self):
        spec = self._make_spec()
        result = self.provisioner.generate_namespace_manifest(spec)
        ns = result["namespace"]
        assert ns["apiVersion"] == "v1"
        assert ns["kind"] == "Namespace"
        assert ns["metadata"]["name"] == "ometria-data"

    def test_namespace_labels_include_team_env(self):
        spec = self._make_spec()
        result = self.provisioner.generate_namespace_manifest(spec)
        labels = result["namespace"]["metadata"]["labels"]
        assert labels["team"] == "platform"
        assert labels["environment"] == "production"

    def test_resource_quota_generated_when_specified(self):
        spec = self._make_spec(resource_quota={"pods": "50", "requests.cpu": "10"})
        result = self.provisioner.generate_namespace_manifest(spec)
        assert "resource_quota" in result
        assert result["resource_quota"]["kind"] == "ResourceQuota"

    def test_preview_namespace_detected(self):
        spec = self._make_spec(
            name="preview-pr-123",
            environment=Environment.PREVIEW.value,
            ttl_hours=24,
        )
        assert self.provisioner.is_preview_namespace(spec) is True

    def test_production_namespace_not_preview(self):
        spec = self._make_spec()
        assert self.provisioner.is_preview_namespace(spec) is False

    def test_invalid_environment_rejected(self):
        spec = self._make_spec(environment="prod")
        errors = self.provisioner.validate_namespace_spec(spec)
        assert len(errors) > 0


# ===== RbacPolicyGenerator tests =====

class TestRbacPolicyGenerator:
    def setup_method(self):
        self.gen = RbacPolicyGenerator()

    def test_generate_role(self):
        role = self.gen.generate_role(
            "service-team-role", "ometria-prod", self.gen.SERVICE_TEAM_RULES
        )
        assert role["kind"] == "Role"
        assert role["metadata"]["name"] == "service-team-role"
        assert len(role["rules"]) > 0

    def test_generate_rolebinding(self):
        subjects = [{"kind": "ServiceAccount", "name": "my-svc", "namespace": "default"}]
        rb = self.gen.generate_rolebinding(
            "service-binding", "ometria-prod", "service-team-role", subjects
        )
        assert rb["kind"] == "RoleBinding"
        assert rb["roleRef"]["name"] == "service-team-role"
        assert len(rb["subjects"]) == 1

    def test_validate_valid_rules(self):
        errors = self.gen.validate_rules(self.gen.READ_ONLY_RULES)
        assert errors == []

    def test_validate_rules_missing_verbs(self):
        bad_rules = [{"apiGroups": ["apps"], "resources": ["deployments"]}]
        errors = self.gen.validate_rules(bad_rules)
        assert any("verbs" in e for e in errors)

    def test_validate_rules_invalid_verb(self):
        bad_rules = [{"apiGroups": [""], "resources": ["pods"], "verbs": ["teleport"]}]
        errors = self.gen.validate_rules(bad_rules)
        assert any("teleport" in e for e in errors)

    def test_platform_team_rules_valid(self):
        errors = self.gen.validate_rules(self.gen.PLATFORM_TEAM_RULES)
        assert errors == []

    def test_service_team_rules_valid(self):
        errors = self.gen.validate_rules(self.gen.SERVICE_TEAM_RULES)
        assert errors == []

    def test_read_only_rules_valid(self):
        errors = self.gen.validate_rules(self.gen.READ_ONLY_RULES)
        assert errors == []
