"""
Tests for AWS infrastructure automation: Terraform validation, OPA tag policy,
EKS/MSK cluster configs, cost optimisation.
"""
import pytest
import sys
import os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from aws_infra.terraform_validator import (
    OPATagPolicy, EKSClusterConfig, MSKClusterConfig,
    TerraformStateConfig, CostOptimisationAnalyser,
    TerraformResource, AWSRegion, TerraformResourceType,
)


# ===== OPATagPolicy tests =====

class TestOPATagPolicy:
    def setup_method(self):
        self.policy = OPATagPolicy()

    def _valid_tags(self):
        return {
            "Environment": "production",
            "Team": "platform",
            "ManagedBy": "terraform",
            "Project": "ometria-platform",
        }

    def test_valid_tags_pass(self):
        errors = self.policy.validate_tags(self._valid_tags())
        assert errors == []

    def test_compliant_returns_true(self):
        assert self.policy.is_compliant(self._valid_tags()) is True

    def test_missing_required_tag(self):
        tags = self._valid_tags()
        del tags["Team"]
        errors = self.policy.validate_tags(tags)
        assert any("Team" in e for e in errors)

    def test_invalid_environment_value(self):
        tags = self._valid_tags()
        tags["Environment"] = "prod"
        errors = self.policy.validate_tags(tags)
        assert any("Environment" in e for e in errors)

    def test_invalid_managed_by(self):
        tags = self._valid_tags()
        tags["ManagedBy"] = "human"
        errors = self.policy.validate_tags(tags)
        assert any("ManagedBy" in e for e in errors)

    def test_empty_tags_fails(self):
        errors = self.policy.validate_tags({})
        assert len(errors) > 0

    def test_all_required_tags_listed(self):
        assert "Environment" in self.policy.REQUIRED_TAGS
        assert "Team" in self.policy.REQUIRED_TAGS
        assert "ManagedBy" in self.policy.REQUIRED_TAGS
        assert "Project" in self.policy.REQUIRED_TAGS

    def test_valid_environments(self):
        for env in ["development", "staging", "production", "preview"]:
            tags = self._valid_tags()
            tags["Environment"] = env
            assert self.policy.is_compliant(tags)

    def test_noncompliant_missing_multiple_tags(self):
        assert self.policy.is_compliant({}) is False


# ===== EKSClusterConfig tests =====

class TestEKSClusterConfig:
    def _valid_eks(self, **kwargs):
        defaults = dict(
            cluster_name="ometria-prod-eks",
            kubernetes_version="1.29",
            region=AWSRegion.EU_WEST_2.value,
            vpc_id="vpc-0a1b2c3d4e5f",
            subnet_ids=["subnet-aaa111", "subnet-bbb222", "subnet-ccc333"],
            endpoint_private_access=True,
            endpoint_public_access=False,
            tags={
                "Environment": "production",
                "Team": "platform",
                "ManagedBy": "terraform",
                "Project": "ometria-platform",
            },
        )
        defaults.update(kwargs)
        return EKSClusterConfig(**defaults)

    def test_valid_config_passes(self):
        eks = self._valid_eks()
        assert eks.validate() == []

    def test_invalid_cluster_name_fails(self):
        eks = self._valid_eks(cluster_name="123-invalid")
        errors = eks.validate()
        assert len(errors) > 0

    def test_unsupported_k8s_version_fails(self):
        eks = self._valid_eks(kubernetes_version="1.23")
        errors = eks.validate()
        assert any("version" in e.lower() or "K8s" in e for e in errors)

    def test_invalid_region_fails(self):
        eks = self._valid_eks(region="us-gov-west-1")
        errors = eks.validate()
        assert any("region" in e.lower() for e in errors)

    def test_invalid_vpc_id_fails(self):
        eks = self._valid_eks(vpc_id="not-a-vpc")
        errors = eks.validate()
        assert any("VPC" in e or "vpc" in e for e in errors)

    def test_single_subnet_fails(self):
        eks = self._valid_eks(subnet_ids=["subnet-only-one"])
        errors = eks.validate()
        assert any("subnet" in e.lower() or "2" in e for e in errors)

    def test_public_only_access_warns(self):
        eks = self._valid_eks(endpoint_public_access=True, endpoint_private_access=False)
        errors = eks.validate()
        assert len(errors) > 0

    def test_terraform_block_structure(self):
        eks = self._valid_eks()
        block = eks.generate_terraform_block()
        assert "resource" in block
        assert "aws_eks_cluster" in block["resource"]

    def test_supported_k8s_versions(self):
        for ver in ["1.27", "1.28", "1.29", "1.30", "1.31"]:
            eks = self._valid_eks(kubernetes_version=ver)
            assert eks.validate() == [], f"Version {ver} should be valid"


# ===== MSKClusterConfig tests =====

class TestMSKClusterConfig:
    def _valid_msk(self, **kwargs):
        defaults = dict(
            cluster_name="ometria-kafka",
            kafka_version="3.4.0",
            number_of_broker_nodes=6,
            broker_instance_type="kafka.m5.large",
            broker_volume_size_gb=1000,
            region=AWSRegion.EU_WEST_2.value,
            vpc_id="vpc-0a1b2c3d4e5f",
            subnet_ids=["subnet-aaa", "subnet-bbb", "subnet-ccc"],
        )
        defaults.update(kwargs)
        return MSKClusterConfig(**defaults)

    def test_valid_msk_passes(self):
        msk = self._valid_msk()
        assert msk.validate() == []

    def test_unsupported_kafka_version_fails(self):
        msk = self._valid_msk(kafka_version="2.0.0")
        errors = msk.validate()
        assert any("kafka" in e.lower() or "version" in e.lower() for e in errors)

    def test_invalid_instance_type_fails(self):
        msk = self._valid_msk(broker_instance_type="t2.micro")
        errors = msk.validate()
        assert len(errors) > 0

    def test_broker_count_not_divisible_by_subnets_fails(self):
        msk = self._valid_msk(number_of_broker_nodes=5, subnet_ids=["s1", "s2", "s3"])
        errors = msk.validate()
        assert any("divisible" in e or "subnet" in e.lower() for e in errors)

    def test_volume_too_large_fails(self):
        msk = self._valid_msk(broker_volume_size_gb=20000)
        errors = msk.validate()
        assert len(errors) > 0

    def test_volume_zero_fails(self):
        msk = self._valid_msk(broker_volume_size_gb=0)
        errors = msk.validate()
        assert len(errors) > 0


# ===== TerraformStateConfig tests =====

class TestTerraformStateConfig:
    def _valid_state(self, **kwargs):
        defaults = dict(
            bucket="ometria-terraform-state-prod",
            key="ometria/platform/terraform.tfstate",
            region=AWSRegion.EU_WEST_2.value,
            dynamodb_table="terraform-state-lock",
            encrypt=True,
        )
        defaults.update(kwargs)
        return TerraformStateConfig(**defaults)

    def test_valid_state_passes(self):
        state = self._valid_state()
        assert state.validate() == []

    def test_invalid_bucket_name_fails(self):
        state = self._valid_state(bucket="INVALID_BUCKET_NAME!")
        errors = state.validate()
        assert len(errors) > 0

    def test_empty_key_fails(self):
        state = self._valid_state(key="")
        errors = state.validate()
        assert len(errors) > 0

    def test_no_dynamodb_table_fails(self):
        state = self._valid_state(dynamodb_table="")
        errors = state.validate()
        assert any("DynamoDB" in e or "lock" in e.lower() for e in errors)

    def test_no_encryption_fails(self):
        state = self._valid_state(encrypt=False)
        errors = state.validate()
        assert any("encrypt" in e.lower() for e in errors)

    def test_backend_config_structure(self):
        state = self._valid_state()
        config = state.generate_backend_config()
        assert "terraform" in config
        assert "backend" in config["terraform"]
        backend = config["terraform"]["backend"]["s3"]
        assert backend["encrypt"] is True
        assert backend["dynamodb_table"] == "terraform-state-lock"


# ===== CostOptimisationAnalyser tests =====

class TestCostOptimisationAnalyser:
    def setup_method(self):
        self.analyser = CostOptimisationAnalyser()

    def _on_demand_node_group(self):
        return {
            "name": "general-workers",
            "instance_types": ["m5.large"],
            "capacity_type": "ON_DEMAND",
            "scaling_config": {"min_size": 3, "desired_size": 10, "max_size": 30},
        }

    def test_spot_opportunity_detected(self):
        recs = self.analyser.analyse_node_group(self._on_demand_node_group())
        types = [r["type"] for r in recs]
        assert "spot_opportunity" in types

    def test_spot_node_group_no_spot_recommendation(self):
        ng = self._on_demand_node_group()
        ng["capacity_type"] = "SPOT"
        recs = self.analyser.analyse_node_group(ng)
        types = [r["type"] for r in recs]
        assert "spot_opportunity" not in types

    def test_overprovisioned_min_size_detected(self):
        ng = self._on_demand_node_group()
        ng["scaling_config"] = {"min_size": 9, "desired_size": 10, "max_size": 30}
        recs = self.analyser.analyse_node_group(ng)
        types = [r["type"] for r in recs]
        assert "overprovisioned_min_size" in types

    def test_cost_estimate_on_demand(self):
        cost = self.analyser.estimate_monthly_cost("m5.large", 3, "ON_DEMAND")
        assert cost > 0
        expected = 0.096 * 3 * 730
        assert abs(cost - expected) < 1.0

    def test_cost_estimate_spot_is_cheaper(self):
        on_demand = self.analyser.estimate_monthly_cost("m5.large", 3, "ON_DEMAND")
        spot = self.analyser.estimate_monthly_cost("m5.large", 3, "SPOT")
        assert spot < on_demand

    def test_unknown_instance_type_uses_default(self):
        cost = self.analyser.estimate_monthly_cost("r6i.32xlarge", 1, "ON_DEMAND")
        assert cost > 0

    def test_spot_eligible_types_exist(self):
        assert "m5.large" in self.analyser.SPOT_ELIGIBLE_INSTANCE_TYPES
        assert "t3.medium" in self.analyser.SPOT_ELIGIBLE_INSTANCE_TYPES


# ===== TerraformResource tests =====

class TestTerraformResource:
    def test_valid_resource_name(self):
        r = TerraformResource(
            resource_type=TerraformResourceType.EKS_CLUSTER.value,
            resource_name="ometria_prod_eks",
            config={},
        )
        assert r.validate_name() == []

    def test_invalid_resource_name_uppercase(self):
        r = TerraformResource(
            resource_type=TerraformResourceType.S3_BUCKET.value,
            resource_name="OmetriaState",
            config={},
        )
        errors = r.validate_name()
        assert len(errors) > 0

    def test_resource_type_enum_values(self):
        assert TerraformResourceType.EKS_CLUSTER.value == "aws_eks_cluster"
        assert TerraformResourceType.MSK_CLUSTER.value == "aws_msk_cluster"
        assert TerraformResourceType.S3_BUCKET.value == "aws_s3_bucket"

    def test_aws_region_enum_values(self):
        assert AWSRegion.EU_WEST_2.value == "eu-west-2"
        assert AWSRegion.US_EAST_1.value == "us-east-1"
