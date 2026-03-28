"""
AWS infrastructure automation and Terraform module validation
for Ometria's platform engineering.
"""
import re
import json
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Any, Set
from enum import Enum


class AWSRegion(Enum):
    EU_WEST_1 = "eu-west-1"
    EU_WEST_2 = "eu-west-2"
    US_EAST_1 = "us-east-1"
    US_WEST_2 = "us-west-2"
    AP_SOUTHEAST_1 = "ap-southeast-1"


class TerraformResourceType(Enum):
    EKS_CLUSTER = "aws_eks_cluster"
    EKS_NODE_GROUP = "aws_eks_node_group"
    RDS_INSTANCE = "aws_db_instance"
    MSK_CLUSTER = "aws_msk_cluster"
    S3_BUCKET = "aws_s3_bucket"
    VPC = "aws_vpc"
    SUBNET = "aws_subnet"
    IAM_ROLE = "aws_iam_role"
    SECURITY_GROUP = "aws_security_group"
    ELASTICACHE = "aws_elasticache_cluster"


@dataclass
class TerraformResource:
    resource_type: str
    resource_name: str
    config: Dict[str, Any]
    tags: Dict[str, str] = field(default_factory=dict)

    def validate_name(self) -> List[str]:
        errors = []
        if not re.match(r"^[a-z_][a-z0-9_-]*$", self.resource_name):
            errors.append(f"Resource name '{self.resource_name}' must be snake_case")
        return errors


class OPATagPolicy:
    """OPA-style tag policy enforcement for AWS resources."""

    REQUIRED_TAGS = {"Environment", "Team", "ManagedBy", "Project"}
    VALID_ENVIRONMENTS = {"development", "staging", "production", "preview"}
    VALID_MANAGED_BY = {"terraform", "terraform-cloud", "manual"}

    def validate_tags(self, tags: Dict[str, str]) -> List[str]:
        violations = []
        missing = self.REQUIRED_TAGS - set(tags.keys())
        if missing:
            violations.append(f"Missing required tags: {sorted(missing)}")

        env_tag = tags.get("Environment", "")
        if env_tag and env_tag.lower() not in self.VALID_ENVIRONMENTS:
            violations.append(
                f"Invalid Environment tag '{env_tag}'. Must be one of: {self.VALID_ENVIRONMENTS}"
            )

        managed_by = tags.get("ManagedBy", "")
        if managed_by and managed_by.lower() not in self.VALID_MANAGED_BY:
            violations.append(
                f"Invalid ManagedBy tag '{managed_by}'. Must be one of: {self.VALID_MANAGED_BY}"
            )

        return violations

    def is_compliant(self, tags: Dict[str, str]) -> bool:
        return len(self.validate_tags(tags)) == 0


@dataclass
class EKSClusterConfig:
    cluster_name: str
    kubernetes_version: str
    region: str
    vpc_id: str
    subnet_ids: List[str]
    node_groups: List[Dict[str, Any]] = field(default_factory=list)
    enabled_cluster_log_types: List[str] = field(default_factory=list)
    endpoint_private_access: bool = True
    endpoint_public_access: bool = False
    tags: Dict[str, str] = field(default_factory=dict)

    SUPPORTED_K8S_VERSIONS = {"1.27", "1.28", "1.29", "1.30", "1.31"}

    def validate(self) -> List[str]:
        errors = []
        if not re.match(r"^[a-zA-Z][a-zA-Z0-9-]*$", self.cluster_name):
            errors.append(f"Cluster name '{self.cluster_name}' is invalid")
        if self.kubernetes_version not in self.SUPPORTED_K8S_VERSIONS:
            errors.append(
                f"K8s version '{self.kubernetes_version}' not supported. "
                f"Supported: {sorted(self.SUPPORTED_K8S_VERSIONS)}"
            )
        if self.region not in [r.value for r in AWSRegion]:
            errors.append(f"Region '{self.region}' is not a supported region")
        if not self.vpc_id.startswith("vpc-"):
            errors.append(f"VPC ID '{self.vpc_id}' format is invalid")
        if len(self.subnet_ids) < 2:
            errors.append("EKS requires at least 2 subnets in different AZs")
        for subnet in self.subnet_ids:
            if not subnet.startswith("subnet-"):
                errors.append(f"Subnet ID '{subnet}' format is invalid")
        if self.endpoint_public_access and not self.endpoint_private_access:
            errors.append("Enabling public access without private access is not recommended")
        return errors

    def generate_terraform_block(self) -> Dict[str, Any]:
        return {
            "resource": {
                "aws_eks_cluster": {
                    self.cluster_name: {
                        "name": self.cluster_name,
                        "version": self.kubernetes_version,
                        "role_arn": "${aws_iam_role.eks_cluster.arn}",
                        "vpc_config": {
                            "subnet_ids": self.subnet_ids,
                            "endpoint_private_access": self.endpoint_private_access,
                            "endpoint_public_access": self.endpoint_public_access,
                        },
                        "enabled_cluster_log_types": self.enabled_cluster_log_types,
                        "tags": self.tags,
                    }
                }
            }
        }


@dataclass
class MSKClusterConfig:
    cluster_name: str
    kafka_version: str
    number_of_broker_nodes: int
    broker_instance_type: str
    broker_volume_size_gb: int
    region: str
    vpc_id: str
    subnet_ids: List[str]
    tags: Dict[str, str] = field(default_factory=dict)

    SUPPORTED_KAFKA_VERSIONS = {"2.8.1", "3.2.0", "3.3.1", "3.4.0", "3.5.1"}
    VALID_INSTANCE_TYPES = {
        "kafka.t3.small", "kafka.m5.large", "kafka.m5.xlarge",
        "kafka.m5.2xlarge", "kafka.m5.4xlarge"
    }

    def validate(self) -> List[str]:
        errors = []
        if self.kafka_version not in self.SUPPORTED_KAFKA_VERSIONS:
            errors.append(f"Kafka version '{self.kafka_version}' not supported")
        if self.broker_instance_type not in self.VALID_INSTANCE_TYPES:
            errors.append(f"Instance type '{self.broker_instance_type}' not valid for MSK")
        if self.number_of_broker_nodes % len(self.subnet_ids) != 0:
            errors.append(
                f"Broker count {self.number_of_broker_nodes} must be divisible by "
                f"subnet count {len(self.subnet_ids)} for even AZ distribution"
            )
        if self.broker_volume_size_gb < 1 or self.broker_volume_size_gb > 16384:
            errors.append(f"Broker volume size must be 1-16384 GB")
        return errors


class TerraformStateConfig:
    """Terraform remote state configuration for S3 backend."""

    def __init__(self, bucket: str, key: str, region: str,
                 dynamodb_table: str, encrypt: bool = True):
        self.bucket = bucket
        self.key = key
        self.region = region
        self.dynamodb_table = dynamodb_table
        self.encrypt = encrypt

    def validate(self) -> List[str]:
        errors = []
        if not re.match(r"^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$", self.bucket):
            errors.append(f"S3 bucket name '{self.bucket}' is invalid")
        if not self.key or ".." in self.key:
            errors.append(f"State key '{self.key}' is invalid")
        if not self.dynamodb_table:
            errors.append("DynamoDB table for state locking is required")
        if not self.encrypt:
            errors.append("State encryption must be enabled for production")
        return errors

    def generate_backend_config(self) -> Dict[str, Any]:
        return {
            "terraform": {
                "backend": {
                    "s3": {
                        "bucket": self.bucket,
                        "key": self.key,
                        "region": self.region,
                        "dynamodb_table": self.dynamodb_table,
                        "encrypt": self.encrypt,
                    }
                }
            }
        }


class CostOptimisationAnalyser:
    """Analyses AWS infrastructure configurations for cost optimisation opportunities."""

    SPOT_ELIGIBLE_INSTANCE_TYPES = {
        "t3.medium", "t3.large", "m5.large", "m5.xlarge", "m5.2xlarge",
        "c5.large", "c5.xlarge", "r5.large"
    }

    OVERSIZED_THRESHOLD_CPU_PERCENT = 20
    OVERSIZED_THRESHOLD_MEM_PERCENT = 20

    def analyse_node_group(self, node_group: Dict[str, Any]) -> List[Dict[str, Any]]:
        recommendations = []
        instance_type = node_group.get("instance_types", [""])[0]
        capacity_type = node_group.get("capacity_type", "ON_DEMAND")

        if capacity_type == "ON_DEMAND" and instance_type in self.SPOT_ELIGIBLE_INSTANCE_TYPES:
            recommendations.append({
                "type": "spot_opportunity",
                "resource": node_group.get("name", "unknown"),
                "message": f"Node group '{node_group.get('name')}' could use SPOT instances for up to 70% cost saving",
                "potential_saving_percent": 70,
            })

        desired = node_group.get("scaling_config", {}).get("desired_size", 0)
        min_size = node_group.get("scaling_config", {}).get("min_size", 0)
        if desired > 0 and min_size > desired * 0.8:
            recommendations.append({
                "type": "overprovisioned_min_size",
                "resource": node_group.get("name", "unknown"),
                "message": f"min_size ({min_size}) is close to desired ({desired}), limiting scale-down savings",
                "potential_saving_percent": 15,
            })

        return recommendations

    def estimate_monthly_cost(self, instance_type: str, count: int,
                               capacity_type: str = "ON_DEMAND") -> float:
        hourly_rates = {
            "t3.medium": 0.042, "t3.large": 0.083,
            "m5.large": 0.096, "m5.xlarge": 0.192, "m5.2xlarge": 0.384,
            "c5.large": 0.085, "c5.xlarge": 0.17,
            "r5.large": 0.126,
        }
        spot_discount = 0.7
        base_hourly = hourly_rates.get(instance_type, 0.10)
        if capacity_type.upper() == "SPOT":
            base_hourly *= (1 - spot_discount)
        return round(base_hourly * count * 730, 2)
