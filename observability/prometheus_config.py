"""
Prometheus and Grafana observability configuration for Ometria's platform.
Manages alert rules, SLO definitions, and dashboard provisioning for
data-intensive retail SaaS workloads.
"""
import re
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Any
from enum import Enum


class AlertSeverity(Enum):
    PAGE = "page"
    CRITICAL = "critical"
    WARNING = "warning"
    INFO = "info"


class SLOType(Enum):
    AVAILABILITY = "availability"
    LATENCY = "latency"
    THROUGHPUT = "throughput"
    ERROR_RATE = "error_rate"


@dataclass
class PrometheusAlertRule:
    name: str
    expr: str
    duration: str
    severity: str
    summary: str
    description: str
    labels: Dict[str, str] = field(default_factory=dict)
    annotations: Dict[str, str] = field(default_factory=dict)

    DURATION_PATTERN = re.compile(r"^\d+[smhd]$")

    def validate(self) -> List[str]:
        errors = []
        if not self.name or not re.match(r"^[a-zA-Z_][a-zA-Z0-9_]*$", self.name):
            errors.append(f"Alert name '{self.name}' must be valid Prometheus metric name format")
        if not self.expr.strip():
            errors.append("Alert expression cannot be empty")
        if not self.DURATION_PATTERN.match(self.duration):
            errors.append(f"Duration '{self.duration}' must be in format like '5m', '1h', '30s'")
        if self.severity not in [s.value for s in AlertSeverity]:
            errors.append(f"Severity '{self.severity}' is not valid")
        if not self.summary:
            errors.append("Alert summary is required")
        return errors

    def to_dict(self) -> Dict[str, Any]:
        return {
            "alert": self.name,
            "expr": self.expr,
            "for": self.duration,
            "labels": {"severity": self.severity, **self.labels},
            "annotations": {
                "summary": self.summary,
                "description": self.description,
                **self.annotations,
            },
        }


class OmetriaAlertRules:
    """Pre-built Prometheus alert rules for Ometria's platform."""

    @staticmethod
    def kafka_consumer_lag_critical() -> PrometheusAlertRule:
        return PrometheusAlertRule(
            name="KafkaConsumerLagCritical",
            expr="kafka_consumer_group_lag{topic=~'retail\\.events\\..*'} > 10000",
            duration="5m",
            severity=AlertSeverity.CRITICAL.value,
            summary="Kafka consumer lag is critically high",
            description="Consumer group {{ $labels.consumergroup }} on topic {{ $labels.topic }} "
                        "has lag {{ $value }} which exceeds critical threshold of 10000.",
            labels={"team": "platform", "service": "kafka"},
        )

    @staticmethod
    def kafka_consumer_lag_warning() -> PrometheusAlertRule:
        return PrometheusAlertRule(
            name="KafkaConsumerLagWarning",
            expr="kafka_consumer_group_lag{topic=~'retail\\.events\\..*'} > 1000",
            duration="10m",
            severity=AlertSeverity.WARNING.value,
            summary="Kafka consumer lag is elevated",
            description="Consumer group {{ $labels.consumergroup }} on topic {{ $labels.topic }} "
                        "has lag {{ $value }}. Real-time personalisation may be degraded.",
            labels={"team": "platform", "service": "kafka"},
        )

    @staticmethod
    def pod_crash_looping() -> PrometheusAlertRule:
        return PrometheusAlertRule(
            name="PodCrashLooping",
            expr="increase(kube_pod_container_status_restarts_total[15m]) > 3",
            duration="5m",
            severity=AlertSeverity.CRITICAL.value,
            summary="Pod is crash looping",
            description="Pod {{ $labels.namespace }}/{{ $labels.pod }} container {{ $labels.container }} "
                        "has restarted {{ $value }} times in the last 15 minutes.",
            labels={"team": "platform"},
        )

    @staticmethod
    def high_error_rate() -> PrometheusAlertRule:
        return PrometheusAlertRule(
            name="HighErrorRate",
            expr='sum(rate(http_requests_total{status=~"5.."}[5m])) by (service) '
                 '/ sum(rate(http_requests_total[5m])) by (service) > 0.05',
            duration="5m",
            severity=AlertSeverity.CRITICAL.value,
            summary="Service error rate exceeds SLO",
            description="Service {{ $labels.service }} has error rate {{ $value | humanizePercentage }} "
                        "which exceeds the 5% SLO threshold.",
            labels={"team": "platform"},
        )

    @staticmethod
    def rds_connection_exhaustion() -> PrometheusAlertRule:
        return PrometheusAlertRule(
            name="RDSConnectionNearExhaustion",
            expr="aws_rds_database_connections_average / aws_rds_database_connections_maximum > 0.8",
            duration="5m",
            severity=AlertSeverity.WARNING.value,
            summary="RDS connections approaching maximum",
            description="RDS instance {{ $labels.dbinstanceidentifier }} is using "
                        "{{ $value | humanizePercentage }} of maximum connections.",
            labels={"team": "platform", "service": "rds"},
        )

    @staticmethod
    def node_memory_pressure() -> PrometheusAlertRule:
        return PrometheusAlertRule(
            name="NodeMemoryPressure",
            expr="(node_memory_MemTotal_bytes - node_memory_MemAvailable_bytes) "
                 "/ node_memory_MemTotal_bytes > 0.9",
            duration="10m",
            severity=AlertSeverity.WARNING.value,
            summary="Node memory utilisation is high",
            description="Node {{ $labels.instance }} has memory utilisation of "
                        "{{ $value | humanizePercentage }}.",
            labels={"team": "platform"},
        )

    @classmethod
    def get_all_rules(cls) -> List[PrometheusAlertRule]:
        return [
            cls.kafka_consumer_lag_critical(),
            cls.kafka_consumer_lag_warning(),
            cls.pod_crash_looping(),
            cls.high_error_rate(),
            cls.rds_connection_exhaustion(),
            cls.node_memory_pressure(),
        ]


@dataclass
class SLODefinition:
    name: str
    service: str
    slo_type: str
    target: float
    window_days: int
    good_query: str
    total_query: str
    description: str = ""

    def validate(self) -> List[str]:
        errors = []
        if not (0 < self.target < 1):
            errors.append(f"SLO target {self.target} must be between 0 and 1 exclusive")
        if self.slo_type not in [s.value for s in SLOType]:
            errors.append(f"SLO type '{self.slo_type}' is not valid")
        if self.window_days not in (7, 14, 28, 30):
            errors.append(f"Window must be 7, 14, 28, or 30 days")
        if not self.good_query.strip():
            errors.append("good_query is required")
        if not self.total_query.strip():
            errors.append("total_query is required")
        return errors

    @property
    def error_budget_minutes(self) -> float:
        return self.window_days * 24 * 60 * (1 - self.target)

    @property
    def compliance_ratio_expr(self) -> str:
        return f"({self.good_query}) / ({self.total_query})"


class OmetriaSLOs:
    """Standard SLO definitions for Ometria's platform services."""

    @staticmethod
    def event_ingestion_availability() -> SLODefinition:
        return SLODefinition(
            name="event_ingestion_availability",
            service="event-ingestion",
            slo_type=SLOType.AVAILABILITY.value,
            target=0.999,
            window_days=28,
            good_query='sum(rate(http_requests_total{service="event-ingestion",status!~"5.."}[5m]))',
            total_query='sum(rate(http_requests_total{service="event-ingestion"}[5m]))',
            description="99.9% of retail events must be ingested successfully",
        )

    @staticmethod
    def campaign_trigger_latency() -> SLODefinition:
        return SLODefinition(
            name="campaign_trigger_latency",
            service="campaign-trigger",
            slo_type=SLOType.LATENCY.value,
            target=0.95,
            window_days=28,
            good_query='sum(rate(http_request_duration_seconds_bucket{service="campaign-trigger",le="2"}[5m]))',
            total_query='sum(rate(http_request_duration_seconds_count{service="campaign-trigger"}[5m]))',
            description="95% of campaign triggers must complete within 2 seconds",
        )

    @staticmethod
    def data_pipeline_throughput() -> SLODefinition:
        return SLODefinition(
            name="data_pipeline_throughput",
            service="data-pipeline",
            slo_type=SLOType.THROUGHPUT.value,
            target=0.99,
            window_days=7,
            good_query="sum(rate(pipeline_events_processed_total[5m])) > 1000",
            total_query="sum(rate(pipeline_events_received_total[5m]))",
            description="99% of data pipeline capacity must be maintained above 1000 events/sec",
        )

    @classmethod
    def get_all_slos(cls) -> List[SLODefinition]:
        return [
            cls.event_ingestion_availability(),
            cls.campaign_trigger_latency(),
            cls.data_pipeline_throughput(),
        ]


class GrafanaDashboardConfig:
    """Grafana dashboard configuration generator."""

    def __init__(self, title: str, uid: str, description: str = ""):
        self.title = title
        self.uid = uid
        self.description = description
        self.panels: List[Dict[str, Any]] = []
        self._panel_id = 1

    def add_stat_panel(self, title: str, expr: str, unit: str = "short",
                       thresholds: Optional[List[Dict]] = None) -> "GrafanaDashboardConfig":
        panel: Dict[str, Any] = {
            "id": self._panel_id,
            "type": "stat",
            "title": title,
            "targets": [{"expr": expr, "legendFormat": "{{instance}}"}],
            "fieldConfig": {"defaults": {"unit": unit}},
        }
        if thresholds:
            panel["fieldConfig"]["defaults"]["thresholds"] = {"steps": thresholds}
        self.panels.append(panel)
        self._panel_id += 1
        return self

    def add_timeseries_panel(self, title: str, exprs: List[Dict[str, str]],
                              unit: str = "short") -> "GrafanaDashboardConfig":
        self.panels.append({
            "id": self._panel_id,
            "type": "timeseries",
            "title": title,
            "targets": [
                {"expr": e["expr"], "legendFormat": e.get("legend", "{{instance}}")}
                for e in exprs
            ],
            "fieldConfig": {"defaults": {"unit": unit}},
        })
        self._panel_id += 1
        return self

    def to_dict(self) -> Dict[str, Any]:
        return {
            "title": self.title,
            "uid": self.uid,
            "description": self.description,
            "schemaVersion": 38,
            "version": 1,
            "panels": self.panels,
            "time": {"from": "now-1h", "to": "now"},
            "refresh": "30s",
        }

    def validate(self) -> List[str]:
        errors = []
        if not self.title:
            errors.append("Dashboard title is required")
        if not re.match(r"^[a-z0-9-_]{4,40}$", self.uid):
            errors.append(f"Dashboard UID '{self.uid}' must be 4-40 chars, lowercase alphanumeric/hyphen/underscore")
        if not self.panels:
            errors.append("Dashboard must have at least one panel")
        return errors


def build_ometria_kafka_dashboard() -> GrafanaDashboardConfig:
    """Build the Ometria Kafka consumer lag dashboard."""
    dash = GrafanaDashboardConfig(
        title="Ometria Kafka Consumer Lag",
        uid="ometria-kafka-lag",
        description="Consumer group lag monitoring for retail event pipelines",
    )
    dash.add_stat_panel(
        title="Total Consumer Lag",
        expr="sum(kafka_consumer_group_lag{topic=~'retail\\.events\\..*'})",
        unit="short",
        thresholds=[
            {"value": 0, "color": "green"},
            {"value": 1000, "color": "yellow"},
            {"value": 10000, "color": "red"},
        ],
    )
    dash.add_timeseries_panel(
        title="Lag by Consumer Group",
        exprs=[
            {"expr": "kafka_consumer_group_lag{topic=~'retail\\.events\\..*'}",
             "legend": "{{consumergroup}} - {{topic}}"},
        ],
        unit="short",
    )
    dash.add_timeseries_panel(
        title="Event Ingestion Rate",
        exprs=[
            {"expr": "sum(rate(kafka_topic_messages_in_total[5m])) by (topic)",
             "legend": "{{topic}}"},
        ],
        unit="reqps",
    )
    return dash
