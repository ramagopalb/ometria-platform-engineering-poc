"""
Kafka consumer lag monitoring for Ometria-style data pipelines.
Tracks consumer group lag, calculates SLO compliance, and triggers alerts.
"""
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple
from datetime import datetime, timezone
from enum import Enum


class LagSeverity(Enum):
    OK = "ok"
    WARNING = "warning"
    CRITICAL = "critical"


@dataclass
class TopicPartitionLag:
    topic: str
    partition: int
    consumer_group: str
    current_offset: int
    log_end_offset: int
    lag: int
    last_consumed_timestamp: Optional[str] = None

    @property
    def lag_ratio(self) -> float:
        if self.log_end_offset == 0:
            return 0.0
        return self.lag / self.log_end_offset

    def severity(self, warning_threshold: int = 1000, critical_threshold: int = 10000) -> LagSeverity:
        if self.lag >= critical_threshold:
            return LagSeverity.CRITICAL
        if self.lag >= warning_threshold:
            return LagSeverity.WARNING
        return LagSeverity.OK


@dataclass
class ConsumerGroupStats:
    group_id: str
    topic: str
    total_lag: int
    partition_count: int
    partitions: List[TopicPartitionLag] = field(default_factory=list)
    sampled_at: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())

    @property
    def average_lag_per_partition(self) -> float:
        if not self.partitions:
            return 0.0
        return self.total_lag / len(self.partitions)

    @property
    def max_partition_lag(self) -> int:
        if not self.partitions:
            return 0
        return max(p.lag for p in self.partitions)

    @property
    def lagging_partitions(self) -> List[TopicPartitionLag]:
        return [p for p in self.partitions if p.lag > 0]

    def overall_severity(self, warning_threshold: int = 1000, critical_threshold: int = 10000) -> LagSeverity:
        severities = [p.severity(warning_threshold, critical_threshold) for p in self.partitions]
        if LagSeverity.CRITICAL in severities:
            return LagSeverity.CRITICAL
        if LagSeverity.WARNING in severities:
            return LagSeverity.WARNING
        return LagSeverity.OK


class ConsumerLagSLO:
    """SLO definitions and compliance checking for Kafka consumer lag."""

    # SLO: 99% of time, consumer lag must be below threshold
    SLO_TARGET = 0.99
    WARNING_LAG_THRESHOLD = 1_000
    CRITICAL_LAG_THRESHOLD = 10_000
    MAX_LAG_FOR_REAL_TIME = 500  # For real-time marketing pipelines

    def __init__(self):
        self.breach_history: List[Dict] = []
        self.total_samples = 0
        self.breach_samples = 0

    def record_sample(self, stats: ConsumerGroupStats) -> bool:
        """Record a lag sample and return True if SLO is breached."""
        self.total_samples += 1
        severity = stats.overall_severity(
            self.WARNING_LAG_THRESHOLD,
            self.CRITICAL_LAG_THRESHOLD
        )
        is_breach = severity == LagSeverity.CRITICAL
        if is_breach:
            self.breach_samples += 1
            self.breach_history.append({
                "group_id": stats.group_id,
                "topic": stats.topic,
                "total_lag": stats.total_lag,
                "max_partition_lag": stats.max_partition_lag,
                "sampled_at": stats.sampled_at,
            })
        return is_breach

    @property
    def current_compliance(self) -> float:
        if self.total_samples == 0:
            return 1.0
        return 1.0 - (self.breach_samples / self.total_samples)

    @property
    def is_slo_met(self) -> bool:
        return self.current_compliance >= self.SLO_TARGET

    @property
    def error_budget_remaining(self) -> float:
        """Fraction of error budget remaining (1.0 = full, 0.0 = exhausted)."""
        allowed_breach_rate = 1.0 - self.SLO_TARGET
        actual_breach_rate = self.breach_samples / max(self.total_samples, 1)
        if allowed_breach_rate == 0:
            return 0.0
        return max(0.0, 1.0 - (actual_breach_rate / allowed_breach_rate))

    def get_summary(self) -> Dict:
        return {
            "slo_target": self.SLO_TARGET,
            "current_compliance": round(self.current_compliance, 4),
            "is_slo_met": self.is_slo_met,
            "error_budget_remaining": round(self.error_budget_remaining, 4),
            "total_samples": self.total_samples,
            "breach_samples": self.breach_samples,
            "recent_breaches": self.breach_history[-5:],
        }


class LagAlertRule:
    """Alert rule for consumer lag monitoring."""

    def __init__(self, name: str, group_id: str, topic: str,
                 warning_threshold: int, critical_threshold: int,
                 description: str = ""):
        self.name = name
        self.group_id = group_id
        self.topic = topic
        self.warning_threshold = warning_threshold
        self.critical_threshold = critical_threshold
        self.description = description
        self.alert_count = 0
        self.last_fired: Optional[str] = None

    def evaluate(self, stats: ConsumerGroupStats) -> Optional[Dict]:
        if stats.group_id != self.group_id or stats.topic != self.topic:
            return None
        severity = stats.overall_severity(self.warning_threshold, self.critical_threshold)
        if severity == LagSeverity.OK:
            return None
        self.alert_count += 1
        self.last_fired = datetime.now(timezone.utc).isoformat()
        return {
            "rule_name": self.name,
            "severity": severity.value,
            "group_id": self.group_id,
            "topic": self.topic,
            "total_lag": stats.total_lag,
            "max_partition_lag": stats.max_partition_lag,
            "description": self.description,
            "fired_at": self.last_fired,
        }


class ConsumerLagMonitor:
    """Main consumer lag monitoring system."""

    OMETRIA_CONSUMER_GROUPS = [
        "ometria-event-enricher",
        "ometria-customer-profile-builder",
        "ometria-campaign-trigger",
        "ometria-data-warehouse-sink",
        "ometria-real-time-segmentation",
    ]

    def __init__(self):
        self.slo_trackers: Dict[str, ConsumerLagSLO] = {}
        self.alert_rules: List[LagAlertRule] = []
        self.snapshots: List[ConsumerGroupStats] = []
        self._setup_default_rules()

    def _setup_default_rules(self):
        for group in self.OMETRIA_CONSUMER_GROUPS:
            self.slo_trackers[group] = ConsumerLagSLO()

        self.alert_rules = [
            LagAlertRule(
                name="retail_events_lag_critical",
                group_id="ometria-event-enricher",
                topic="retail.events.raw",
                warning_threshold=1000,
                critical_threshold=10000,
                description="Retail event enricher is falling behind — customer profiles may be stale"
            ),
            LagAlertRule(
                name="campaign_trigger_lag_warning",
                group_id="ometria-campaign-trigger",
                topic="retail.events.orders",
                warning_threshold=500,
                critical_threshold=5000,
                description="Campaign trigger lag detected — real-time personalisation may be delayed"
            ),
        ]

    def ingest_snapshot(self, stats: ConsumerGroupStats) -> List[Dict]:
        self.snapshots.append(stats)
        alerts = []

        if stats.group_id in self.slo_trackers:
            self.slo_trackers[stats.group_id].record_sample(stats)

        for rule in self.alert_rules:
            alert = rule.evaluate(stats)
            if alert:
                alerts.append(alert)

        return alerts

    def get_group_slo_summary(self, group_id: str) -> Optional[Dict]:
        if group_id not in self.slo_trackers:
            return None
        return self.slo_trackers[group_id].get_summary()

    def simulate_lag_snapshot(self, group_id: str, topic: str,
                               partition_count: int = 12,
                               base_lag: int = 0) -> ConsumerGroupStats:
        """Simulate a consumer lag snapshot for testing."""
        partitions = []
        total_lag = 0
        for i in range(partition_count):
            lag = max(0, base_lag + (i * 10) + (hash(f"{group_id}{topic}{i}") % 100))
            log_end = 100000 + i * 1000
            offset = log_end - lag
            partitions.append(TopicPartitionLag(
                topic=topic,
                partition=i,
                consumer_group=group_id,
                current_offset=offset,
                log_end_offset=log_end,
                lag=lag,
            ))
            total_lag += lag

        return ConsumerGroupStats(
            group_id=group_id,
            topic=topic,
            total_lag=total_lag,
            partition_count=partition_count,
            partitions=partitions,
        )
