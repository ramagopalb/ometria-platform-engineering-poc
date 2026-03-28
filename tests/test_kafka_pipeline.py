"""
Tests for Kafka pipeline event producer and consumer lag monitoring.
"""
import pytest
import json
from datetime import datetime, timezone

import sys
import os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from kafka_pipeline.event_producer import (
    RetailEvent, RetailEventFactory, EventType,
    KafkaTopicConfig, EventBatchProcessor,
)
from kafka_pipeline.consumer_lag_monitor import (
    TopicPartitionLag, ConsumerGroupStats, LagSeverity,
    ConsumerLagSLO, LagAlertRule, ConsumerLagMonitor,
)


# ===== RetailEvent tests =====

class TestRetailEvent:
    def test_event_creation(self):
        event = RetailEvent(
            event_id="evt-001",
            event_type=EventType.PAGE_VIEW.value,
            customer_id="cust-001",
            store_id="store_uk_001",
            timestamp=datetime.now(timezone.utc).isoformat(),
        )
        assert event.event_id == "evt-001"
        assert event.event_type == "page_view"
        assert event.schema_version == "1.0"

    def test_event_to_json(self):
        event = RetailEvent(
            event_id="evt-001",
            event_type=EventType.ORDER_PLACED.value,
            customer_id="cust-001",
            store_id="store_uk_001",
            timestamp="2025-01-01T00:00:00+00:00",
        )
        data = json.loads(event.to_json())
        assert data["event_id"] == "evt-001"
        assert data["event_type"] == "order_placed"

    def test_event_to_dict(self):
        event = RetailEvent(
            event_id="evt-001",
            event_type=EventType.EMAIL_CLICK.value,
            customer_id="cust-002",
            store_id="store_uk_002",
            timestamp="2025-01-01T00:00:00+00:00",
        )
        d = event.to_dict()
        assert isinstance(d, dict)
        assert "event_id" in d
        assert "payload" in d

    def test_event_from_dict_roundtrip(self):
        original = RetailEvent(
            event_id="evt-001",
            event_type=EventType.ADD_TO_CART.value,
            customer_id="cust-001",
            store_id="store_uk_001",
            timestamp="2025-01-01T00:00:00+00:00",
            payload={"product_id": "prod_0001"},
        )
        restored = RetailEvent.from_dict(original.to_dict())
        assert restored.event_id == original.event_id
        assert restored.payload == original.payload

    def test_event_default_payload_is_empty_dict(self):
        event = RetailEvent(
            event_id="e1", event_type="page_view",
            customer_id="c1", store_id="s1",
            timestamp="2025-01-01T00:00:00+00:00"
        )
        assert event.payload == {}


# ===== RetailEventFactory tests =====

class TestRetailEventFactory:
    def test_page_view_factory(self):
        event = RetailEventFactory.page_view()
        assert event.event_type == EventType.PAGE_VIEW.value
        assert "page_url" in event.payload
        assert "session_id" in event.payload
        assert "device_type" in event.payload

    def test_order_placed_factory(self):
        event = RetailEventFactory.order_placed()
        assert event.event_type == EventType.ORDER_PLACED.value
        assert "order_id" in event.payload
        assert "items" in event.payload
        assert event.payload["total_value"] > 0
        assert event.payload["currency"] == "GBP"

    def test_add_to_cart_factory(self):
        event = RetailEventFactory.add_to_cart()
        assert event.event_type == EventType.ADD_TO_CART.value
        assert "product_id" in event.payload
        assert "cart_id" in event.payload

    def test_email_click_factory(self):
        event = RetailEventFactory.email_click()
        assert event.event_type == EventType.EMAIL_CLICK.value
        assert "campaign_id" in event.payload
        assert "link_url" in event.payload

    def test_factory_with_fixed_customer_id(self):
        cid = "fixed-customer-123"
        event = RetailEventFactory.page_view(customer_id=cid)
        assert event.customer_id == cid

    def test_generate_batch_count(self):
        batch = RetailEventFactory.generate_batch(50)
        assert len(batch) == 50

    def test_generate_batch_all_retail_events(self):
        batch = RetailEventFactory.generate_batch(20)
        for event in batch:
            assert isinstance(event, RetailEvent)
            assert event.event_id
            assert event.event_type

    def test_generate_batch_contains_multiple_event_types(self):
        batch = RetailEventFactory.generate_batch(100)
        event_types = {e.event_type for e in batch}
        assert len(event_types) > 1


# ===== KafkaTopicConfig tests =====

class TestKafkaTopicConfig:
    def test_order_events_routing(self):
        event = RetailEventFactory.order_placed()
        topic = KafkaTopicConfig.get_topic_for_event(event)
        assert topic == KafkaTopicConfig.ORDER_EVENTS_TOPIC

    def test_email_events_routing(self):
        event = RetailEventFactory.email_click()
        topic = KafkaTopicConfig.get_topic_for_event(event)
        assert topic == KafkaTopicConfig.MARKETING_EVENTS_TOPIC

    def test_page_view_routes_to_raw(self):
        event = RetailEventFactory.page_view()
        topic = KafkaTopicConfig.get_topic_for_event(event)
        assert topic == KafkaTopicConfig.RETAIL_EVENTS_TOPIC

    def test_add_to_cart_routes_to_raw(self):
        event = RetailEventFactory.add_to_cart()
        topic = KafkaTopicConfig.get_topic_for_event(event)
        assert topic == KafkaTopicConfig.RETAIL_EVENTS_TOPIC

    def test_partition_key_is_customer_id(self):
        event = RetailEventFactory.page_view(customer_id="cust-xyz")
        key = KafkaTopicConfig.get_partition_key(event)
        assert key == "cust-xyz"

    def test_retention_ms_is_7_days(self):
        assert KafkaTopicConfig.DEFAULT_RETENTION_MS == 7 * 24 * 60 * 60 * 1000


# ===== EventBatchProcessor tests =====

class TestEventBatchProcessor:
    def setup_method(self):
        self.processor = EventBatchProcessor(batch_size=10)

    def test_process_valid_batch(self):
        events = RetailEventFactory.generate_batch(10)
        result = self.processor.process_batch(events)
        assert result["processed"] == 10
        assert result["failed"] == 0

    def test_invalid_event_goes_to_failed(self):
        bad_event = RetailEvent(
            event_id="",
            event_type="",
            customer_id="",
            store_id="",
            timestamp="",
        )
        result = self.processor.process_batch([bad_event])
        assert result["failed"] == 1
        assert result["processed"] == 0

    def test_routing_distributes_to_topics(self):
        events = (
            [RetailEventFactory.order_placed() for _ in range(3)] +
            [RetailEventFactory.email_click() for _ in range(2)] +
            [RetailEventFactory.page_view() for _ in range(5)]
        )
        result = self.processor.process_batch(events)
        assert result["processed"] == 10
        routed = result["routed_topics"]
        assert KafkaTopicConfig.ORDER_EVENTS_TOPIC in routed
        assert KafkaTopicConfig.RETAIL_EVENTS_TOPIC in routed

    def test_cumulative_processed_count(self):
        batch1 = RetailEventFactory.generate_batch(5)
        batch2 = RetailEventFactory.generate_batch(5)
        self.processor.process_batch(batch1)
        result = self.processor.process_batch(batch2)
        assert result["total_processed"] == 10

    def test_throughput_stats(self):
        events = RetailEventFactory.generate_batch(100)
        self.processor.process_batch(events)
        stats = self.processor.get_throughput_stats(elapsed_seconds=10.0)
        assert stats["events_per_second"] == 10.0
        assert stats["error_rate"] == 0.0

    def test_throughput_stats_zero_elapsed(self):
        stats = self.processor.get_throughput_stats(elapsed_seconds=0)
        assert stats["events_per_second"] == 0.0

    def test_invalid_timestamp_fails_validation(self):
        event = RetailEvent(
            event_id="e1",
            event_type="page_view",
            customer_id="c1",
            store_id="s1",
            timestamp="not-a-valid-timestamp",
        )
        assert not self.processor.validate_event(event)

    def test_valid_iso_timestamp_passes(self):
        event = RetailEvent(
            event_id="e1",
            event_type="page_view",
            customer_id="c1",
            store_id="s1",
            timestamp=datetime.now(timezone.utc).isoformat(),
        )
        assert self.processor.validate_event(event)


# ===== TopicPartitionLag tests =====

class TestTopicPartitionLag:
    def test_lag_calculation(self):
        p = TopicPartitionLag(
            topic="retail.events.raw",
            partition=0,
            consumer_group="test-group",
            current_offset=9000,
            log_end_offset=10000,
            lag=1000,
        )
        assert p.lag == 1000
        assert p.lag_ratio == pytest.approx(0.1)

    def test_lag_ratio_zero_when_no_messages(self):
        p = TopicPartitionLag("t", 0, "g", 0, 0, 0)
        assert p.lag_ratio == 0.0

    def test_severity_ok(self):
        p = TopicPartitionLag("t", 0, "g", 999, 1000, 1)
        assert p.severity() == LagSeverity.OK

    def test_severity_warning(self):
        p = TopicPartitionLag("t", 0, "g", 9000, 10000, 1000)
        assert p.severity() == LagSeverity.WARNING

    def test_severity_critical(self):
        p = TopicPartitionLag("t", 0, "g", 0, 20000, 10000)
        assert p.severity() == LagSeverity.CRITICAL


# ===== ConsumerGroupStats tests =====

class TestConsumerGroupStats:
    def _make_stats(self, lags):
        partitions = [
            TopicPartitionLag("topic", i, "group", 1000 - lag, 1000, lag)
            for i, lag in enumerate(lags)
        ]
        return ConsumerGroupStats(
            group_id="test-group",
            topic="test-topic",
            total_lag=sum(lags),
            partition_count=len(lags),
            partitions=partitions,
        )

    def test_average_lag(self):
        stats = self._make_stats([100, 200, 300])
        assert stats.average_lag_per_partition == pytest.approx(200.0)

    def test_max_partition_lag(self):
        stats = self._make_stats([50, 500, 200])
        assert stats.max_partition_lag == 500

    def test_lagging_partitions(self):
        stats = self._make_stats([0, 100, 0, 200])
        assert len(stats.lagging_partitions) == 2

    def test_overall_severity_critical(self):
        stats = self._make_stats([10000, 100, 200])
        assert stats.overall_severity() == LagSeverity.CRITICAL

    def test_overall_severity_ok(self):
        stats = self._make_stats([10, 20, 30])
        assert stats.overall_severity() == LagSeverity.OK

    def test_empty_partitions(self):
        stats = ConsumerGroupStats("g", "t", 0, 0)
        assert stats.max_partition_lag == 0
        assert stats.average_lag_per_partition == 0.0


# ===== ConsumerLagSLO tests =====

class TestConsumerLagSLO:
    def setup_method(self):
        self.slo = ConsumerLagSLO()
        self.monitor = ConsumerLagMonitor()

    def _make_stats(self, lag: int) -> ConsumerGroupStats:
        return self.monitor.simulate_lag_snapshot(
            "ometria-event-enricher", "retail.events.raw",
            partition_count=1, base_lag=lag
        )

    def test_initial_compliance_is_full(self):
        assert self.slo.current_compliance == 1.0
        assert self.slo.is_slo_met

    def test_breach_reduces_compliance(self):
        for _ in range(10):
            stats = self._make_stats(0)
            self.slo.record_sample(stats)
        stats = self._make_stats(15000)
        self.slo.record_sample(stats)
        assert self.slo.current_compliance < 1.0

    def test_error_budget_exhaustion(self):
        for _ in range(10):
            stats = self._make_stats(15000)
            self.slo.record_sample(stats)
        assert self.slo.error_budget_remaining == 0.0

    def test_error_budget_full_when_no_breach(self):
        for _ in range(100):
            stats = self._make_stats(0)
            self.slo.record_sample(stats)
        assert self.slo.error_budget_remaining == pytest.approx(1.0)

    def test_get_summary_keys(self):
        summary = self.slo.get_summary()
        assert "slo_target" in summary
        assert "current_compliance" in summary
        assert "is_slo_met" in summary
        assert "error_budget_remaining" in summary


# ===== ConsumerLagMonitor tests =====

class TestConsumerLagMonitor:
    def setup_method(self):
        self.monitor = ConsumerLagMonitor()

    def test_default_consumer_groups_registered(self):
        for group in ConsumerLagMonitor.OMETRIA_CONSUMER_GROUPS:
            assert group in self.monitor.slo_trackers

    def test_simulate_snapshot_structure(self):
        stats = self.monitor.simulate_lag_snapshot(
            "ometria-event-enricher", "retail.events.raw", partition_count=12
        )
        assert stats.partition_count == 12
        assert len(stats.partitions) == 12
        assert stats.group_id == "ometria-event-enricher"

    def test_ingest_snapshot_no_alert_low_lag(self):
        stats = self.monitor.simulate_lag_snapshot(
            "ometria-event-enricher", "retail.events.raw", base_lag=10
        )
        alerts = self.monitor.ingest_snapshot(stats)
        assert alerts == []

    def test_ingest_snapshot_fires_alert_high_lag(self):
        stats = self.monitor.simulate_lag_snapshot(
            "ometria-event-enricher", "retail.events.raw",
            partition_count=1, base_lag=15000
        )
        alerts = self.monitor.ingest_snapshot(stats)
        assert len(alerts) > 0
        assert alerts[0]["severity"] == "critical"

    def test_slo_summary_returned(self):
        stats = self.monitor.simulate_lag_snapshot(
            "ometria-event-enricher", "retail.events.raw"
        )
        self.monitor.ingest_snapshot(stats)
        summary = self.monitor.get_group_slo_summary("ometria-event-enricher")
        assert summary is not None
        assert "is_slo_met" in summary

    def test_unknown_group_returns_none_summary(self):
        result = self.monitor.get_group_slo_summary("nonexistent-group")
        assert result is None
