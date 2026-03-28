"""
Retail event producer simulation for Ometria-style data pipelines.
Simulates high-throughput retail events (page views, orders, cart events)
sent to Kafka topics.
"""
import json
import time
import uuid
import random
from dataclasses import dataclass, field, asdict
from typing import Optional, List, Dict, Any
from datetime import datetime, timezone
from enum import Enum


class EventType(Enum):
    PAGE_VIEW = "page_view"
    ADD_TO_CART = "add_to_cart"
    REMOVE_FROM_CART = "remove_from_cart"
    ORDER_PLACED = "order_placed"
    ORDER_FULFILLED = "order_fulfilled"
    CUSTOMER_IDENTIFIED = "customer_identified"
    EMAIL_OPEN = "email_open"
    EMAIL_CLICK = "email_click"


@dataclass
class RetailEvent:
    event_id: str
    event_type: str
    customer_id: str
    store_id: str
    timestamp: str
    payload: Dict[str, Any] = field(default_factory=dict)
    schema_version: str = "1.0"

    def to_json(self) -> str:
        return json.dumps(asdict(self))

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "RetailEvent":
        return cls(**data)


class RetailEventFactory:
    """Factory for generating realistic retail events."""

    STORE_IDS = ["store_uk_001", "store_uk_002", "store_us_001", "store_eu_001"]
    PRODUCT_IDS = [f"prod_{i:04d}" for i in range(1, 101)]
    CATEGORIES = ["clothing", "electronics", "home", "beauty", "sports"]

    @classmethod
    def page_view(cls, customer_id: Optional[str] = None) -> RetailEvent:
        return RetailEvent(
            event_id=str(uuid.uuid4()),
            event_type=EventType.PAGE_VIEW.value,
            customer_id=customer_id or str(uuid.uuid4()),
            store_id=random.choice(cls.STORE_IDS),
            timestamp=datetime.now(timezone.utc).isoformat(),
            payload={
                "page_url": f"/product/{random.choice(cls.PRODUCT_IDS)}",
                "referrer": random.choice(["email", "organic", "paid", "social"]),
                "session_id": str(uuid.uuid4()),
                "device_type": random.choice(["mobile", "desktop", "tablet"]),
            }
        )

    @classmethod
    def order_placed(cls, customer_id: Optional[str] = None) -> RetailEvent:
        items = [
            {
                "product_id": random.choice(cls.PRODUCT_IDS),
                "quantity": random.randint(1, 5),
                "unit_price": round(random.uniform(10.0, 500.0), 2),
                "category": random.choice(cls.CATEGORIES),
            }
            for _ in range(random.randint(1, 5))
        ]
        total = sum(i["quantity"] * i["unit_price"] for i in items)
        return RetailEvent(
            event_id=str(uuid.uuid4()),
            event_type=EventType.ORDER_PLACED.value,
            customer_id=customer_id or str(uuid.uuid4()),
            store_id=random.choice(cls.STORE_IDS),
            timestamp=datetime.now(timezone.utc).isoformat(),
            payload={
                "order_id": f"ORD-{uuid.uuid4().hex[:8].upper()}",
                "items": items,
                "total_value": round(total, 2),
                "currency": "GBP",
                "payment_method": random.choice(["card", "paypal", "klarna"]),
            }
        )

    @classmethod
    def add_to_cart(cls, customer_id: Optional[str] = None) -> RetailEvent:
        return RetailEvent(
            event_id=str(uuid.uuid4()),
            event_type=EventType.ADD_TO_CART.value,
            customer_id=customer_id or str(uuid.uuid4()),
            store_id=random.choice(cls.STORE_IDS),
            timestamp=datetime.now(timezone.utc).isoformat(),
            payload={
                "product_id": random.choice(cls.PRODUCT_IDS),
                "quantity": random.randint(1, 3),
                "cart_id": str(uuid.uuid4()),
            }
        )

    @classmethod
    def email_click(cls, customer_id: Optional[str] = None) -> RetailEvent:
        return RetailEvent(
            event_id=str(uuid.uuid4()),
            event_type=EventType.EMAIL_CLICK.value,
            customer_id=customer_id or str(uuid.uuid4()),
            store_id=random.choice(cls.STORE_IDS),
            timestamp=datetime.now(timezone.utc).isoformat(),
            payload={
                "campaign_id": f"camp_{random.randint(1000, 9999)}",
                "link_url": f"https://store.example.com/product/{random.choice(cls.PRODUCT_IDS)}",
                "email_id": str(uuid.uuid4()),
            }
        )

    @classmethod
    def generate_batch(cls, count: int, customer_id: Optional[str] = None) -> List[RetailEvent]:
        factories = [cls.page_view, cls.order_placed, cls.add_to_cart, cls.email_click]
        weights = [0.5, 0.15, 0.25, 0.10]
        events = []
        for _ in range(count):
            factory = random.choices(factories, weights=weights)[0]
            events.append(factory(customer_id=customer_id))
        return events


class KafkaTopicConfig:
    """Kafka topic configuration for retail event topics."""

    RETAIL_EVENTS_TOPIC = "retail.events.raw"
    ORDER_EVENTS_TOPIC = "retail.events.orders"
    CUSTOMER_EVENTS_TOPIC = "retail.events.customers"
    MARKETING_EVENTS_TOPIC = "retail.events.marketing"

    DEFAULT_PARTITIONS = 12
    DEFAULT_REPLICATION_FACTOR = 3
    DEFAULT_RETENTION_MS = 7 * 24 * 60 * 60 * 1000  # 7 days

    @classmethod
    def get_topic_for_event(cls, event: RetailEvent) -> str:
        routing = {
            EventType.ORDER_PLACED.value: cls.ORDER_EVENTS_TOPIC,
            EventType.ORDER_FULFILLED.value: cls.ORDER_EVENTS_TOPIC,
            EventType.CUSTOMER_IDENTIFIED.value: cls.CUSTOMER_EVENTS_TOPIC,
            EventType.EMAIL_OPEN.value: cls.MARKETING_EVENTS_TOPIC,
            EventType.EMAIL_CLICK.value: cls.MARKETING_EVENTS_TOPIC,
        }
        return routing.get(event.event_type, cls.RETAIL_EVENTS_TOPIC)

    @classmethod
    def get_partition_key(cls, event: RetailEvent) -> str:
        return event.customer_id


class EventBatchProcessor:
    """Processes batches of retail events with validation and routing."""

    def __init__(self, batch_size: int = 100, max_retries: int = 3):
        self.batch_size = batch_size
        self.max_retries = max_retries
        self.processed_count = 0
        self.failed_count = 0
        self.dlq: List[Dict[str, Any]] = []

    def validate_event(self, event: RetailEvent) -> bool:
        if not event.event_id or not event.event_type:
            return False
        if not event.customer_id or not event.store_id:
            return False
        if not event.timestamp:
            return False
        try:
            datetime.fromisoformat(event.timestamp.replace("Z", "+00:00"))
        except ValueError:
            return False
        return True

    def process_batch(self, events: List[RetailEvent]) -> Dict[str, Any]:
        valid_events = []
        invalid_events = []
        for event in events:
            if self.validate_event(event):
                valid_events.append(event)
            else:
                invalid_events.append(event)
                self.failed_count += 1

        routed: Dict[str, List[RetailEvent]] = {}
        for event in valid_events:
            topic = KafkaTopicConfig.get_topic_for_event(event)
            routed.setdefault(topic, []).append(event)
            self.processed_count += 1

        return {
            "processed": len(valid_events),
            "failed": len(invalid_events),
            "routed_topics": {k: len(v) for k, v in routed.items()},
            "total_processed": self.processed_count,
            "total_failed": self.failed_count,
        }

    def get_throughput_stats(self, elapsed_seconds: float) -> Dict[str, float]:
        if elapsed_seconds <= 0:
            return {"events_per_second": 0.0, "error_rate": 0.0}
        total = self.processed_count + self.failed_count
        return {
            "events_per_second": round(self.processed_count / elapsed_seconds, 2),
            "error_rate": round(self.failed_count / max(total, 1), 4),
            "total_processed": self.processed_count,
            "total_failed": self.failed_count,
        }
