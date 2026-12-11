"""Kafka producer wrapper.

The connection is created lazily on the first publish so the API can
boot (and answer /health) even while Kafka is still starting up.
"""

import json
import logging
from typing import Protocol

from order_api.models import OrderEvent

logger = logging.getLogger(__name__)


class EventProducer(Protocol):
    """Anything that can publish an order event (real Kafka or a test fake)."""

    def publish(self, topic: str, event: OrderEvent) -> None: ...


class KafkaEventProducer:
    def __init__(self, bootstrap_servers: str) -> None:
        self._bootstrap_servers = bootstrap_servers
        self._producer = None  # created lazily in publish()

    def _connect(self):
        # Imported here so unit tests can run without a Kafka client
        # connection ever being attempted.
        from kafka import KafkaProducer

        logger.info("Connecting to Kafka at %s", self._bootstrap_servers)
        return KafkaProducer(
            bootstrap_servers=self._bootstrap_servers,
            value_serializer=lambda value: json.dumps(value).encode("utf-8"),
            key_serializer=lambda key: key.encode("utf-8"),
            acks="all",
            retries=5,
        )

    def publish(self, topic: str, event: OrderEvent) -> None:
        if self._producer is None:
            self._producer = self._connect()
        future = self._producer.send(
            topic,
            key=str(event.order_id),
            value=event.model_dump(mode="json"),
        )
        # Block until the broker acknowledges, so a 202 response really
        # means the event was accepted by Kafka.
        future.get(timeout=10)
        logger.info("Published %s for order %s", event.event_type, event.order_id)
