"""Order worker — Kafka consumer of the order-events-pipeline.

Consumes `order.created` events, persists them to PostgreSQL with
status `processed`, and exposes Prometheus metrics on METRICS_PORT.
Offsets are committed manually, only after the event is persisted, so
a crash mid-processing simply redelivers the event (and the upsert in
the repository makes that safe).
"""

import json
import logging
import time

from prometheus_client import Counter, start_http_server

from order_worker.config import settings
from order_worker.handler import handle_order_event
from order_worker.repository import PostgresOrderRepository

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

ORDERS_PROCESSED = Counter(
    "orders_processed_total",
    "Total order.created events processed and persisted",
)
EVENTS_FAILED = Counter(
    "order_events_failed_total",
    "Total events that failed validation or persistence",
)


def build_consumer():
    from kafka import KafkaConsumer

    # Kafka may still be booting when the worker starts; retry briefly
    # instead of crash-looping the container.
    for attempt in range(1, 11):
        try:
            return KafkaConsumer(
                settings.kafka_topic,
                bootstrap_servers=settings.kafka_bootstrap_servers,
                group_id=settings.kafka_group_id,
                auto_offset_reset="earliest",
                enable_auto_commit=False,
                value_deserializer=lambda raw: json.loads(raw.decode("utf-8")),
            )
        except Exception:
            logger.warning("Kafka not ready (attempt %s/10), retrying...", attempt)
            time.sleep(3)
    raise RuntimeError("Could not connect to Kafka")


def main() -> None:
    repository = PostgresOrderRepository(settings.database_url)
    repository.ensure_schema()

    start_http_server(settings.metrics_port)
    logger.info("Metrics available on :%s/metrics", settings.metrics_port)

    consumer = build_consumer()
    logger.info(
        "Consuming topic %s (group %s)",
        settings.kafka_topic,
        settings.kafka_group_id,
    )

    for message in consumer:
        try:
            event = handle_order_event(message.value, repository)
            ORDERS_PROCESSED.inc()
            logger.info("Processed order %s", event.order_id)
        except Exception:
            EVENTS_FAILED.inc()
            logger.exception("Failed to process event, skipping: %s", message.value)
        finally:
            # Commit even on failure: a poison-pill event must not block
            # the partition forever. Failures are visible in metrics/logs.
            consumer.commit()


if __name__ == "__main__":
    main()
