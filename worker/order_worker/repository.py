"""PostgreSQL persistence for processed orders."""

import json
import logging
from typing import Protocol

from order_worker.models import OrderEvent, OrderStatus

logger = logging.getLogger(__name__)

CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS orders (
    order_id    UUID PRIMARY KEY,
    customer_id TEXT        NOT NULL,
    items       JSONB       NOT NULL,
    total       NUMERIC(12, 2) NOT NULL,
    status      TEXT        NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
"""

# ON CONFLICT makes redelivered events harmless: Kafka guarantees
# at-least-once delivery, so the consumer must be idempotent.
UPSERT_SQL = """
INSERT INTO orders (order_id, customer_id, items, total, status, created_at)
VALUES (%s, %s, %s::jsonb, %s, %s, %s)
ON CONFLICT (order_id) DO UPDATE
SET status = EXCLUDED.status,
    processed_at = now();
"""


class OrderRepository(Protocol):
    def save_processed(self, event: OrderEvent) -> None: ...


class PostgresOrderRepository:
    def __init__(self, database_url: str) -> None:
        self._database_url = database_url

    def _connect(self):
        import psycopg

        return psycopg.connect(self._database_url)

    def ensure_schema(self) -> None:
        with self._connect() as conn:
            conn.execute(CREATE_TABLE_SQL)

    def save_processed(self, event: OrderEvent) -> None:
        items_json = json.dumps(
            [item.model_dump(mode="json") for item in event.items]
        )
        with self._connect() as conn:
            conn.execute(
                UPSERT_SQL,
                (
                    str(event.order_id),
                    event.customer_id,
                    items_json,
                    event.total,
                    OrderStatus.PROCESSED.value,
                    event.created_at,
                ),
            )
        logger.info("Order %s persisted as processed", event.order_id)
