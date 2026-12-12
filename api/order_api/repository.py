"""Read-side access to the orders table (written by the worker)."""

import json
from typing import Protocol
from uuid import UUID

from order_api.models import OrderOut, OrderStatus


class OrderRepository(Protocol):
    def get(self, order_id: UUID) -> OrderOut | None: ...

    def list(self, status: OrderStatus | None, limit: int) -> list[OrderOut]: ...


class PostgresOrderRepository:
    def __init__(self, database_url: str) -> None:
        self._database_url = database_url

    def get(self, order_id: UUID) -> OrderOut | None:
        import psycopg
        from psycopg.rows import dict_row

        with psycopg.connect(self._database_url, row_factory=dict_row) as conn:
            row = conn.execute(
                """
                SELECT order_id, customer_id, items, total, status, created_at
                FROM orders
                WHERE order_id = %s
                """,
                (str(order_id),),
            ).fetchone()

        if row is None:
            return None
        # psycopg returns JSONB already decoded, but be tolerant of str.
        if isinstance(row["items"], str):
            row["items"] = json.loads(row["items"])
        return OrderOut(**row)

    def list(self, status: OrderStatus | None, limit: int) -> list[OrderOut]:
        import psycopg
        from psycopg.rows import dict_row

        query = """
            SELECT order_id, customer_id, items, total, status, created_at
            FROM orders
        """
        params: list = []
        if status is not None:
            query += " WHERE status = %s"
            params.append(status.value)
        query += " ORDER BY created_at DESC LIMIT %s"
        params.append(limit)

        with psycopg.connect(self._database_url, row_factory=dict_row) as conn:
            rows = conn.execute(query, params).fetchall()

        orders = []
        for row in rows:
            if isinstance(row["items"], str):
                row["items"] = json.loads(row["items"])
            orders.append(OrderOut(**row))
        return orders
