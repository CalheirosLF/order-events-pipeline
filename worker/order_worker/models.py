"""Event schema consumed from Kafka.

Mirrors the producer's contract (`order.created`) on purpose: each
service owns its copy of the schema, so they can evolve independently
as long as the JSON shape stays compatible.
"""

from datetime import datetime
from decimal import Decimal
from enum import Enum
from uuid import UUID

from pydantic import BaseModel


class OrderStatus(str, Enum):
    CREATED = "created"
    PROCESSED = "processed"


class OrderItem(BaseModel):
    sku: str
    quantity: int
    unit_price: Decimal


class OrderEvent(BaseModel):
    event_type: str = "order.created"
    order_id: UUID
    customer_id: str
    items: list[OrderItem]
    total: Decimal
    status: OrderStatus = OrderStatus.CREATED
    created_at: datetime
