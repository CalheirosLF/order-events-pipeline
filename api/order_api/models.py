"""Pydantic schemas for the HTTP API and the Kafka event payload."""

from datetime import datetime, timezone
from decimal import Decimal
from enum import Enum
from uuid import UUID, uuid4

from pydantic import BaseModel, Field


class OrderStatus(str, Enum):
    CREATED = "created"
    PROCESSED = "processed"


class OrderItem(BaseModel):
    sku: str = Field(min_length=1, examples=["SKU-001"])
    quantity: int = Field(gt=0, examples=[2])
    unit_price: Decimal = Field(gt=0, examples=["49.90"])


class OrderIn(BaseModel):
    """Payload accepted by POST /orders."""

    customer_id: str = Field(min_length=1, examples=["customer-123"])
    items: list[OrderItem] = Field(min_length=1)

    @property
    def total(self) -> Decimal:
        return sum(
            (item.unit_price * item.quantity for item in self.items),
            start=Decimal("0"),
        )


class OrderEvent(BaseModel):
    """Event published to Kafka as `order.created`.

    This is the contract between the API and the worker: the worker only
    depends on this shape, never on the API's internals.
    """

    event_type: str = "order.created"
    order_id: UUID = Field(default_factory=uuid4)
    customer_id: str
    items: list[OrderItem]
    total: Decimal
    status: OrderStatus = OrderStatus.CREATED
    created_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc)
    )


class OrderOut(BaseModel):
    """Response returned by POST /orders and GET /orders/{id}."""

    order_id: UUID
    customer_id: str
    items: list[OrderItem]
    total: Decimal
    status: OrderStatus
    created_at: datetime
