"""Worker unit tests — the repository is replaced with a fake."""

from decimal import Decimal
from uuid import uuid4

import pytest
from pydantic import ValidationError

from order_worker.handler import handle_order_event
from order_worker.models import OrderEvent, OrderStatus


class FakeRepository:
    def __init__(self) -> None:
        self.saved: list[OrderEvent] = []

    def save_processed(self, event: OrderEvent) -> None:
        self.saved.append(event)


def make_payload(**overrides) -> dict:
    payload = {
        "event_type": "order.created",
        "order_id": str(uuid4()),
        "customer_id": "customer-123",
        "items": [{"sku": "SKU-001", "quantity": 2, "unit_price": "49.90"}],
        "total": "99.80",
        "status": "created",
        "created_at": "2026-12-11T12:00:00Z",
    }
    payload.update(overrides)
    return payload


def test_handle_order_event_persists_as_processed() -> None:
    repository = FakeRepository()

    result = handle_order_event(make_payload(), repository)

    assert result.status == OrderStatus.PROCESSED
    assert len(repository.saved) == 1
    assert repository.saved[0].customer_id == "customer-123"
    assert repository.saved[0].total == Decimal("99.80")


def test_handle_order_event_is_idempotent_for_redelivery() -> None:
    repository = FakeRepository()
    payload = make_payload()

    handle_order_event(payload, repository)
    handle_order_event(payload, repository)

    # Both deliveries reach the repository; the SQL upsert deduplicates.
    assert len(repository.saved) == 2
    assert repository.saved[0].order_id == repository.saved[1].order_id


def test_handle_order_event_ignores_unknown_event_type() -> None:
    repository = FakeRepository()

    result = handle_order_event(
        make_payload(event_type="order.cancelled"), repository
    )

    assert result.status == OrderStatus.CREATED
    assert repository.saved == []


def test_handle_order_event_rejects_invalid_payload() -> None:
    repository = FakeRepository()

    with pytest.raises(ValidationError):
        handle_order_event({"event_type": "order.created"}, repository)

    assert repository.saved == []
