"""API unit tests — Kafka and PostgreSQL are replaced with fakes."""

from datetime import datetime, timezone
from decimal import Decimal
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient

from order_api.main import app, get_producer, get_repository
from order_api.models import OrderEvent, OrderOut, OrderStatus


class FakeProducer:
    def __init__(self) -> None:
        self.published: list[tuple[str, OrderEvent]] = []

    def publish(self, topic: str, event: OrderEvent) -> None:
        self.published.append((topic, event))


class FailingProducer:
    def publish(self, topic: str, event: OrderEvent) -> None:
        raise ConnectionError("broker down")


class FakeRepository:
    def __init__(self, order: OrderOut | None = None) -> None:
        self._order = order
        self.list_calls: list[tuple[OrderStatus | None, int]] = []

    def get(self, order_id):
        if self._order and self._order.order_id == order_id:
            return self._order
        return None

    def list(self, status, limit):
        self.list_calls.append((status, limit))
        if self._order is None:
            return []
        if status is not None and self._order.status != status:
            return []
        return [self._order][:limit]


@pytest.fixture()
def fake_producer() -> FakeProducer:
    return FakeProducer()


@pytest.fixture()
def client(fake_producer: FakeProducer) -> TestClient:
    app.dependency_overrides[get_producer] = lambda: fake_producer
    app.dependency_overrides[get_repository] = lambda: FakeRepository()
    yield TestClient(app)
    app.dependency_overrides.clear()


VALID_ORDER = {
    "customer_id": "customer-123",
    "items": [
        {"sku": "SKU-001", "quantity": 2, "unit_price": "49.90"},
        {"sku": "SKU-002", "quantity": 1, "unit_price": "10.00"},
    ],
}


def test_health(client: TestClient) -> None:
    response = client.get("/health")
    assert response.status_code == 200
    assert response.json()["status"] == "ok"


def test_create_order_publishes_event(client: TestClient, fake_producer: FakeProducer) -> None:
    response = client.post("/orders", json=VALID_ORDER)

    assert response.status_code == 202
    body = response.json()
    assert body["customer_id"] == "customer-123"
    assert Decimal(body["total"]) == Decimal("109.80")
    assert body["status"] == "created"

    assert len(fake_producer.published) == 1
    topic, event = fake_producer.published[0]
    assert topic == "order.created"
    assert str(event.order_id) == body["order_id"]


def test_create_order_rejects_invalid_payload(client: TestClient) -> None:
    response = client.post(
        "/orders",
        json={"customer_id": "", "items": []},
    )
    assert response.status_code == 422


def test_create_order_returns_503_when_broker_is_down() -> None:
    app.dependency_overrides[get_producer] = lambda: FailingProducer()
    try:
        response = TestClient(app, raise_server_exceptions=False).post(
            "/orders", json=VALID_ORDER
        )
    finally:
        app.dependency_overrides.clear()
    assert response.status_code == 503


def test_get_order_not_found(client: TestClient) -> None:
    response = client.get(f"/orders/{uuid4()}")
    assert response.status_code == 404


def test_get_order_returns_processed_order() -> None:
    order = OrderOut(
        order_id=uuid4(),
        customer_id="customer-123",
        items=[{"sku": "SKU-001", "quantity": 1, "unit_price": "49.90"}],
        total=Decimal("49.90"),
        status=OrderStatus.PROCESSED,
        created_at=datetime.now(timezone.utc),
    )
    app.dependency_overrides[get_repository] = lambda: FakeRepository(order)
    try:
        response = TestClient(app).get(f"/orders/{order.order_id}")
    finally:
        app.dependency_overrides.clear()

    assert response.status_code == 200
    assert response.json()["status"] == "processed"


def test_metrics_endpoint(client: TestClient) -> None:
    client.get("/health")
    response = client.get("/metrics")
    assert response.status_code == 200
    assert "http_requests_total" in response.text


def test_list_orders_with_status_filter() -> None:
    order = OrderOut(
        order_id=uuid4(),
        customer_id="customer-123",
        items=[{"sku": "SKU-001", "quantity": 1, "unit_price": "49.90"}],
        total=Decimal("49.90"),
        status=OrderStatus.PROCESSED,
        created_at=datetime.now(timezone.utc),
    )
    repository = FakeRepository(order)
    app.dependency_overrides[get_repository] = lambda: repository
    try:
        client = TestClient(app)
        response = client.get("/orders?status=processed&limit=5")
        empty = client.get("/orders?status=created")
    finally:
        app.dependency_overrides.clear()

    assert response.status_code == 200
    assert [item["order_id"] for item in response.json()] == [str(order.order_id)]
    assert empty.json() == []
    assert repository.list_calls == [(OrderStatus.PROCESSED, 5), (OrderStatus.CREATED, 20)]


def test_list_orders_rejects_invalid_status(client: TestClient) -> None:
    response = client.get("/orders?status=shipped")
    assert response.status_code == 422
