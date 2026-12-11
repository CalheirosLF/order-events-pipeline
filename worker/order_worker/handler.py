"""Pure event-handling logic, separated from the Kafka loop for testing."""

import logging
from typing import Any

from order_worker.models import OrderEvent, OrderStatus
from order_worker.repository import OrderRepository

logger = logging.getLogger(__name__)


def handle_order_event(payload: dict[str, Any], repository: OrderRepository) -> OrderEvent:
    """Validate one `order.created` payload and persist it as processed.

    Simulates the status transition created -> processed. In a real
    system this is where payment/stock checks would happen before the
    order is marked processed.
    """
    event = OrderEvent.model_validate(payload)

    if event.event_type != "order.created":
        logger.warning("Ignoring unexpected event type: %s", event.event_type)
        return event

    # Recompute the total instead of trusting the producer blindly.
    expected_total = sum(
        (item.unit_price * item.quantity for item in event.items),
        start=type(event.total)(0),
    )
    if expected_total != event.total:
        logger.warning(
            "Order %s total mismatch: event=%s computed=%s",
            event.order_id,
            event.total,
            expected_total,
        )

    repository.save_processed(event)
    return event.model_copy(update={"status": OrderStatus.PROCESSED})
