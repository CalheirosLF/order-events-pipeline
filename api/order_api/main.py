"""Order API — FastAPI HTTP layer of the order-events-pipeline.

Responsibilities:
  * accept orders over HTTP and validate them with Pydantic;
  * publish an `order.created` event to Kafka for the worker;
  * read processed orders back from PostgreSQL;
  * expose Prometheus metrics at /metrics.

The API never writes orders to the database itself: persistence is the
worker's job, which keeps the write path event-driven end to end.
"""

import logging
import time
from uuid import UUID

from fastapi import Depends, FastAPI, HTTPException, Query, Request, Response, status
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest

from order_api.config import settings
from order_api.models import OrderEvent, OrderIn, OrderOut, OrderStatus
from order_api.producer import EventProducer, KafkaEventProducer
from order_api.repository import OrderRepository, PostgresOrderRepository

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI(
    title="Order Events API",
    description="Receives orders and publishes order.created events to Kafka.",
    version="1.0.0",
)

# --- Prometheus metrics ---------------------------------------------------
REQUESTS_TOTAL = Counter(
    "http_requests_total",
    "Total HTTP requests by method, path and status code",
    ["method", "path", "status"],
)
REQUEST_LATENCY = Histogram(
    "http_request_duration_seconds",
    "HTTP request latency in seconds",
    ["method", "path"],
)
ORDERS_CREATED = Counter(
    "orders_created_total",
    "Total order.created events published to Kafka",
)


@app.middleware("http")
async def metrics_middleware(request: Request, call_next):
    start = time.perf_counter()
    response = await call_next(request)
    path = request.url.path
    REQUESTS_TOTAL.labels(request.method, path, response.status_code).inc()
    REQUEST_LATENCY.labels(request.method, path).observe(time.perf_counter() - start)
    return response


# --- Dependencies (overridable in tests) ----------------------------------
def get_producer() -> EventProducer:
    return KafkaEventProducer(settings.kafka_bootstrap_servers)


def get_repository() -> OrderRepository:
    return PostgresOrderRepository(settings.database_url)


# --- Routes ---------------------------------------------------------------
@app.get("/health", tags=["ops"])
def health() -> dict[str, str]:
    return {"status": "ok", "service": settings.service_name}


@app.get("/metrics", tags=["ops"], include_in_schema=False)
def metrics() -> Response:
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.post(
    "/orders",
    response_model=OrderOut,
    status_code=status.HTTP_202_ACCEPTED,
    tags=["orders"],
)
def create_order(
    payload: OrderIn,
    producer: EventProducer = Depends(get_producer),
) -> OrderOut:
    """Validate an order and publish it as an `order.created` event.

    Returns 202 Accepted: the order exists as an event; the worker will
    persist and process it asynchronously.
    """
    event = OrderEvent(
        customer_id=payload.customer_id,
        items=payload.items,
        total=payload.total,
    )
    try:
        producer.publish(settings.kafka_topic, event)
    except Exception as exc:  # broker unreachable, serialization error, ...
        logger.exception("Failed to publish order event")
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Event broker unavailable, please retry",
        ) from exc

    ORDERS_CREATED.inc()
    return OrderOut(**event.model_dump())


@app.get("/orders/{order_id}", response_model=OrderOut, tags=["orders"])
def get_order(
    order_id: UUID,
    repository: OrderRepository = Depends(get_repository),
) -> OrderOut:
    """Fetch an order persisted by the worker (404 until it is processed)."""
    order = repository.get(order_id)
    if order is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Order not found (it may still be processing)",
        )
    return order


@app.get("/orders", response_model=list[OrderOut], tags=["orders"])
def list_orders(
    status_filter: OrderStatus | None = Query(default=None, alias="status"),
    limit: int = Query(default=20, ge=1, le=100),
    repository: OrderRepository = Depends(get_repository),
) -> list[OrderOut]:
    """List persisted orders, newest first, optionally filtered by status."""
    return repository.list(status_filter, limit)
