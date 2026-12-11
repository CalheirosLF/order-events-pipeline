"""Runtime configuration, read from environment variables."""

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    kafka_bootstrap_servers: str = os.getenv(
        "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"
    )
    kafka_topic: str = os.getenv("KAFKA_TOPIC", "order.created")
    kafka_group_id: str = os.getenv("KAFKA_GROUP_ID", "order-worker")
    database_url: str = os.getenv(
        "DATABASE_URL", "postgresql://orders:orders@localhost:5432/orders"
    )
    metrics_port: int = int(os.getenv("METRICS_PORT", "8001"))


settings = Settings()
