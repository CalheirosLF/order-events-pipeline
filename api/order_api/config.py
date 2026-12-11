"""Runtime configuration, read from environment variables.

Every value has a local-development default so the service also runs
outside Docker Compose with no setup.
"""

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    kafka_bootstrap_servers: str = os.getenv(
        "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"
    )
    kafka_topic: str = os.getenv("KAFKA_TOPIC", "order.created")
    database_url: str = os.getenv(
        "DATABASE_URL", "postgresql://orders:orders@localhost:5432/orders"
    )
    service_name: str = os.getenv("SERVICE_NAME", "order-api")


settings = Settings()
