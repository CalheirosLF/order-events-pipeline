# Order Events Pipeline

[![Python](https://img.shields.io/badge/Python-3.12-blue)](https://www.python.org/)
[![FastAPI](https://img.shields.io/badge/FastAPI-0.115-009688)](https://fastapi.tiangolo.com/)
[![Kafka](https://img.shields.io/badge/Apache%20Kafka-KRaft-black)](https://kafka.apache.org/)
[![Docker](https://img.shields.io/badge/Docker-Compose-2496ED)](https://docs.docker.com/compose/)
[![Kubernetes](https://img.shields.io/badge/Kubernetes-manifests-326CE5)](https://kubernetes.io/)

> 🇧🇷 [Leia em português](README.pt-BR.md)

An event-driven microservices demo built with the stack I worked with as a
research fellow at **LNCC** (Brazil's National Laboratory for Scientific
Computing): **Python, Docker, Kubernetes, Kafka, PostgreSQL and Grafana**.

A FastAPI service receives orders over HTTP and publishes `order.created`
events to Kafka. A separate worker consumes those events, persists them to
PostgreSQL and marks them as processed. Prometheus scrapes metrics from both
services and Grafana visualizes them with a provisioned dashboard.

![Grafana dashboard: orders created, processed and queue draining](docs/grafana-dashboard.png)

*Grafana dashboard during a local 5-minute load run: 345 orders created and processed at ~1 order/second, zero failed events, queue back to zero.*

## Architecture

```mermaid
flowchart LR
    client([Client]) -->|POST /orders| api[Order API<br/>FastAPI]
    api -->|order.created event| kafka[(Apache Kafka<br/>KRaft)]
    kafka --> worker[Order Worker<br/>Kafka consumer]
    worker -->|upsert order| pg[(PostgreSQL)]
    client -->|GET /orders/id| api
    api -->|read| pg
    prom[Prometheus] -->|scrape /metrics| api
    prom -->|scrape /metrics| worker
    grafana[Grafana] --> prom
```

**Flow:** `POST /orders` validates the payload with Pydantic, publishes an
event and returns `202 Accepted` immediately. The worker consumes the event,
validates it again against its own copy of the schema, and persists it with
status `processed`. `GET /orders/{id}` then reads the processed order back.

## Tech stack

| Layer | Technology | Why |
|---|---|---|
| HTTP API | FastAPI + Pydantic | Typed validation and automatic OpenAPI docs; used as the HTTP layer of the API service |
| Messaging | Apache Kafka (KRaft, no Zookeeper) | Decouples order intake from processing; at-least-once delivery |
| Worker | Python + kafka-python-ng | Manual offset commits after persistence |
| Database | PostgreSQL 16 | JSONB items + idempotent upserts (`ON CONFLICT`) |
| Containers | Docker + Docker Compose | One command brings up the whole stack |
| Orchestration | Kubernetes manifests in `k8s/` | Deployments, Services, ConfigMap/Secret, probes, resource limits |
| Observability | Prometheus + Grafana | Metrics from both services, provisioned datasource + dashboard |
| Tests | pytest + FastAPI TestClient | Kafka/Postgres replaced with fakes — no infrastructure needed |

## How to run

Requirements: Docker with the Compose plugin.

```bash
git clone https://github.com/CalheirosLF/order-events-pipeline.git
cd order-events-pipeline
docker compose up --build        # or: make up
```

Then open:

| Service | URL |
|---|---|
| API docs (Swagger) | http://localhost:8000/docs |
| Grafana (admin / admin) | http://localhost:3000 |
| Prometheus | http://localhost:9090 |

Stop everything with `docker compose down` (or `make down`).

## API examples

Create an order:

```bash
curl -X POST http://localhost:8000/orders \
  -H "Content-Type: application/json" \
  -d '{
        "customer_id": "customer-123",
        "items": [
          {"sku": "SKU-001", "quantity": 2, "unit_price": "49.90"},
          {"sku": "SKU-002", "quantity": 1, "unit_price": "10.00"}
        ]
      }'
# 202 Accepted
# {"order_id":"...","customer_id":"customer-123","total":"109.80","status":"created", ...}
```

Fetch it after the worker processes it (usually within a second):

```bash
curl http://localhost:8000/orders/<order_id>
# {"order_id":"...","status":"processed", ...}
```

Health and metrics:

```bash
curl http://localhost:8000/health
curl http://localhost:8000/metrics
```

## Tests

Unit tests mock the Kafka producer and the database repository, so they run
anywhere with no infrastructure up:

```bash
pip install -r requirements-dev.txt
python -m pytest          # or: make test
```

## Kubernetes

Manifests live in [`k8s/`](k8s/): namespace, ConfigMap, an example Secret
(copy `secret.example.yaml` to `secret.yaml` and fill it in — the real file
is git-ignored), PostgreSQL with a PVC, single-node Kafka in KRaft mode, and
Deployments + Services for the API (2 replicas, health probes, Prometheus
scrape annotations) and the worker.

```bash
# Build and push your images first, updating the image names in
# k8s/api.yaml and k8s/worker.yaml, then:
kubectl apply -f k8s/namespace.yaml
kubectl apply -f k8s/configmap.yaml -f k8s/secret.yaml
kubectl apply -f k8s/postgres.yaml -f k8s/kafka.yaml
kubectl apply -f k8s/api.yaml -f k8s/worker.yaml
kubectl -n order-events port-forward svc/order-api 8000:8000
```

## Project structure

```
order-events-pipeline/
├── api/                  # FastAPI service (HTTP layer)
│   ├── order_api/        #   routes, models, Kafka producer, repository
│   ├── tests/            #   pytest suite with fakes
│   └── Dockerfile
├── worker/               # Kafka consumer service
│   ├── order_worker/     #   consumer loop, event handler, repository
│   ├── tests/
│   └── Dockerfile
├── monitoring/
│   ├── prometheus.yml
│   └── grafana/          # provisioned datasource + dashboard JSON
├── k8s/                  # Kubernetes manifests
├── docs/                 # Grafana dashboard screenshot
├── docker-compose.yml    # full local stack
├── Makefile              # up / down / logs / test
└── requirements-dev.txt  # everything needed to run the tests
```

## Design decisions & what I learned

- **Event-driven write path.** The API never writes to the database; it only
  publishes an event. That keeps intake fast and lets processing scale by
  adding worker replicas (Kafka distributes partitions across the consumer
  group).
- **Idempotent consumer.** Kafka delivers at least once, so the worker
  upserts with `ON CONFLICT (order_id)` and commits offsets manually, only
  after persisting. Redeliveries are harmless.
- **Schema owned by each service.** API and worker each keep their own copy
  of the `order.created` schema and validate independently — the JSON shape
  is the contract, not shared code.
- **Observability from day one.** Both services expose Prometheus metrics
  (request rate/latency, orders created/processed/failed) and Grafana is
  provisioned as code, the same way I monitored services with Grafana at LNCC.
- **KRaft over Zookeeper.** One less moving part locally and in the
  Kubernetes manifests, matching how modern Kafka is deployed.

## About the author

**Lucas Fernandes Calheiros** — Computer Engineering graduate from
Universidade Católica de Petrópolis (UCP). As a scientific-initiation
research fellow at **LNCC** (2020–2022), I built and operated a microservices
architecture with Python, Docker and Kubernetes, messaging with Kafka,
PostgreSQL containers, data-analysis scripts in Python/Jupyter and monitoring
with Grafana. Fluent English.

- LinkedIn: https://www.linkedin.com/in/calheiroslf
