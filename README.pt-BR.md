# Order Events Pipeline

[![Python](https://img.shields.io/badge/Python-3.12-blue)](https://www.python.org/)
[![FastAPI](https://img.shields.io/badge/FastAPI-0.115-009688)](https://fastapi.tiangolo.com/)
[![Kafka](https://img.shields.io/badge/Apache%20Kafka-KRaft-black)](https://kafka.apache.org/)
[![Docker](https://img.shields.io/badge/Docker-Compose-2496ED)](https://docs.docker.com/compose/)
[![Kubernetes](https://img.shields.io/badge/Kubernetes-manifests-326CE5)](https://kubernetes.io/)

> 🇺🇸 [Read in English](README.md)

Demonstração de microsserviços orientados a eventos, construída com a stack
com a qual trabalhei como bolsista de iniciação científica no **LNCC**
(Laboratório Nacional de Computação Científica): **Python, Docker,
Kubernetes, Kafka, PostgreSQL e Grafana**.

Um serviço em FastAPI recebe pedidos via HTTP e publica eventos
`order.created` no Kafka. Um worker separado consome esses eventos, persiste
no PostgreSQL e marca os pedidos como processados. O Prometheus coleta
métricas dos dois serviços e o Grafana as visualiza com um dashboard já
provisionado.

![Dashboard do Grafana: pedidos criados, processados e fila drenando](docs/grafana-dashboard.png)

*Dashboard do Grafana durante um teste de carga local de 5 minutos: 345 pedidos criados e processados a ~1 pedido/segundo, zero eventos com falha, fila de volta a zero.*

## Arquitetura

```mermaid
flowchart LR
    client([Cliente]) -->|POST /orders| api[API de Pedidos<br/>FastAPI]
    api -->|evento order.created| kafka[(Apache Kafka<br/>KRaft)]
    kafka --> worker[Worker de Pedidos<br/>consumidor Kafka]
    worker -->|upsert do pedido| pg[(PostgreSQL)]
    client -->|GET /orders/id| api
    api -->|leitura| pg
    prom[Prometheus] -->|coleta /metrics| api
    prom -->|coleta /metrics| worker
    grafana[Grafana] --> prom
```

**Fluxo:** o `POST /orders` valida o payload com Pydantic, publica um evento
e retorna `202 Accepted` na hora. O worker consome o evento, valida de novo
com a própria cópia do schema e persiste com status `processed`. Depois, o
`GET /orders/{id}` lê o pedido processado.

## Stack

| Camada | Tecnologia | Por quê |
|---|---|---|
| API HTTP | FastAPI + Pydantic | Validação tipada e documentação OpenAPI automática; camada HTTP do serviço de API |
| Mensageria | Apache Kafka (KRaft, sem Zookeeper) | Desacopla a entrada de pedidos do processamento; entrega at-least-once |
| Worker | Python + kafka-python-ng | Commit manual de offsets após persistir |
| Banco de dados | PostgreSQL 16 | Itens em JSONB + upserts idempotentes (`ON CONFLICT`) |
| Containers | Docker + Docker Compose | Um comando sobe a stack inteira |
| Orquestração | Manifestos Kubernetes em `k8s/` | Deployments, Services, ConfigMap/Secret, probes, limites de recursos |
| Observabilidade | Prometheus + Grafana | Métricas dos dois serviços, datasource e dashboard provisionados |
| Testes | pytest + TestClient do FastAPI | Kafka/Postgres substituídos por fakes — sem infraestrutura |

## Como rodar

Pré-requisito: Docker com o plugin Compose.

```bash
git clone https://github.com/CalheirosLF/order-events-pipeline.git
cd order-events-pipeline
docker compose up --build        # ou: make up
```

Depois, acesse:

| Serviço | URL |
|---|---|
| Documentação da API (Swagger) | http://localhost:8000/docs |
| Grafana (admin / admin) | http://localhost:3000 |
| Prometheus | http://localhost:9090 |

Para parar tudo: `docker compose down` (ou `make down`).

## Exemplos de uso da API

Criar um pedido:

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

Consultar depois que o worker processar (geralmente em menos de um segundo):

```bash
curl http://localhost:8000/orders/<order_id>
# {"order_id":"...","status":"processed", ...}
```

Saúde e métricas:

```bash
curl http://localhost:8000/health
curl http://localhost:8000/metrics
```

## Testes

Os testes unitários mockam o produtor Kafka e o repositório do banco, então
rodam em qualquer lugar, sem infraestrutura:

```bash
pip install -r requirements-dev.txt
python -m pytest          # ou: make test
```

## Kubernetes

Os manifestos ficam em [`k8s/`](k8s/): namespace, ConfigMap, um Secret de
exemplo (copie `secret.example.yaml` para `secret.yaml` e preencha — o
arquivo real está no `.gitignore`), PostgreSQL com PVC, Kafka single-node em
modo KRaft e Deployments + Services da API (2 réplicas, probes de saúde,
annotations de coleta do Prometheus) e do worker.

```bash
# Primeiro faça build e push das imagens, ajustando os nomes em
# k8s/api.yaml e k8s/worker.yaml. Depois:
kubectl apply -f k8s/namespace.yaml
kubectl apply -f k8s/configmap.yaml -f k8s/secret.yaml
kubectl apply -f k8s/postgres.yaml -f k8s/kafka.yaml
kubectl apply -f k8s/api.yaml -f k8s/worker.yaml
kubectl -n order-events port-forward svc/order-api 8000:8000
```

## Estrutura do projeto

```
order-events-pipeline/
├── api/                  # Serviço FastAPI (camada HTTP)
│   ├── order_api/        #   rotas, modelos, produtor Kafka, repositório
│   ├── tests/            #   suíte pytest com fakes
│   └── Dockerfile
├── worker/               # Serviço consumidor Kafka
│   ├── order_worker/     #   loop do consumidor, handler, repositório
│   ├── tests/
│   └── Dockerfile
├── monitoring/
│   ├── prometheus.yml
│   └── grafana/          # datasource provisionado + dashboard JSON
├── k8s/                  # Manifestos Kubernetes
├── docs/                 # Print do dashboard do Grafana
├── docker-compose.yml    # stack local completa
├── Makefile              # up / down / logs / test
└── requirements-dev.txt  # tudo o que os testes precisam
```

## Decisões de design e o que aprendi

- **Escrita orientada a eventos.** A API nunca escreve no banco; ela só
  publica um evento. Isso mantém a entrada rápida e permite escalar o
  processamento adicionando réplicas do worker (o Kafka distribui as
  partições entre os membros do consumer group).
- **Consumidor idempotente.** O Kafka entrega pelo menos uma vez, então o
  worker faz upsert com `ON CONFLICT (order_id)` e commita os offsets
  manualmente, só depois de persistir. Reentregas são inofensivas.
- **Schema de cada serviço.** API e worker mantêm cada um a sua cópia do
  schema `order.created` e validam de forma independente — o contrato é o
  formato JSON, não código compartilhado.
- **Observabilidade desde o início.** Os dois serviços expõem métricas
  Prometheus (taxa/latência de requisições, pedidos criados/processados/
  com falha) e o Grafana é provisionado como código, do mesmo jeito que eu
  monitorava serviços com Grafana no LNCC.
- **KRaft em vez de Zookeeper.** Uma peça a menos localmente e nos
  manifestos Kubernetes, acompanhando como o Kafka moderno é implantado.

## Sobre o autor

**Lucas Fernandes Calheiros** — Engenheiro de Computação formado pela
Universidade Católica de Petrópolis (UCP). Como bolsista de iniciação
científica no **LNCC** (2020–2022), construí e operei uma arquitetura de
microsserviços com Python, Docker e Kubernetes, mensageria com Kafka,
containers PostgreSQL, scripts de análise de dados em Python/Jupyter e
monitoramento com Grafana. Inglês fluente.

- LinkedIn: https://www.linkedin.com/in/calheiroslf
