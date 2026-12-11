.PHONY: up down logs test test-docker ps

## Start the full stack (API, worker, Kafka, Postgres, Prometheus, Grafana)
up:
	docker compose up --build -d
	@echo "API:        http://localhost:8000/docs"
	@echo "Grafana:    http://localhost:3000 (admin/admin)"
	@echo "Prometheus: http://localhost:9090"

## Stop the stack (add -v manually if you also want to drop the volumes)
down:
	docker compose down

## Follow logs from all services
logs:
	docker compose logs -f

## Show running services
ps:
	docker compose ps

## Run unit tests locally (needs: pip install -r requirements-dev.txt)
test:
	python -m pytest

## Run unit tests in a throwaway container (no local Python setup needed)
test-docker:
	docker run --rm -v "$(PWD):/src" -w /src python:3.12-slim \
		sh -c "pip install -q -r requirements-dev.txt && python -m pytest"
