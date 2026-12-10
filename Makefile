.PHONY: install test lint up down integration dlq-inspect tf-validate bicep k8s
install:
	@python -c 'import sys; sys.exit(0 if sys.version_info >= (3, 11) else "Python 3.11+ requerido (tienes %s). brew install python@3.12 y recrea el venv con python3.12" % sys.version.split()[0])'
	python -m pip install --upgrade pip
	python -m pip install -e ".[dev]"
lint:         ; ruff check src tests && ruff format --check src tests
test:         ; pytest
up:           ; docker compose -f local/docker-compose.yml up --build -d
down:         ; docker compose -f local/docker-compose.yml down -v
integration:  ; KAFKA_MODE=local KAFKA_BOOTSTRAP_SERVERS=localhost:9092 pytest -m integration tests/integration
dlq-inspect:  ; docker compose -f local/docker-compose.yml run --rm -e SERVICE_NAME=dlq-replayer -e DLQ_SERVICE=notification-service -e DRY_RUN=true notification-service
tf-validate:  ; terraform -chdir=infra/terraform/stack init -backend=false && terraform -chdir=infra/terraform/stack validate
bicep:        ; for f in infra/bicep/*/*.bicep; do az bicep build --file $$f --outdir infra/bicep/arm; done
k8s:          ; kustomize build k8s/overlays/dev >/dev/null && kustomize build k8s/overlays/prod >/dev/null && echo ok
