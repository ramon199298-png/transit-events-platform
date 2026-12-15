# Transit Events Platform — Event-driven en Azure Event Hubs (Kafka) + AKS + GitOps

Arquitectura event-driven en tiempo real para una operadora de autobuses: **ticketing**, **viajes** y
**ubicación GPS de autobuses**. Los microservicios se comunican con **productores y consumidores Kafka**
sobre el **endpoint Kafka de Azure Event Hubs**. Incluye topics, particiones, consumer groups, reintentos y
dead-letter topics. La infraestructura está en **Terraform + Bicep/ARM** y el despliegue usa **GitHub Actions**
(con un equivalente en **Azure Pipelines**) más **ArgoCD** sobre **AKS**.

```
 GPS (simulador) ──► bus.location.v1 ──► trip-service ──► trip.events.v1 ──┬──► ticketing-service ──► ticketing.events.v1
   key=bus_id        16-32 part.         (consumer+       key=trip_id     │    (REST + consumer)       key=trip_id
                     Capture→ADLS         producer)                        └──► notification-service ◄──────┘
                                                                                 │  falla transitoria
                                                                                 ▼
                                               notification-service.retry ──► (delay 10s/60s/300s) ──► reintento
                                                                                 │  agotado / error permanente
                                                                                 ▼
                                               notification-service.dlq ──► Azure Function (alerta Teams + KQL)
                                                                         └─► dlq-replayer (Job K8s) ─► .retry

 bus.location + trip.events + ticketing.events ──► metrics-aggregator (consumer group propio, ventanas de 1 min)
                                                     └─► OpenTelemetry ─► App Insights ─► Workbook "Transit operations"
                                                                                        └─► alertas: retraso > 15 min, bus sin GPS > 5 min
```

## Qué demuestra (mapeado a tu experiencia)

| Experiencia | Dónde está en el repo |
|---|---|
| Productores/consumidores Kafka: topics, particiones, consumer groups | `src/transit/producer.py`, `consumer.py`, `kafka_config.py`, `topics.py` |
| Reintentos y dead-letter topics | `consumer.py` (inline → `.retry` con delay → `.dlq`), `services/dlq_replayer.py` |
| Eventos de ticketing, viajes y ubicación entre microservicios | `src/transit/services/*` |
| Azure Event Hubs (Kafka endpoint, tiers, Capture, Schema Registry, Private Link, RBAC por topic) | `infra/terraform/modules/eventhubs`, `stack/eventhubs.tf`, `stack/identities.tf` |
| Terraform + Bicep/ARM para que los equipos creen sus recursos | `infra/terraform/**`, `infra/bicep/modules/eventhub-topic.bicep` (self-service), `infra/bicep/arm/` |
| Docker, ACR, AKS, Kubernetes | `Dockerfile`, `stack/aks.tf`, `k8s/**` |
| GitOps con ArgoCD | `gitops/argocd/*`, `k8s/overlays/*` |
| CI/CD a producción con GitHub Actions | `.github/workflows/*` |
| Pipelines YAML multi-stage en Azure Pipelines / Azure Repos | `azure-pipelines/*` |
| SonarQube | `sonar-project.properties`, job `sonarqube` en `ci.yml`, tareas en `app-pipeline.yml` |
| Python/Bash + Azure Functions | `functions/dlq_monitor`, `scripts/*.sh` |
| Key Vault, Managed Identities, Private Endpoints | `stack/keyvault.tf`, `stack/identities.tf` (Workload Identity), `stack/network.tf` |
| Azure Monitor, Log Analytics (KQL), App Insights, Grafana, alertas | `stack/monitoring.tf`, `docs/kql-queries.md`, `docs/grafana/` |

## Métricas de negocio y application logs

- **`metrics-aggregator`** (`src/transit/services/metrics_aggregator.py`): consumer group propio sobre los 3 topics
  de negocio (fan-out, solo permisos de *receive*). Calcula retraso por ruta, % de puntualidad, boletos/min,
  ingresos y segundos sin GPS por autobús, y los exporta con OpenTelemetry a Application Insights.
- **Workbook "Transit operations"** + alertas `route-delay` y `bus-silent`: `infra/terraform/stack/metrics.tf`.
- **Application logs**: JSON en stdout → Container Insights (`ContainerLogV2`) y, con el Secret `appinsights`,
  OpenTelemetry → App Insights `traces`. Consultas en [`docs/kql-queries.md`](docs/kql-queries.md).
- Sin servicios de pago nuevos: reutiliza App Insights y Log Analytics (con tope diario de ingesta en dev).

## Arranque rápido (local, sin Azure)

```bash
pip install -e ".[dev]"
pytest                               # 20 tests: lógica retry/DLT + flujo end-to-end completo

docker compose -f local/docker-compose.yml up --build                   # Kafka KRaft + 4 servicios
docker compose -f local/docker-compose.yml --profile ui up -d kafka-ui  # http://localhost:8081

# comprar un boleto (sin contact → acabará en notification-service.dlq)
curl -X POST localhost:8000/tickets -H 'content-type: application/json' \
  -d '{"trip_id":"R1-BUS-001","passenger_id":"p1","fare_mxn":450,"contact":"ana@example.com"}'

pytest -m integration tests/integration   # contra el broker real

# inspeccionar / reprocesar el DLT
docker compose -f local/docker-compose.yml run --rm -e SERVICE_NAME=dlq-replayer \
  -e DLQ_SERVICE=notification-service -e DRY_RUN=true notification-service
```

El mismo código corre contra Event Hubs con solo cambiar variables:
`KAFKA_MODE=eventhubs-oauth`, `EVENTHUBS_NAMESPACE_FQDN=<ns>.servicebus.windows.net` (en AKS, Workload Identity
inyecta la identidad). Ver `docs/event-hubs-kafka-notes.md`.

## Despliegue en Azure

Guía paso a paso: **[docs/setup-azure.md](docs/setup-azure.md)**: bootstrap del state con Bicep, OIDC, environments
de GitHub, ArgoCD y el primer release.

## Estructura

```
src/transit/            librería común + 5 microservicios (un solo contenedor, SERVICE_NAME elige el proceso)
tests/unit              retry/DLT, servicios, config Event Hubs, flujo E2E con broker en memoria
tests/integration       roundtrip contra Kafka real (CI usa un service container)
local/                  docker compose (Kafka KRaft) + catálogo de topics
infra/terraform/        stack (dev/prod por tfvars) + módulos eventhubs y workload_identity
infra/bicep/            bootstrap del tfstate, módulo self-service de topics, ejemplo de equipo, ARM compilado
functions/dlq_monitor   Azure Function (Python, trigger AMQP) que alerta por cada evento en un DLQ
k8s/                    kustomize base + overlays dev/prod, KEDA (escala por lag), Job del replayer
gitops/argocd/          AppProject + Applications
.github/workflows/      ci, infra, release (dev → aprobación → prod), topics-bicep, dlq-replay
azure-pipelines/        equivalentes multi-stage para Azure DevOps
docs/                   arquitectura, notas Event Hubs/Kafka, runbook DLQ, KQL, guía de entrevista
```
