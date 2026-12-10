# Azure Event Hubs como Kafka: decisiones y detalles que importan en producción

## 1. Mapeo de conceptos

| Kafka | Event Hubs | Notas del proyecto |
|---|---|---|
| Cluster | Namespace | `evhns-transit-<env>-xxxx`, endpoint `<ns>.servicebus.windows.net:9093` (SASL_SSL) |
| Topic | Event hub | 9 topics: 3 de negocio + `.retry` y `.dlq` por cada servicio consumidor |
| Partition | Partition | fija en Standard; en Premium/Dedicated se puede **aumentar** (nunca reducir) |
| Consumer group | Consumer group | **distintos**: los de Kafka se autocrean y son de *todo el namespace*; los de Event Hubs (AMQP) se crean por event hub con Terraform/ARM |
| Offset commit | Offset commit | Event Hubs guarda los offsets de Kafka del lado del servicio |

Consecuencias que aplica el código:
* Los consumer groups de Kafka **no** se declaran en Terraform. Solo se declaran los AMQP (`stream-analytics`, `dlq-monitor`).
* Como el group es de alcance namespace, cada propósito usa un nombre único (`trip-service` y `trip-service-retry`).
  Si se reutiliza un nombre en varios topics, un rebalance en uno rebalancea todo.

## 2. Tier: Standard (dev) vs Premium (prod)

| | Standard | Premium |
|---|---|---|
| Endpoint Kafka, Capture, Schema Registry, Private Link | Sí | Sí |
| Particiones por event hub | 32, inmutables | hasta 100, ampliables |
| Retención máx. | 7 días | 90 días |
| Compresión Kafka | no (enviar `none`) | gzip |
| Kafka transactions / Streams | no | preview |
| Aislamiento de recursos | multi-tenant | PUs dedicadas |

`kafka_config.py` usa `KAFKA_COMPRESSION=none` en dev y `gzip` en prod (overlay de kustomize).
Antes de cambiar `partitions` en Standard, el pipeline de infra **bloquea** cualquier plan que borre un event
hub (cambiarlas en Standard recrea el hub y se pierden los datos).

## 3. Configuración del cliente (librdkafka) y por qué

| Propiedad | Valor | Motivo |
|---|---|---|
| `socket.keepalive.enable` | true | el balanceador de Azure cierra TCP inactivo a los 240 s |
| `metadata.max.age.ms`, `connections.max.idle.ms` | 180000 | < 240000 por el mismo motivo (evita "expired batches") |
| `request.timeout.ms` | 60000 | Event Hubs impone un mínimo de 20 s; el default de librdkafka es bajo |
| `message.max.bytes` | 1000000 | por encima de ~1 MB Event Hubs cierra la conexión |
| `acks=all` + `enable.idempotence` | true | durabilidad + sin duplicados por reintentos del productor (soportado) |
| `enable.auto.offset.store=false` | | at-least-once: el offset se guarda **después** de procesar o de "estacionar" en retry/DLQ |
| `group.instance.id` | nombre del pod | static membership: un reinicio no dispara un rebalance completo |
| `partition.assignment.strategy` | cooperative-sticky | rebalances incrementales |
| `session.timeout.ms` / `max.poll.interval.ms` | 30000 / 300000 | `max.poll` > `session`; los delays de retry (≤300 s) caben |

## 4. Autenticación sin secretos

* **Apps**: SASL `OAUTHBEARER` con token de Entra ID (`kafka_config._oauth_cb_factory`), scope
  `https://<ns>.servicebus.windows.net/.default`. En AKS el token viene de **Workload Identity** (ServiceAccount
  federado con una user-assigned identity por servicio).
* **RBAC por topic**: cada identidad tiene `Data Sender`/`Data Receiver` solo sobre los event hubs que usa
  (`identities.tf`). Un notification-service comprometido no puede publicar eventos de viaje.
* **Excepción documentada**: el scaler `kafka` de KEDA lee el lag con un SAS **listen-only** guardado en Key Vault
  y leído por KEDA con su propia identidad federada. Si no quieres SAS en el namespace, pon
  `keda_kafka_scaling_enabled=false`: se desactiva `local_authentication` y escalas por CPU/HPA.

## 5. Ordenamiento, claves y particiones

* `bus.location.v1` usa la key `bus_id`: todas las posiciones de un autobús caen en la misma partición y el mismo
  consumidor, así que el estado del viaje en `trip-service` es local a la partición.
* `trip.events.v1` y `ticketing.events.v1` usan la key `trip_id`: el ciclo de vida y los boletos de un viaje
  quedan ordenados.
* Nº de particiones = paralelismo máximo por consumer group. Por eso `maxReplicaCount` de KEDA ≤ particiones.
* Cuidado con las *hot partitions*: una key muy activa satura una partición. Se mide con `IncomingMessages` por
  partición en Grafana.

## 6. Entrega "efectivamente una vez" sin transacciones

En Standard no hay transacciones Kafka, así que la idempotencia se construye por capas:
1. Productor idempotente: no hay duplicados por reintento de red.
2. **IDs deterministas** (`make_event(..., dedup_key=...)` → UUIDv5): si trip-service reprocesa una posición
   tras un crash, emite el **mismo** id de evento.
3. Los consumidores descartan ids ya vistos (`RecentIds`). En producción esto se complementa con upserts o
   constraints únicos en la base de datos del servicio.

## 7. Otras capacidades de Event Hubs usadas

* **Capture** de `bus.location.v1` a ADLS Gen2 en Avro (analítica/ML sin consumidor adicional).
* **Schema Registry**: schema group `transit-contracts` con compatibilidad Backward (los contratos de v1 son
  aditivos; un cambio incompatible implica un topic `v2`).
* **Log compaction**: ejemplo en Bicep, `bus.location.latest.v1` (`cleanupPolicy: Compact`) guarda la última
  posición por autobús.
* **Private Endpoint** + zona `privatelink.servicebus.windows.net`; en prod `public_network_access=false`.
* **Diagnostic settings** (`allLogs`: incluye `KafkaCoordinatorLogs` y `KafkaUserErrorLogs`) hacia Log Analytics.
