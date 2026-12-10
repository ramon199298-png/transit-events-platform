# Guía para defender el proyecto en entrevista (Kafka + Event Hubs)

## Pitch de 60 segundos
"Diseñé una arquitectura event-driven para una operadora de autobuses: ubicación GPS, viajes y boletos fluyen
como eventos entre microservicios sobre el endpoint Kafka de Azure Event Hubs. Los topics se particionan por
`bus_id` y `trip_id` para garantizar orden donde importa. Los consumidores son at-least-once, con reintentos inline,
un retry topic con backoff y un dead-letter topic **por servicio**, monitoreado con una Azure Function y
reprocesable con un Job. Todo se aprovisiona con Terraform, y los equipos crean sus propios topics con un módulo
Bicep. Corre en AKS con Workload Identity (sin secretos), KEDA escala por lag y se despliega por GitOps con ArgoCD
desde GitHub Actions o Azure Pipelines, con aprobación manual a producción."

## Preguntas típicas y respuesta corta

**¿Cómo eliges el número de particiones?** Son el paralelismo máximo por consumer group y en Standard no se pueden
cambiar. Las calculo con throughput pico / throughput por consumidor, más margen. GPS es el topic con más volumen,
así que tiene más particiones. En prod se usa Premium para poder ampliarlas.

**¿Cómo garantizas el orden?** Con la clave de partición: `bus_id` para las posiciones y `trip_id` para viajes y
boletos. El orden solo existe dentro de una partición. El productor idempotente con `max.in.flight ≤ 5` lo preserva
aunque haya reintentos.

**¿At-least-once o exactly-once?** At-least-once: el offset se guarda después de procesar
(`enable.auto.offset.store=false`). Los duplicados se neutralizan con ids de evento deterministas (UUIDv5) más
deduplicación en el consumidor y escrituras idempotentes. En Standard no hay transacciones; en Premium están en preview.

**¿Por qué un retry topic y no reintentar en el consumidor?** Un reintento largo bloquea la partición y supera
`max.poll.interval.ms`, lo que provoca rebalances en cascada. El retry topic desacopla: el flujo principal sigue y el
reintento ocurre con delay en otro consumer group.

**¿Por qué un DLQ por servicio y no por topic?** Si dos servicios consumen `trip.events.v1` y solo uno falla,
reinyectar en el topic original duplicaría eventos para el otro. Por eso el replay va a `<servicio>.retry`.

**¿Diferencia entre consumer groups de Kafka y de Event Hubs?** Los de Kafka se autocrean, tienen alcance de
namespace y no se ven en el portal. Los de Event Hubs (AMQP) se crean por event hub con IaC. Usé ambos: Kafka para
los microservicios y AMQP (`dlq-monitor`) para la Function.

**¿Cómo autenticas sin secretos?** OAUTHBEARER con tokens de Entra ID vía Workload Identity, una identidad por
servicio y RBAC `Data Sender`/`Data Receiver` **por event hub**. La única excepción es KEDA (SAS listen-only en
Key Vault), y la justifico.

**Problemas reales con Event Hubs + librdkafka.** Conexiones cerradas por inactividad a los 240 s ("expired
batches"): se resuelven con keepalive y `connections.max.idle.ms`/`metadata.max.age.ms` < 240 s.
`request.timeout.ms` bajo genera timeouts, así que lo subí a 60 s. Mensajes de más de ~1 MB cierran la conexión.
La compresión no se soporta en Standard.

**¿Cómo escalas consumidores?** KEDA con el scaler `kafka` por lag del consumer group, con
`maxReplicaCount ≤ particiones`.

**¿Cómo despliegas a prod de forma segura?** Construyo la imagen una vez y promuevo el mismo tag (`az acr import`).
El commit GitOps queda detrás de un environment con aprobación, ArgoCD sincroniza, hay smoke test dentro del clúster
y el rollback es un `git revert`. Además, el pipeline de infra bloquea los planes que borran un event hub.

**¿Qué observas?** Las métricas `IncomingMessages` de los DLQ, `ThrottledRequests` y `ServerErrors` (con
alertas), los logs Kafka del namespace (`KafkaUserErrorLogs`, `KafkaCoordinatorLogs`), los logs JSON de los pods en
Log Analytics con KQL y App Insights vía OpenTelemetry.

## Siguientes pasos que puedes mencionar
Serialización Avro con Schema Registry, estado de trip-service en Redis, Geo-DR/geo-replication en Premium, tests de
carga (k6/kafka-producer-perf-test) para dimensionar PUs y particiones, y políticas de Azure Policy para exigir
Private Link.
