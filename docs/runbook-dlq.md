# Runbook: mensajes en un dead-letter topic

**Disparador:** alerta `alert-transit-<env>-dlq-incoming`, un mensaje de la Function `dlq-monitor` en Teams o
la alerta `retry-storm`.

## Cómo llega un mensaje al DLQ

1. El handler falla con `TransientError`, timeout o conexión: se hacen 2 reintentos *inline* con backoff exponencial.
2. Si sigue fallando, el mensaje se copia a `<servicio>.retry` con `x-attempt=1` y `x-not-before-ms=now+delay`.
   El offset original avanza **solo después** de que el broker confirmó la copia.
3. El consumer `<servicio>-retry` pausa la partición hasta `x-not-before`, reprocesa y, si falla otra vez, publica
   con `attempt+1`.
4. Cuando `attempt > MAX_RETRY_ATTEMPTS`, o si el error es `PermanentError` (payload inválido, regla de negocio,
   JSON corrupto), el mensaje va a `<servicio>.dlq` **con sus bytes originales** y headers forenses:
   `x-original-topic/partition/offset`, `x-error-type`, `x-error-message`, `x-failed-by`, `x-failed-at-ms`.

## Pasos

1. **Dimensionar** (no cambia nada): en GitHub Actions ejecuta `dlq-replay` con `dry_run=true`. El reporte agrupa
   los mensajes por `x-error-type`.
   KQL: ver `docs/kql-queries.md` → "Eventos en DLQ por servicio y error".
2. **Clasificar**:
   * `TransientError` / `ConnectionError`: la dependencia ya se recuperó → se reprocesa.
   * `PermanentError`: un dato o un bug. **No** se reprocesa hasta desplegar el fix o corregir el dato en el origen.
3. **Reprocesar**: `dlq-replay` con `dry_run=false` y `filter_error_type=TransientError`.
   El replayer publica en `<servicio>.retry` (nunca en el topic original, para no duplicar eventos en los demás
   consumer groups) y hace commit del DLQ mensaje por mensaje.
4. **Verificar**: `IncomingMessages` del DLQ vuelve a 0 y en los logs aparece `succeeded on retry attempt`.
5. **Postmortem** si fue `PermanentError` de un productor: corregir el contrato o la validación en el origen.

## Anti-patrones que este diseño evita

* Reintentar en un bucle infinito dentro del consumidor: bloquea la partición y dispara rebalances por `max.poll.interval.ms`.
* Hacer commit del offset antes de estacionar el mensaje: se pierde el mensaje si el pod muere.
* Un DLQ compartido por todos los servicios: no se sabe quién debe actuar y el replay duplica eventos.
