# Consultas KQL (Log Analytics / Application Insights)

### Eventos estacionados en retry / DLQ por servicio (logs JSON de los pods)
```kusto
ContainerLogV2
| where PodNamespace == "transit"
| extend log = parse_json(tostring(LogMessage))
| where tostring(log.msg) startswith "routed to "
| extend destination = extract(@"routed to (\S+)", 1, tostring(log.msg)),
         error = extract(@"error=(\S+)", 1, tostring(log.msg))
| summarize count() by bin(TimeGenerated, 5m), tostring(log.service), destination, error
| render timechart
```

### Eventos en DLQ por servicio y error (Function dlq-monitor → App Insights)
```kusto
traces
| where message == "dead_letter"
| extend d = customDimensions
| summarize events = count(), sample = any(tostring(d.error_message))
    by service = tostring(d.service), error_type = tostring(d.error_type), event_type = tostring(d.event_type)
| order by events desc
```

### Throughput y throttling de Event Hubs por topic
```kusto
AzureMetrics
| where ResourceProvider == "MICROSOFT.EVENTHUB"
| where MetricName in ("IncomingMessages", "OutgoingMessages", "ThrottledRequests", "ServerErrors")
| summarize Total = sum(Total) by bin(TimeGenerated, 5m), MetricName
| render timechart
```

### Errores de clientes Kafka (autenticación, autorización, request inválido)
```kusto
AZMSKafkaUserErrorLogs
| summarize count() by bin(TimeGenerated, 15m), TypeOfError, ClientId, EventhubName = Topic
```

### Rebalances de consumer groups (coordinación Kafka)
```kusto
AZMSKafkaCoordinatorLogs
| where Operation has "Rebalance" or Message has "rebalance"
| summarize rebalances = count() by bin(TimeGenerated, 15m), ConsumerGroup
```

### Latencia de la API de ticketing (App Insights + OpenTelemetry)
```kusto
requests
| where cloud_RoleName == "ticketing-service"
| summarize p50 = percentile(duration, 50), p95 = percentile(duration, 95), errors = countif(success == false)
    by bin(timestamp, 5m)
```

> Los nombres de las tablas resource-specific (`AZMSKafka*`) dependen de que el diagnostic setting use el modo
> resource-specific. Si usas el modo AzureDiagnostics, filtra `AzureDiagnostics | where Category == "KafkaUserErrorLogs"`.

---

## Pipeline de métricas de negocio (metrics-aggregator → App Insights)

`metrics-aggregator` lee los 3 topics de negocio con su **propio consumer group** (fan-out de Kafka:
no le quita eventos a trip/ticketing/notification) y publica métricas OpenTelemetry en Application
Insights. El Workbook **"Transit operations (dev)"** (Terraform, `infra/terraform/stack/metrics.tf`)
usa estas mismas consultas; su URL sale en `terraform output operations_workbook_url`.

| Métrica | Tipo | Dimensiones |
|---|---|---|
| `transit.trip.delay_seconds` | histograma | route_id |
| `transit.trip.stop_arrivals` | contador | route_id, on_time |
| `transit.trips.completed` | contador | route_id |
| `transit.tickets` | contador | status |
| `transit.revenue_mxn` | contador | — |
| `transit.bus.positions` | contador | route_id |
| `transit.bus.silence_seconds` | gauge | bus_id, route_id |

Alertas nuevas: `alert-transit-dev-route-delay` (retraso promedio de una ruta > 15 min) y
`alert-transit-dev-bus-silent` (un autobús sin GPS > 5 min).

### Retraso promedio por ruta
```kusto
customMetrics
| where name == "transit.trip.delay_seconds"
| extend route = tostring(customDimensions.route_id)
| summarize avg_delay_min = round(sum(valueSum) / sum(valueCount) / 60.0, 1) by bin(timestamp, 1m), route
| render timechart
```

### Puntualidad (% de llegadas con retraso <= 2 min)
```kusto
customMetrics
| where name == "transit.trip.stop_arrivals"
| extend route = tostring(customDimensions.route_id), is_on_time = tostring(customDimensions.on_time)
| summarize arrivals = sum(valueSum), on_time_arrivals = sumif(valueSum, is_on_time == "true") by route
| extend on_time_pct = round(100.0 * on_time_arrivals / arrivals, 1)
```

### Boletos por minuto e ingresos
```kusto
customMetrics
| where name in ("transit.tickets", "transit.revenue_mxn")
| summarize total = sum(valueSum) by bin(timestamp, 1m), name, status = tostring(customDimensions.status)
| render timechart
```

### Autobuses en silencio (sin GPS)
```kusto
customMetrics
| where name == "transit.bus.silence_seconds" and timestamp > ago(10m)
| summarize arg_max(timestamp, value) by bus = tostring(customDimensions.bus_id)
| order by value desc
```

### Resumen por ventana de 1 minuto (sin App Insights: sale en los logs del pod)
```kusto
ContainerLogV2
| where PodNamespace == "transit" and ContainerName == "app"
| extend log = parse_json(tostring(LogMessage))
| where tostring(log.service) == "metrics-aggregator" and tostring(log.msg) startswith "window summary "
| extend w = parse_json(substring(tostring(log.msg), strlen("window summary ")))
| project TimeGenerated, revenue = todouble(w.revenue_mxn), tickets = w.tickets, routes = w.routes, active_buses = toint(w.active_buses)
```

## Application logs

Todos los servicios escriben **JSON en stdout** (`ts, level, service, logger, msg`). Hay dos caminos:

1. **Container Insights → Log Analytics `ContainerLogV2`** (siempre activo, add-on `oms_agent` de AKS).
2. **OpenTelemetry → App Insights `traces`** cuando existe el Secret `appinsights` (lo crea `scripts/deploy-dev.sh`).

### Errores y warnings por servicio
```kusto
ContainerLogV2
| where PodNamespace == "transit"
| extend log = parse_json(tostring(LogMessage))
| where tostring(log.level) in ("WARNING", "ERROR")
| summarize count() by bin(TimeGenerated, 5m), service = tostring(log.service), level = tostring(log.level)
| render timechart
```

### Seguir un evento de punta a punta (por id de CloudEvent o trip_id)
```kusto
let needle = "<event-id o trip_id>";
ContainerLogV2
| where PodNamespace == "transit" and LogMessage has needle
| extend log = parse_json(tostring(LogMessage))
| project TimeGenerated, service = tostring(log.service), level = tostring(log.level), msg = tostring(log.msg), PodName
| order by TimeGenerated asc
```

### Logs de aplicación en App Insights (OpenTelemetry)
```kusto
traces
| where cloud_RoleName in ("trip-service", "ticketing-service", "notification-service", "metrics-aggregator")
| summarize count() by bin(timestamp, 5m), cloud_RoleName, severityLevel
| render timechart
```
