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
