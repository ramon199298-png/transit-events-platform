# Arquitectura

```mermaid
flowchart LR
  subgraph AKS["AKS (Workload Identity, KEDA, ArgoCD)"]
    SIM[bus-location-simulator]
    TRIP[trip-service]
    TKT[ticketing-service<br/>REST + consumer]
    NOTIF[notification-service]
    RPL[dlq-replayer Job]
  end
  subgraph EH["Event Hubs namespace (Kafka :9093, Private Endpoint)"]
    LOC[(bus.location.v1<br/>key=bus_id)]
    TRIPS[(trip.events.v1<br/>key=trip_id)]
    TICK[(ticketing.events.v1<br/>key=trip_id)]
    R[(svc.retry)]
    D[(svc.dlq)]
  end
  SIM --> LOC --> TRIP --> TRIPS
  TRIPS --> TKT --> TICK
  TRIPS --> NOTIF
  TICK --> NOTIF
  NOTIF -- transient --> R --> NOTIF
  NOTIF -- permanent / exhausted --> D
  D --> FN[Azure Function<br/>dlq-monitor AMQP] --> TEAMS[Teams / App Insights]
  D --> RPL --> R
  LOC -. Capture Avro .-> ADLS[(ADLS Gen2)]
  KV[Key Vault] -. SAS listen-only .-> KEDA[KEDA kafka scaler]
  KEDA -. lag .-> TRIP & NOTIF
```

## Flujos de entrega
```mermaid
flowchart LR
  PR[PR] --> CI[ci: ruff, pytest, Kafka integration, SonarQube, tf validate, checkov, bicep build, kubeconform, trivy]
  CI --> MAIN[merge main]
  MAIN --> B[build + push ACR dev] --> G1[commit k8s/overlays/dev] --> A1[ArgoCD dev] --> S1[smoke test]
  S1 --> APP{{aprobación production}} --> IMP[az acr import a ACR prod] --> G2[commit k8s/overlays/prod] --> A2[ArgoCD prod] --> S2[smoke test]
```
