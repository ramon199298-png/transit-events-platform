# Least privilege at *topic* level: each service can only send to / receive from the exact
# event hubs it uses. A compromised notification-service cannot publish fake trip events.

locals {
  hub          = module.eventhubs.hub_ids
  sender       = "Azure Event Hubs Data Sender"
  receiver     = "Azure Event Hubs Data Receiver"
  receive_from = { for k, v in local.hub : k => { scope = v, role = local.receiver } }
  send_to      = { for k, v in local.hub : k => { scope = v, role = local.sender } }

  service_permissions = {
    "bus-location-simulator" = [local.send_to["bus.location.v1"]]

    "trip-service" = [
      local.receive_from["bus.location.v1"],
      local.send_to["trip.events.v1"],
      local.send_to["trip-service.retry"], local.receive_from["trip-service.retry"],
      local.send_to["trip-service.dlq"],
    ]

    "ticketing-service" = [
      local.send_to["ticketing.events.v1"],
      local.receive_from["trip.events.v1"],
      local.send_to["ticketing-service.retry"], local.receive_from["ticketing-service.retry"],
      local.send_to["ticketing-service.dlq"],
    ]

    "notification-service" = [
      local.receive_from["trip.events.v1"],
      local.receive_from["ticketing.events.v1"],
      local.send_to["notification-service.retry"], local.receive_from["notification-service.retry"],
      local.send_to["notification-service.dlq"],
    ]

    # Analytics: read-only fan-out of the three business topics (own consumer group, no retry/DLQ).
    "metrics-aggregator" = [
      local.receive_from["bus.location.v1"],
      local.receive_from["trip.events.v1"],
      local.receive_from["ticketing.events.v1"],
    ]

    # Operational job: drains a DLQ and re-injects into that service's retry topic.
    "dlq-replayer" = concat(
      [for svc in local.consuming_services : local.receive_from["${svc}.dlq"]],
      [for svc in local.consuming_services : local.send_to["${svc}.retry"]],
    )
  }
}

module "service_identity" {
  source   = "../modules/workload_identity"
  for_each = local.service_permissions

  name                = "id-${each.key}-${var.environment}"
  resource_group_name = azurerm_resource_group.this.name
  location            = var.location
  oidc_issuer_url     = azurerm_kubernetes_cluster.this.oidc_issuer_url
  k8s_namespace       = local.k8s_ns
  service_account     = each.key
  role_assignments = concat(each.value, [
    { scope = azurerm_application_insights.this.id, role = "Monitoring Metrics Publisher" },
  ])
  tags = local.tags
}

# KEDA operator (AKS add-on runs it in kube-system) reads the listen-only SAS from Key Vault.
module "keda_identity" {
  source = "../modules/workload_identity"
  count  = var.keda_kafka_scaling_enabled ? 1 : 0

  name                = "id-keda-${var.environment}"
  resource_group_name = azurerm_resource_group.this.name
  location            = var.location
  oidc_issuer_url     = azurerm_kubernetes_cluster.this.oidc_issuer_url
  k8s_namespace       = "kube-system"
  service_account     = "keda-operator"
  role_assignments = [
    { scope = azurerm_key_vault.this.id, role = "Key Vault Secrets User" },
  ]
  tags = local.tags
}
