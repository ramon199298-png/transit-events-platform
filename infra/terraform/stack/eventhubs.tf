# ---------------------------------------------------------------------------------------------
# Topic catalogue (single source of truth; local/create-topics.sh mirrors it for docker compose)
#
#   topic                       key        why this partition count
#   bus.location.v1             bus_id     highest volume (GPS every few s per bus); ordering per bus
#   trip.events.v1              trip_id    lifecycle per trip must be ordered
#   ticketing.events.v1         trip_id    tickets of a trip ordered together (expire on trip end)
#   <service>.retry / .dlq      original   per consuming service, so a failure never re-delivers
#                                          to other services' consumer groups
# ---------------------------------------------------------------------------------------------
locals {
  consuming_services = ["trip-service", "ticketing-service", "notification-service"]

  business_topics = {
    "bus.location.v1" = {
      partitions           = var.partitions.bus_location
      retention_days       = 1
      capture_enabled      = var.capture_enabled  # raw GPS archived to ADLS (Avro) for analytics/ML
      amqp_consumer_groups = ["stream-analytics"] # non-Kafka reader example
    }
    "trip.events.v1" = {
      partitions     = var.partitions.trip
      retention_days = 3
    }
    "ticketing.events.v1" = {
      partitions     = var.partitions.ticketing
      retention_days = 7
    }
  }

  retry_topics = {
    for svc in local.consuming_services : "${svc}.retry" => {
      partitions     = var.partitions.retry
      retention_days = 3
    }
  }

  dlq_topics = {
    for svc in local.consuming_services : "${svc}.dlq" => {
      partitions           = var.partitions.dlq
      retention_days       = 7
      amqp_consumer_groups = ["dlq-monitor"] # Azure Function (AMQP trigger) alerts on every DLQ event
    }
  }

  event_hubs = merge(local.business_topics, local.retry_topics, local.dlq_topics)
}

module "eventhubs" {
  source = "../modules/eventhubs"

  name                              = "evhns-${local.name}-${random_string.suffix.result}"
  resource_group_name               = azurerm_resource_group.this.name
  location                          = var.location
  sku                               = var.eventhubs_sku
  capacity                          = var.eventhubs_capacity
  auto_inflate_max_throughput_units = var.eventhubs_auto_inflate_max_tu
  local_authentication_enabled      = var.keda_kafka_scaling_enabled
  public_network_access_enabled     = var.eventhubs_public_access
  allowed_ip_ranges                 = var.eventhubs_allowed_ip_ranges
  event_hubs                        = local.event_hubs
  capture_storage_account_id        = azurerm_storage_account.capture.id
  capture_container_name            = azurerm_storage_container.capture.name
  log_analytics_workspace_id        = azurerm_log_analytics_workspace.this.id

  private_endpoint = var.private_endpoints_enabled ? {
    subnet_id           = azurerm_subnet.private_endpoints.id
    private_dns_zone_id = azurerm_private_dns_zone.this["servicebus"].id
  } : null

  tags = local.tags
}

# Listen-only SAS used *only* by the KEDA kafka scaler to read consumer-group lag.
# Applications never use SAS: they authenticate with Entra ID (workload identity).
resource "azurerm_eventhub_namespace_authorization_rule" "keda_listen" {
  count               = var.keda_kafka_scaling_enabled ? 1 : 0
  name                = "keda-lag-reader"
  namespace_name      = module.eventhubs.namespace_name
  resource_group_name = azurerm_resource_group.this.name
  listen              = true
  send                = false
  manage              = false
}
