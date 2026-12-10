# Event Hubs namespace exposed through its Kafka endpoint (<name>.servicebus.windows.net:9093).
# Kafka concept mapping: cluster = namespace, topic = event hub, partition = partition.
# Kafka consumer groups are NOT declared here: the Kafka protocol auto-creates them, namespace-wide.
# azurerm_eventhub_consumer_group is only for AMQP readers (Functions, Stream Analytics, Fabric).

locals {
  is_standard = var.sku == "Standard"
  capture_hubs = {
    for k, v in var.event_hubs : k => v if v.capture_enabled && var.capture_storage_account_id != null
  }
  amqp_groups = merge([
    for hub, cfg in var.event_hubs : {
      for cg in cfg.amqp_consumer_groups : "${hub}/${cg}" => { hub = hub, name = cg }
    }
  ]...)
}

resource "azurerm_eventhub_namespace" "this" {
  name                          = var.name
  resource_group_name           = var.resource_group_name
  location                      = var.location
  sku                           = var.sku
  capacity                      = var.capacity
  auto_inflate_enabled          = local.is_standard && var.auto_inflate_max_throughput_units > 0
  maximum_throughput_units      = local.is_standard && var.auto_inflate_max_throughput_units > 0 ? var.auto_inflate_max_throughput_units : null
  local_authentication_enabled  = var.local_authentication_enabled
  public_network_access_enabled = var.public_network_access_enabled
  minimum_tls_version           = "1.2"

  # network_rulesets is an "attribute as block" in azurerm v4: set it as a list of objects
  # (a dynamic block inside it is not supported).
  network_rulesets = [{
    default_action                 = var.public_network_access_enabled && length(var.allowed_ip_ranges) == 0 ? "Allow" : "Deny"
    public_network_access_enabled  = var.public_network_access_enabled
    trusted_service_access_enabled = true # lets Capture / Functions / Stream Analytics through the firewall
    virtual_network_rule           = []
    ip_rule                        = [for cidr in var.allowed_ip_ranges : { ip_mask = cidr, action = "Allow" }]
  }]

  identity {
    type = "SystemAssigned"
  }

  tags = var.tags
}

resource "azurerm_eventhub" "this" {
  for_each = var.event_hubs

  name              = each.key
  namespace_id      = azurerm_eventhub_namespace.this.id
  partition_count   = each.value.partitions # immutable on Standard: size it for peak consumer parallelism
  message_retention = each.value.retention_days

  dynamic "capture_description" {
    for_each = contains(keys(local.capture_hubs), each.key) ? [1] : []
    content {
      enabled             = true
      encoding            = "Avro"
      interval_in_seconds = 300
      size_limit_in_bytes = 314572800
      skip_empty_archives = true

      destination {
        name                = "EventHubArchive.AzureBlockBlob"
        archive_name_format = "{Namespace}/{EventHub}/{PartitionId}/{Year}/{Month}/{Day}/{Hour}/{Minute}/{Second}"
        blob_container_name = var.capture_container_name
        storage_account_id  = var.capture_storage_account_id
      }
    }
  }

  lifecycle {
    # Changing partitions on Standard recreates the hub (data loss). Make that a conscious decision.
    precondition {
      condition     = each.value.partitions <= 32 || var.sku == "Premium"
      error_message = "Standard tier supports at most 32 partitions per event hub."
    }
    precondition {
      condition     = each.value.retention_days <= 7 || var.sku == "Premium"
      error_message = "Standard tier retention is at most 7 days (Premium: 90)."
    }
  }
}

resource "azurerm_eventhub_consumer_group" "amqp" {
  for_each = local.amqp_groups

  name                = each.value.name
  namespace_name      = azurerm_eventhub_namespace.this.name
  eventhub_name       = azurerm_eventhub.this[each.value.hub].name
  resource_group_name = var.resource_group_name
  user_metadata       = "AMQP reader managed by Terraform"
}

resource "azurerm_eventhub_namespace_schema_group" "contracts" {
  count                = var.schema_registry_enabled ? 1 : 0
  name                 = "transit-contracts"
  namespace_id         = azurerm_eventhub_namespace.this.id
  schema_compatibility = "Backward"
  schema_type          = "Avro"
}

# Capture writes with the namespace's managed identity: grant it data-plane access to the container.
resource "azurerm_role_assignment" "capture_writer" {
  count                = length(local.capture_hubs) > 0 ? 1 : 0
  scope                = var.capture_storage_account_id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = azurerm_eventhub_namespace.this.identity[0].principal_id
}

resource "azurerm_private_endpoint" "this" {
  count               = var.private_endpoint == null ? 0 : 1
  name                = "pe-${var.name}"
  resource_group_name = var.resource_group_name
  location            = var.location
  subnet_id           = var.private_endpoint.subnet_id

  private_service_connection {
    name                           = "psc-${var.name}"
    private_connection_resource_id = azurerm_eventhub_namespace.this.id
    subresource_names              = ["namespace"]
    is_manual_connection           = false
  }

  private_dns_zone_group {
    name                 = "default"
    private_dns_zone_ids = [var.private_endpoint.private_dns_zone_id]
  }

  tags = var.tags
}

resource "azurerm_monitor_diagnostic_setting" "this" {
  name                       = "diag-to-law"
  target_resource_id         = azurerm_eventhub_namespace.this.id
  log_analytics_workspace_id = var.log_analytics_workspace_id

  enabled_log {
    category_group = "allLogs" # OperationalLogs, RuntimeAuditLogs, KafkaCoordinatorLogs, KafkaUserErrorLogs...
  }

  metric {
    category = "AllMetrics"
  }
}
