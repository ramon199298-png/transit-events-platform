resource "azurerm_key_vault" "this" {
  name                          = "kv-${local.flat}"
  resource_group_name           = azurerm_resource_group.this.name
  location                      = var.location
  tenant_id                     = data.azurerm_client_config.current.tenant_id
  sku_name                      = "standard"
  rbac_authorization_enabled    = true
  purge_protection_enabled      = var.environment == "prod"
  soft_delete_retention_days    = 30
  public_network_access_enabled = true # data plane still filtered by network_acls below

  network_acls {
    bypass         = "AzureServices"
    default_action = var.environment == "prod" ? "Deny" : "Allow"
    ip_rules       = var.key_vault_allowed_ip_ranges
  }

  tags = local.tags
}

# Whoever runs Terraform must read/write the secrets it manages: your user (first admin id, or the
# current caller if none) and the CI identity. Everyone else only reads what it needs.
resource "azurerm_role_assignment" "kv_pipeline_officer" {
  scope                = azurerm_key_vault.this.id
  role_definition_name = "Key Vault Secrets Officer"
  principal_id         = try(var.cluster_admin_object_ids[0], data.azurerm_client_config.current.object_id)
}

resource "azurerm_role_assignment" "kv_ci_officer" {
  count                = var.pipeline_object_id == "" ? 0 : 1
  scope                = azurerm_key_vault.this.id
  role_definition_name = "Key Vault Secrets Officer"
  principal_id         = var.pipeline_object_id
  principal_type       = "ServicePrincipal"
}

resource "azurerm_private_endpoint" "kv" {
  count               = var.private_endpoints_enabled ? 1 : 0
  name                = "pe-kv-${local.name}"
  resource_group_name = azurerm_resource_group.this.name
  location            = var.location
  subnet_id           = azurerm_subnet.private_endpoints.id

  private_service_connection {
    name                           = "psc-kv"
    private_connection_resource_id = azurerm_key_vault.this.id
    subresource_names              = ["vault"]
    is_manual_connection           = false
  }

  private_dns_zone_group {
    name                 = "default"
    private_dns_zone_ids = [azurerm_private_dns_zone.this["vault"].id]
  }

  tags = local.tags
}

resource "azurerm_key_vault_secret" "keda_username" {
  count        = var.keda_kafka_scaling_enabled ? 1 : 0
  name         = "eventhubs-keda-username"
  value        = "$ConnectionString"
  key_vault_id = azurerm_key_vault.this.id
  depends_on   = [azurerm_role_assignment.kv_pipeline_officer, azurerm_role_assignment.kv_ci_officer]
}

resource "azurerm_key_vault_secret" "keda_password" {
  count        = var.keda_kafka_scaling_enabled ? 1 : 0
  name         = "eventhubs-keda-listen"
  value        = azurerm_eventhub_namespace_authorization_rule.keda_listen[0].primary_connection_string
  key_vault_id = azurerm_key_vault.this.id
  content_type = "Event Hubs listen-only connection string (KEDA lag reader)"
  depends_on   = [azurerm_role_assignment.kv_pipeline_officer, azurerm_role_assignment.kv_ci_officer]
}
