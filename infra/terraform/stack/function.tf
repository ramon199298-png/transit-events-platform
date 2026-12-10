# DLQ monitor: Python Azure Function with an Event Hubs (AMQP) trigger on every *.dlq hub,
# using the dedicated AMQP consumer group "dlq-monitor". Identity-based connections only.
# B1 Linux plan: cheapest SKU with VNet integration (Event Hubs is private in prod).

resource "azurerm_storage_account" "func" {
  count                           = var.dlq_function_enabled ? 1 : 0
  name                            = "stfn${local.flat}"
  resource_group_name             = azurerm_resource_group.this.name
  location                        = var.location
  account_tier                    = "Standard"
  account_replication_type        = "LRS"
  shared_access_key_enabled       = false
  allow_nested_items_to_be_public = false
  min_tls_version                 = "TLS1_2"
  tags                            = local.tags
}

resource "azurerm_user_assigned_identity" "func" {
  count               = var.dlq_function_enabled ? 1 : 0
  name                = "id-dlq-monitor-${var.environment}"
  resource_group_name = azurerm_resource_group.this.name
  location            = var.location
  tags                = local.tags
}

resource "azurerm_role_assignment" "func" {
  for_each = var.dlq_function_enabled ? merge(
    { for svc in local.consuming_services : "eh-${svc}" => { scope = local.hub["${svc}.dlq"], role = local.receiver } },
    {
      blob  = { scope = azurerm_storage_account.func[0].id, role = "Storage Blob Data Owner" }
      queue = { scope = azurerm_storage_account.func[0].id, role = "Storage Queue Data Contributor" }
      table = { scope = azurerm_storage_account.func[0].id, role = "Storage Table Data Contributor" }
      appi  = { scope = azurerm_application_insights.this.id, role = "Monitoring Metrics Publisher" }
    },
  ) : {}
  scope                = each.value.scope
  role_definition_name = each.value.role
  principal_id         = azurerm_user_assigned_identity.func[0].principal_id
  principal_type       = "ServicePrincipal"
}

resource "azurerm_service_plan" "func" {
  count               = var.dlq_function_enabled ? 1 : 0
  name                = "asp-fn-${local.name}"
  resource_group_name = azurerm_resource_group.this.name
  location            = var.location
  os_type             = "Linux"
  sku_name            = "B1"
  tags                = local.tags
}

resource "azurerm_linux_function_app" "dlq_monitor" {
  count                         = var.dlq_function_enabled ? 1 : 0
  name                          = "func-dlq-monitor-${local.name}-${random_string.suffix.result}"
  resource_group_name           = azurerm_resource_group.this.name
  location                      = var.location
  service_plan_id               = azurerm_service_plan.func[0].id
  storage_account_name          = azurerm_storage_account.func[0].name
  storage_uses_managed_identity = true
  virtual_network_subnet_id     = azurerm_subnet.functions.id
  https_only                    = true

  identity {
    type         = "UserAssigned"
    identity_ids = [azurerm_user_assigned_identity.func[0].id]
  }

  site_config {
    always_on              = true
    vnet_route_all_enabled = true
    application_stack {
      python_version = "3.11"
    }
    application_insights_connection_string = azurerm_application_insights.this.connection_string
  }

  app_settings = {
    AzureWebJobsStorage__accountName             = azurerm_storage_account.func[0].name
    AzureWebJobsStorage__credential              = "managedidentity"
    AzureWebJobsStorage__clientId                = azurerm_user_assigned_identity.func[0].client_id
    EventHubConnection__fullyQualifiedNamespace = module.eventhubs.fqdn
    EventHubConnection__credential               = "managedidentity"
    EventHubConnection__clientId                 = azurerm_user_assigned_identity.func[0].client_id
    APPLICATIONINSIGHTS_AUTHENTICATION_STRING    = "ClientId=${azurerm_user_assigned_identity.func[0].client_id};Authorization=AAD"
    ENVIRONMENT                                  = var.environment
    TEAMS_WEBHOOK_URL                            = "@Microsoft.KeyVault(VaultName=${azurerm_key_vault.this.name};SecretName=teams-webhook-url)"
  }

  key_vault_reference_identity_id = azurerm_user_assigned_identity.func[0].id

  tags = local.tags
}

resource "azurerm_role_assignment" "func_kv" {
  count                = var.dlq_function_enabled ? 1 : 0
  scope                = azurerm_key_vault.this.id
  role_definition_name = "Key Vault Secrets User"
  principal_id         = azurerm_user_assigned_identity.func[0].principal_id
  principal_type       = "ServicePrincipal"
}
