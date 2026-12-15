resource "random_string" "suffix" {
  length  = 4
  upper   = false
  special = false
}

locals {
  name   = "${var.project}-${var.environment}"
  flat   = "${var.project}${var.environment}${random_string.suffix.result}" # for globally-unique, no-dash names
  k8s_ns = "transit"
  tags = merge(var.tags, {
    project     = var.project
    environment = var.environment
    managed_by  = "terraform"
  })
}

resource "azurerm_resource_group" "this" {
  name     = "rg-${local.name}"
  location = var.location
  tags     = local.tags
}

# ---------------- observability ----------------
resource "azurerm_log_analytics_workspace" "this" {
  name                = "law-${local.name}"
  resource_group_name = azurerm_resource_group.this.name
  location            = var.location
  sku                 = "PerGB2018"
  retention_in_days   = var.environment == "prod" ? 90 : 30
  daily_quota_gb      = var.environment == "prod" ? -1 : 0.5 # dev/lab: hard cap on ingestion cost
  tags                = local.tags
}

# A brand-new workspace is not visible to the Scheduled Query Rules API for a minute or two
# ("The workspace could not be found"). Log alerts depend on this pause instead of the workspace.
resource "time_sleep" "log_analytics_ready" {
  create_duration = "120s"
  depends_on      = [azurerm_log_analytics_workspace.this, azurerm_application_insights.this]
}

resource "azurerm_application_insights" "this" {
  name                = "appi-${local.name}"
  resource_group_name = azurerm_resource_group.this.name
  location            = var.location
  workspace_id        = azurerm_log_analytics_workspace.this.id
  application_type    = "other"
  tags                = local.tags
}

# ---------------- registry ----------------
resource "azurerm_container_registry" "this" {
  name                = "acr${local.flat}"
  resource_group_name = azurerm_resource_group.this.name
  location            = var.location
  sku                 = var.acr_sku
  admin_enabled       = false
  tags                = local.tags
}

# ---------------- Event Hubs capture landing zone (ADLS Gen2) ----------------
resource "azurerm_storage_account" "capture" {
  name                            = "stcap${local.flat}"
  resource_group_name             = azurerm_resource_group.this.name
  location                        = var.location
  account_tier                    = "Standard"
  account_replication_type        = var.environment == "prod" ? "ZRS" : "LRS"
  is_hns_enabled                  = true
  shared_access_key_enabled       = false
  allow_nested_items_to_be_public = false
  min_tls_version                 = "TLS1_2"
  tags                            = local.tags
}

resource "azurerm_storage_container" "capture" {
  name               = "eventhubs-capture"
  storage_account_id = azurerm_storage_account.capture.id
}
