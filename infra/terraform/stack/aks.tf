resource "azurerm_kubernetes_cluster" "this" {
  name                = "aks-${local.name}"
  resource_group_name = azurerm_resource_group.this.name
  location            = var.location
  dns_prefix          = local.name
  kubernetes_version  = var.aks.kubernetes_version
  sku_tier            = var.aks.sku_tier

  # Workload identity: pods get Entra ID tokens for Event Hubs without any secret.
  oidc_issuer_enabled       = true
  workload_identity_enabled = true

  # Entra ID auth + Azure RBAC for kubectl, no local admin kubeconfig.
  local_account_disabled = true
  azure_active_directory_role_based_access_control {
    azure_rbac_enabled     = true
    tenant_id              = data.azurerm_client_config.current.tenant_id
    admin_group_object_ids = var.aks.admin_group_ids
  }

  azure_policy_enabled = var.aks.azure_policy

  default_node_pool {
    name                         = "system"
    vm_size                      = var.aks.system_vm_size
    vnet_subnet_id               = azurerm_subnet.aks.id
    auto_scaling_enabled         = true
    min_count                    = var.aks.single_node_pool ? var.aks.apps_min_nodes : 1
    max_count                    = var.aks.single_node_pool ? var.aks.apps_max_nodes : 3
    only_critical_addons_enabled = !var.aks.single_node_pool
    node_labels                  = var.aks.single_node_pool ? { workload = "transit" } : null
    os_disk_size_gb              = var.aks.os_disk_size_gb
    zones                        = var.environment == "prod" ? ["1", "2", "3"] : null
    temporary_name_for_rotation  = "systemtmp"
    upgrade_settings {
      max_surge = "33%"
    }
  }

  identity {
    type = "SystemAssigned"
  }

  network_profile {
    network_plugin      = "azure"
    network_plugin_mode = "overlay"
    network_policy      = "calico"
    load_balancer_sku   = "standard"
  }

  # KEDA add-on: scales consumers on Kafka consumer-group lag.
  workload_autoscaler_profile {
    keda_enabled = true
  }

  key_vault_secrets_provider {
    secret_rotation_enabled = true
  }

  oms_agent {
    log_analytics_workspace_id      = azurerm_log_analytics_workspace.this.id
    msi_auth_for_monitoring_enabled = true
  }

  tags = local.tags
}

resource "azurerm_kubernetes_cluster_node_pool" "apps" {
  count                 = var.aks.single_node_pool ? 0 : 1
  name                  = "apps"
  kubernetes_cluster_id = azurerm_kubernetes_cluster.this.id
  vm_size               = var.aks.apps_vm_size
  vnet_subnet_id        = azurerm_subnet.aks.id
  auto_scaling_enabled  = true
  min_count             = var.aks.apps_min_nodes
  max_count             = var.aks.apps_max_nodes
  zones                 = var.environment == "prod" ? ["1", "2", "3"] : null
  mode                  = "User"
  node_labels           = { workload = "transit" }
  tags                  = local.tags
}

# kubectl access with Entra ID: your user(s) + the pipeline identity (rollout checks, smoke tests, DLQ jobs).
# A fixed set (not "whoever runs terraform") so laptop and CI runs don't flip-flop role assignments.
locals {
  platform_admins = toset(compact(concat(var.cluster_admin_object_ids, [var.pipeline_object_id])))
}

resource "azurerm_role_assignment" "aks_cluster_admin" {
  for_each             = local.platform_admins
  scope                = azurerm_kubernetes_cluster.this.id
  role_definition_name = "Azure Kubernetes Service RBAC Cluster Admin"
  principal_id         = each.value
}

resource "azurerm_role_assignment" "aks_acr_pull" {
  scope                            = azurerm_container_registry.this.id
  role_definition_name             = "AcrPull"
  principal_id                     = azurerm_kubernetes_cluster.this.kubelet_identity[0].object_id
  skip_service_principal_aad_check = true
}
