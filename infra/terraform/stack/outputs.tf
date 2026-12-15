output "resource_group" {
  value = azurerm_resource_group.this.name
}

output "eventhubs_namespace_fqdn" {
  value = module.eventhubs.fqdn
}

output "kafka_bootstrap_server" {
  value = module.eventhubs.kafka_bootstrap_server
}

output "topics" {
  value = keys(module.eventhubs.hub_ids)
}

output "acr_name" {
  value = azurerm_container_registry.this.name
}

output "acr_login_server" {
  value = azurerm_container_registry.this.login_server
}

output "aks_name" {
  value = azurerm_kubernetes_cluster.this.name
}

output "key_vault_uri" {
  value = azurerm_key_vault.this.vault_uri
}

output "function_app_name" {
  value = var.dlq_function_enabled ? azurerm_linux_function_app.dlq_monitor[0].name : ""
}

# Consumed by scripts/render-gitops-env.sh to annotate Kubernetes ServiceAccounts.
output "workload_identity_client_ids" {
  value = { for k, m in module.service_identity : k => m.client_id }
}

output "keda_identity_client_id" {
  value = var.keda_kafka_scaling_enabled ? module.keda_identity[0].client_id : ""
}

output "app_insights_connection_string" {
  value     = azurerm_application_insights.this.connection_string
  sensitive = true
}

output "operations_workbook_url" {
  description = "Azure portal link to the 'Transit operations' workbook (metrics-aggregator dashboard)."
  value       = "https://portal.azure.com/#@/resource${azurerm_application_insights_workbook.operations.id}/workbook"
}
