output "namespace_id" {
  value = azurerm_eventhub_namespace.this.id
}

output "namespace_name" {
  value = azurerm_eventhub_namespace.this.name
}

output "kafka_bootstrap_server" {
  description = "Kafka bootstrap endpoint (SASL_SSL)."
  value       = "${azurerm_eventhub_namespace.this.name}.servicebus.windows.net:9093"
}

output "fqdn" {
  value = "${azurerm_eventhub_namespace.this.name}.servicebus.windows.net"
}

output "hub_ids" {
  description = "event hub (topic) name => resource id, used for per-topic RBAC."
  value       = { for k, v in azurerm_eventhub.this : k => v.id }
}
