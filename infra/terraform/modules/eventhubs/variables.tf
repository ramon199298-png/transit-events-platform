variable "name" {
  type        = string
  description = "Event Hubs namespace name (globally unique)."
}

variable "resource_group_name" { type = string }
variable "location" { type = string }

variable "sku" {
  type        = string
  description = "Standard (dev / moderate prod) or Premium (prod: isolation, partition scale-out, gzip, transactions preview)."
  validation {
    condition     = contains(["Standard", "Premium"], var.sku)
    error_message = "Kafka endpoint requires Standard, Premium or Dedicated."
  }
}

variable "capacity" {
  type        = number
  description = "Throughput units (Standard) or processing units (Premium: 1,2,4,6,8,10,12,16)."
  default     = 1
}

variable "auto_inflate_max_throughput_units" {
  type        = number
  description = "Standard only. 0 disables auto-inflate."
  default     = 0
}

variable "local_authentication_enabled" {
  type        = bool
  description = "SAS keys. Apps authenticate with Entra ID; keep false unless a SAS-only client (e.g. KEDA kafka scaler) needs it."
  default     = false
}

variable "public_network_access_enabled" {
  type    = bool
  default = true
}

variable "allowed_ip_ranges" {
  type        = list(string)
  description = "Public IP/CIDR allowed when public access is on (e.g. office, self-hosted runners)."
  default     = []
}

variable "event_hubs" {
  description = "Topic catalogue: event hub name => settings."
  type = map(object({
    partitions           = number
    retention_days       = number
    capture_enabled      = optional(bool, false)
    amqp_consumer_groups = optional(list(string), [])
  }))
}

variable "capture_storage_account_id" {
  type    = string
  default = null
}

variable "capture_container_name" {
  type    = string
  default = "eventhubs-capture"
}

variable "schema_registry_enabled" {
  type    = bool
  default = true
}

variable "private_endpoint" {
  description = "Private Link: subnet for the endpoint and the privatelink.servicebus.windows.net zone id."
  type = object({
    subnet_id           = string
    private_dns_zone_id = string
  })
  default = null
}

variable "log_analytics_workspace_id" { type = string }

variable "tags" {
  type    = map(string)
  default = {}
}
