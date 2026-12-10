variable "environment" {
  type = string
  validation {
    condition     = contains(["dev", "prod"], var.environment)
    error_message = "environment must be dev or prod."
  }
}

variable "location" {
  type    = string
  default = "mexicocentral"
}

variable "project" {
  type    = string
  default = "transit"
}

# ---------- Event Hubs ----------
variable "eventhubs_sku" {
  type    = string
  default = "Standard"
}

variable "eventhubs_capacity" {
  type    = number
  default = 1
}

variable "eventhubs_auto_inflate_max_tu" {
  type    = number
  default = 0
}

variable "eventhubs_public_access" {
  type        = bool
  description = "false in prod: traffic only through the private endpoint."
  default     = true
}

variable "eventhubs_allowed_ip_ranges" {
  type    = list(string)
  default = []
}

variable "partitions" {
  description = "Partition counts per topic class. Upper bound of parallel consumers per group."
  type = object({
    bus_location = number
    trip         = number
    ticketing    = number
    retry        = number
    dlq          = number
  })
}

variable "keda_kafka_scaling_enabled" {
  type        = bool
  description = "KEDA kafka scaler reads consumer lag with a listen-only SAS rule (requires local auth on the namespace)."
  default     = true
}

# ---------- Platform ----------
variable "vnet_cidr" {
  type    = string
  default = "10.40.0.0/16"
}

variable "aks" {
  type = object({
    sku_tier           = string
    kubernetes_version = optional(string)
    system_vm_size     = string
    apps_vm_size       = string
    apps_min_nodes     = number
    apps_max_nodes     = number
    admin_group_ids    = list(string)
    single_node_pool   = optional(bool, false) # lab: one pool runs system + app pods
    os_disk_size_gb    = optional(number)
    azure_policy       = optional(bool, true) # Gatekeeper pods: off in lab to save CPU
  })
}

# ---------- cost profile (free-credit "lab" vs full) ----------
variable "capture_enabled" {
  type        = bool
  description = "Event Hubs Capture of bus.location.v1 to ADLS (billed per TU on Standard)."
  default     = true
}

variable "private_endpoints_enabled" {
  type        = bool
  description = "Private Link for Event Hubs and Key Vault (billed per endpoint-hour)."
  default     = true
}

variable "dlq_function_enabled" {
  type        = bool
  description = "Azure Function (B1 plan) that alerts on dead-lettered events."
  default     = true
}

variable "pipeline_object_id" {
  type        = string
  description = "Object id of the GitHub Actions / Azure DevOps service principal (written by scripts/bootstrap-azure.sh)."
  default     = ""
}

variable "cluster_admin_object_ids" {
  type        = list(string)
  description = "Entra ID object ids (users) that get AKS RBAC Cluster Admin, for kubectl from a laptop."
  default     = []
}

variable "acr_sku" {
  type    = string
  default = "Standard"
}

variable "key_vault_allowed_ip_ranges" {
  type        = list(string)
  description = "Runner egress IPs that may write secrets when the vault firewall denies by default."
  default     = []
}

variable "alert_email" {
  type    = string
  default = "platform-oncall@example.com"
}

variable "managed_grafana_enabled" {
  type    = bool
  default = false
}

variable "tags" {
  type    = map(string)
  default = {}
}
