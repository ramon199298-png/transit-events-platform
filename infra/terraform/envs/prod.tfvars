environment = "prod"
location    = "mexicocentral"

# Premium: resource isolation, zone redundancy, partitions can be increased later,
# gzip compression and longer retention. Cost is per PU/hour: size with load tests.
eventhubs_sku           = "Premium"
eventhubs_capacity      = 1
eventhubs_public_access = false # only reachable through the private endpoint from the AKS VNet

partitions = {
  bus_location = 32
  trip         = 16
  ticketing    = 16
  retry        = 4
  dlq          = 2
}

aks = {
  sku_tier        = "Standard"
  system_vm_size  = "Standard_D4s_v5"
  apps_vm_size    = "Standard_D4s_v5"
  apps_min_nodes  = 3
  apps_max_nodes  = 12
  admin_group_ids = []
}

acr_sku                 = "Premium"
managed_grafana_enabled = true
alert_email             = "platform-oncall@example.com"

pipeline_object_id       = "d5b55a8b-2cf5-4602-98ec-738c7e0b8d62" # GitHub Actions OIDC identity
