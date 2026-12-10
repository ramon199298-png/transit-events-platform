environment = "dev"
location    = "mexicocentral"

# Standard: Kafka endpoint, Capture, schema registry. Partitions are immutable here.
eventhubs_sku                 = "Standard"
eventhubs_capacity            = 1
eventhubs_auto_inflate_max_tu = 4
eventhubs_public_access       = true # developers and CI smoke tests connect from outside the VNet

partitions = {
  bus_location = 8
  trip         = 4
  ticketing    = 4
  retry        = 2
  dlq          = 1
}

aks = {
  sku_tier        = "Free"
  system_vm_size  = "Standard_D2s_v5"
  apps_vm_size    = "Standard_D2s_v5"
  apps_min_nodes  = 1
  apps_max_nodes  = 3
  admin_group_ids = [] # Entra ID group object ids with cluster-admin
}

acr_sku = "Standard"
