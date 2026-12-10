# ---------------------------------------------------------------------------------------------
# dev = "lab" profile tuned for the Azure free account ($200 credit, 30 days).
# Rough cost: ~US$5-6/day with everything running (1 AKS D4s_v5 node + Event Hubs Standard 1 TU).
# What is switched off vs prod: Capture, Private Endpoints, DLQ Function, Grafana, 2nd node pool,
# auto-inflate. Turn any of them on to demo it, then off again.
# ---------------------------------------------------------------------------------------------
environment = "dev"
location    = "mexicocentral" # if the free subscription can't use it: "eastus2"

# Standard: cheapest tier with the Kafka endpoint (Basic has no Kafka). Partitions are immutable.
eventhubs_sku                 = "Standard"
eventhubs_capacity            = 1
eventhubs_auto_inflate_max_tu = 0    # no surprise scale-up
eventhubs_public_access       = true # no private endpoint in lab; apps still use Entra ID (no SAS)

partitions = {
  bus_location = 4
  trip         = 2
  ticketing    = 2
  retry        = 1
  dlq          = 1
}

aks = {
  sku_tier = "Free" # free control plane
  # 4 vCPU: AKS system add-ons (CNI, Calico, metrics-server, KEDA, monitoring, CSI) need ~2 vCPU
  # of requests on their own; a 2 vCPU node failed with ControlPlaneAddOnsNotReady.
  system_vm_size   = "Standard_D4s_v5"
  apps_vm_size     = "Standard_D4s_v5"
  apps_min_nodes   = 1
  apps_max_nodes   = 1
  admin_group_ids  = []
  single_node_pool = true # one node runs system + app pods
  os_disk_size_gb  = 64
  azure_policy     = false
}

acr_sku                   = "Standard" # 1 Standard registry is free for 12 months on the free account
capture_enabled           = false
private_endpoints_enabled = false
dlq_function_enabled      = false
managed_grafana_enabled   = false

# Your own Entra ID object id, for kubectl/k9s from your Mac (filled by scripts/bootstrap-azure.sh)
pipeline_object_id       = "d5b55a8b-2cf5-4602-98ec-738c7e0b8d62" # GitHub Actions OIDC identity
cluster_admin_object_ids = ["06f1bc1f-1d03-482b-9c62-0ba91f16c41a"]
