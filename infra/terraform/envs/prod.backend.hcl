# State storage created by infra/bicep/bootstrap/tfstate.bicep
resource_group_name  = "rg-transit-tfstate"
storage_account_name = "sttransittfstate"   # change: must be globally unique
container_name       = "tfstate"
key                  = "transit-prod.tfstate"
