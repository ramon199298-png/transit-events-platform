terraform {
  required_version = ">= 1.9.0"

  required_providers {
    azurerm = {
      source  = "hashicorp/azurerm"
      version = "~> 4.14"
    }
    random = {
      source  = "hashicorp/random"
      version = "~> 3.6"
    }
  }

  # Values come from envs/<env>.backend.hcl (state account bootstrapped with infra/bicep/bootstrap).
  backend "azurerm" {
    use_oidc         = true
    use_azuread_auth = true
  }
}

provider "azurerm" {
  features {
    key_vault {
      purge_soft_delete_on_destroy = false
    }
  }
  use_oidc            = true # GitHub Actions / Azure Pipelines workload identity federation
  storage_use_azuread = true
}

data "azurerm_client_config" "current" {}
