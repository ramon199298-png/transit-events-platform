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
  # CI sets ARM_USE_OIDC=true (GitHub OIDC / ADO workload identity federation);
  # locally the same code authenticates with `az login`.
  backend "azurerm" {
    use_azuread_auth = true
  }
}

provider "azurerm" {
  features {
    key_vault {
      purge_soft_delete_on_destroy = false
    }
  }
  storage_use_azuread = true
}

data "azurerm_client_config" "current" {}
