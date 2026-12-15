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
    time = {
      source  = "hashicorp/time"
      version = "~> 0.12"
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
    resource_group {
      # Application Insights creates its own Smart Detection alert rule + action group outside
      # Terraform; without this, `terraform destroy` stops at the resource group.
      prevent_deletion_if_contains_resources = false
    }
  }
  storage_use_azuread = true
}

data "azurerm_client_config" "current" {}
