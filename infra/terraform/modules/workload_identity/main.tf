# One user-assigned managed identity per microservice, federated with its Kubernetes
# ServiceAccount (AKS Workload Identity). No secrets anywhere: the pod exchanges its projected
# SA token for an Entra ID token, and the Kafka client uses it via SASL/OAUTHBEARER.

variable "name" { type = string }
variable "resource_group_name" { type = string }
variable "location" { type = string }
variable "oidc_issuer_url" { type = string }
variable "k8s_namespace" { type = string }
variable "service_account" { type = string }

variable "role_assignments" {
  description = "Least-privilege grants, e.g. Data Sender on one event hub."
  type = list(object({
    scope = string
    role  = string
  }))
  default = []
}

variable "tags" {
  type    = map(string)
  default = {}
}

resource "azurerm_user_assigned_identity" "this" {
  name                = var.name
  resource_group_name = var.resource_group_name
  location            = var.location
  tags                = var.tags
}

resource "azurerm_federated_identity_credential" "this" {
  name                = "fic-${var.k8s_namespace}-${var.service_account}"
  resource_group_name = var.resource_group_name
  parent_id           = azurerm_user_assigned_identity.this.id
  issuer              = var.oidc_issuer_url
  subject             = "system:serviceaccount:${var.k8s_namespace}:${var.service_account}"
  audience            = ["api://AzureADTokenExchange"]
}

resource "azurerm_role_assignment" "this" {
  # Keys must be known at plan time: scopes are resource ids created in the same apply,
  # so key by position (static) and keep the id only in the value.
  for_each = { for i, ra in var.role_assignments : tostring(i) => ra }

  scope                = each.value.scope
  role_definition_name = each.value.role
  principal_id         = azurerm_user_assigned_identity.this.principal_id
  principal_type       = "ServicePrincipal"
}

output "client_id" {
  value = azurerm_user_assigned_identity.this.client_id
}

output "principal_id" {
  value = azurerm_user_assigned_identity.this.principal_id
}

output "id" {
  value = azurerm_user_assigned_identity.this.id
}
