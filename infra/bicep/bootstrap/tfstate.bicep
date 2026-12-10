// Bootstrap: storage for Terraform remote state (chicken-and-egg: Terraform can't create its own backend).
//   az group create -n rg-transit-tfstate -l mexicocentral
//   az deployment group create -g rg-transit-tfstate -f infra/bicep/bootstrap/tfstate.bicep \
//      -p storageAccountName=sttransittfstate pipelinePrincipalId=<objectId of the OIDC app/SP>
targetScope = 'resourceGroup'

@minLength(3)
@maxLength(24)
param storageAccountName string
param location string = resourceGroup().location

@description('Object id of the CI/CD service principal (GitHub OIDC / Azure DevOps service connection).')
param pipelinePrincipalId string

var blobDataContributor = 'ba92f5b4-2d11-453d-a403-e96b0029c9fe'

resource sa 'Microsoft.Storage/storageAccounts@2023-05-01' = {
  name: storageAccountName
  location: location
  sku: { name: 'Standard_ZRS' }
  kind: 'StorageV2'
  properties: {
    minimumTlsVersion: 'TLS1_2'
    allowBlobPublicAccess: false
    allowSharedKeyAccess: false // Entra ID only (backend uses use_azuread_auth = true)
    supportsHttpsTrafficOnly: true
  }

  resource blob 'blobServices' = {
    name: 'default'
    properties: {
      isVersioningEnabled: true // recover a corrupted state file
      deleteRetentionPolicy: { enabled: true, days: 30 }
      containerDeleteRetentionPolicy: { enabled: true, days: 30 }
    }

    resource tfstate 'containers' = {
      name: 'tfstate'
      properties: { publicAccess: 'None' }
    }
  }
}

resource lock 'Microsoft.Authorization/locks@2020-05-01' = {
  name: 'do-not-delete-tfstate'
  scope: sa
  properties: { level: 'CanNotDelete', notes: 'Terraform remote state' }
}

resource pipelineAccess 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  name: guid(sa.id, pipelinePrincipalId, blobDataContributor)
  scope: sa
  properties: {
    principalId: pipelinePrincipalId
    principalType: 'ServicePrincipal'
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', blobDataContributor)
  }
}

output storageAccountName string = sa.name
