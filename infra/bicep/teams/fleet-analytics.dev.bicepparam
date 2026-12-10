using './fleet-analytics.bicep'

// Filled by the pipeline from Terraform outputs / the team's identity. Placeholders here.
param namespaceName = readEnvironmentVariable('EVENTHUBS_NAMESPACE', 'evhns-transit-dev-xxxx')
param fleetAnalyticsPrincipalId = readEnvironmentVariable('FLEET_ANALYTICS_PRINCIPAL_ID', '00000000-0000-0000-0000-000000000000')
param tripServicePrincipalId = readEnvironmentVariable('TRIP_SERVICE_PRINCIPAL_ID', '00000000-0000-0000-0000-000000000000')
