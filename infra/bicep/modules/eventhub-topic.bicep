// Self-service topic module for application teams.
// The platform team owns the namespace (Terraform); product teams add their own topics, AMQP consumer
// groups, retry/DLQ pair and least-privilege RBAC through a PR with a small Bicep file — no tickets.

@description('Existing Event Hubs namespace (created by the platform Terraform stack).')
param namespaceName string

@description('Kafka topic / event hub name, e.g. "fleet.maintenance.v1". Use <domain>.<entity>.v<major>.')
param topicName string

@minValue(1)
@maxValue(32)
param partitionCount int = 4

@allowed([ 'Delete', 'Compact' ])
@description('Compact = Kafka log compaction (keep latest value per key), e.g. "last known bus position".')
param cleanupPolicy string = 'Delete'

@minValue(1)
@maxValue(168)
param retentionHours int = 72

@description('AMQP consumer groups (Functions, Stream Analytics). Kafka groups are auto-created by clients.')
param amqpConsumerGroups array = []

@description('Create <consumerService>.retry and <consumerService>.dlq for a consuming service.')
param consumerService string = ''

@description('Principals (managed identity object ids) allowed to publish to the topic.')
param senderPrincipalIds array = []

@description('Principals allowed to consume the topic (and their retry topic, if any).')
param receiverPrincipalIds array = []

var senderRole = subscriptionResourceId('Microsoft.Authorization/roleDefinitions', '2b629674-e913-4c01-ae53-ef4638d8f975')
var receiverRole = subscriptionResourceId('Microsoft.Authorization/roleDefinitions', 'a638d3c7-ab3a-418d-83e6-5f17a39d4fde')
var hasConsumerTopics = !empty(consumerService)

resource ns 'Microsoft.EventHub/namespaces@2024-01-01' existing = {
  name: namespaceName
}

resource topic 'Microsoft.EventHub/namespaces/eventhubs@2024-01-01' = {
  parent: ns
  name: topicName
  properties: {
    partitionCount: partitionCount
    retentionDescription: cleanupPolicy == 'Compact'
      ? { cleanupPolicy: 'Compact', tombstoneRetentionTimeInHours: 24 }
      : { cleanupPolicy: 'Delete', retentionTimeInHours: retentionHours }
  }
}

resource cgs 'Microsoft.EventHub/namespaces/eventhubs/consumergroups@2024-01-01' = [for cg in amqpConsumerGroups: {
  parent: topic
  name: cg
  properties: { userMetadata: 'self-service via Bicep' }
}]

resource retry 'Microsoft.EventHub/namespaces/eventhubs@2024-01-01' = if (hasConsumerTopics) {
  parent: ns
  name: '${consumerService}.retry'
  properties: {
    partitionCount: 2
    retentionDescription: { cleanupPolicy: 'Delete', retentionTimeInHours: 72 }
  }
}

resource dlq 'Microsoft.EventHub/namespaces/eventhubs@2024-01-01' = if (hasConsumerTopics) {
  parent: ns
  name: '${consumerService}.dlq'
  properties: {
    partitionCount: 1
    retentionDescription: { cleanupPolicy: 'Delete', retentionTimeInHours: 168 }
  }
}

resource senders 'Microsoft.Authorization/roleAssignments@2022-04-01' = [for p in senderPrincipalIds: {
  name: guid(topic.id, p, senderRole)
  scope: topic
  properties: { principalId: p, principalType: 'ServicePrincipal', roleDefinitionId: senderRole }
}]

resource receivers 'Microsoft.Authorization/roleAssignments@2022-04-01' = [for p in receiverPrincipalIds: {
  name: guid(topic.id, p, receiverRole)
  scope: topic
  properties: { principalId: p, principalType: 'ServicePrincipal', roleDefinitionId: receiverRole }
}]

// The consuming service parks failures in its own retry/DLQ and re-reads its retry topic.
resource retrySend 'Microsoft.Authorization/roleAssignments@2022-04-01' = [for p in (hasConsumerTopics ? receiverPrincipalIds : []): {
  name: guid(retry.id, p, senderRole)
  scope: retry
  properties: { principalId: p, principalType: 'ServicePrincipal', roleDefinitionId: senderRole }
}]

resource retryReceive 'Microsoft.Authorization/roleAssignments@2022-04-01' = [for p in (hasConsumerTopics ? receiverPrincipalIds : []): {
  name: guid(retry.id, p, receiverRole)
  scope: retry
  properties: { principalId: p, principalType: 'ServicePrincipal', roleDefinitionId: receiverRole }
}]

resource dlqSend 'Microsoft.Authorization/roleAssignments@2022-04-01' = [for p in (hasConsumerTopics ? receiverPrincipalIds : []): {
  name: guid(dlq.id, p, senderRole)
  scope: dlq
  properties: { principalId: p, principalType: 'ServicePrincipal', roleDefinitionId: senderRole }
}]

output topicId string = topic.id
output kafkaBootstrap string = '${namespaceName}.servicebus.windows.net:9093'
