// Example of a team request: the Fleet Analytics team needs
//   * a compacted "last known position per bus" topic (Kafka log compaction)
//   * a maintenance-alerts topic they consume with retries and a DLQ
// Deployed by .github/workflows/topics-bicep.yml (what-if on PR, deploy on merge).

param namespaceName string
param fleetAnalyticsPrincipalId string
param tripServicePrincipalId string

module lastPosition '../modules/eventhub-topic.bicep' = {
  name: 'topic-bus-location-latest'
  params: {
    namespaceName: namespaceName
    topicName: 'bus.location.latest.v1'
    partitionCount: 8
    cleanupPolicy: 'Compact' // key = bus_id, value = last position; tombstone (null) removes a retired bus
    senderPrincipalIds: [ tripServicePrincipalId ]
    receiverPrincipalIds: [ fleetAnalyticsPrincipalId ]
  }
}

module maintenance '../modules/eventhub-topic.bicep' = {
  name: 'topic-fleet-maintenance'
  params: {
    namespaceName: namespaceName
    topicName: 'fleet.maintenance.v1'
    partitionCount: 4
    retentionHours: 168
    consumerService: 'fleet-analytics'
    amqpConsumerGroups: [ 'stream-analytics' ]
    receiverPrincipalIds: [ fleetAnalyticsPrincipalId ]
  }
}

output topics array = [ lastPosition.outputs.topicId, maintenance.outputs.topicId ]
