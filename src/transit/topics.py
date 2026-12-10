"""Topic (event hub) catalogue.

Kafka topic == Event Hub. Names must match what Terraform provisions in
infra/terraform/stack/topics.tf. Keys decide partitioning and therefore ordering:

  bus.location.v1      key = bus_id   -> all positions of a bus are ordered
  trip.events.v1       key = trip_id  -> trip lifecycle is ordered
  ticketing.events.v1  key = trip_id  -> tickets of a trip are ordered with each other

Retry / dead-letter topics are per *consuming service*, not per source topic, so a
failure in one service never re-delivers events to other services.
"""

BUS_LOCATION = "bus.location.v1"
TRIP_EVENTS = "trip.events.v1"
TICKETING_EVENTS = "ticketing.events.v1"


def retry_topic(service: str) -> str:
    return f"{service}.retry"


def dlq_topic(service: str) -> str:
    return f"{service}.dlq"


# Kafka consumer groups are created automatically by the Kafka protocol on Event Hubs and are
# scoped to the whole namespace, so every group name must be unique per (service, purpose).
def consumer_group(service: str, purpose: str = "main") -> str:
    return service if purpose == "main" else f"{service}-{purpose}"
