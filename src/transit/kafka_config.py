"""librdkafka configuration for local Kafka and Azure Event Hubs (Kafka endpoint).

Event Hubs specifics applied here (see docs/event-hubs-kafka-notes.md):
  * endpoint  <namespace>.servicebus.windows.net:9093, SASL_SSL only
  * Azure load balancers drop idle TCP after 240s -> keepalive + idle/metadata < 240s
  * request.timeout.ms >= 20s is enforced service-side; 60s recommended for librdkafka
  * max request size must stay under ~1 MB
  * compression: none on Standard, gzip on Premium/Dedicated
"""

from __future__ import annotations

import logging
import time
from typing import Any

from transit.config import Settings

log = logging.getLogger(__name__)

EVENTHUBS_COMMON: dict[str, Any] = {
    "security.protocol": "SASL_SSL",
    "socket.keepalive.enable": True,
    "metadata.max.age.ms": 180_000,
    "connections.max.idle.ms": 180_000,
    "topic.metadata.refresh.interval.ms": 60_000,
}


def _oauth_cb_factory(settings: Settings):
    """Token callback for SASL/OAUTHBEARER using Entra ID (managed identity in Azure,
    az login / env credentials locally). The scope is the namespace itself."""
    from azure.identity import DefaultAzureCredential

    credential = DefaultAzureCredential(managed_identity_client_id=settings.azure_client_id)
    scope = f"https://{settings.eventhubs_namespace_fqdn}/.default"

    def oauth_cb(_config_str: str) -> tuple[str, float]:
        token = credential.get_token(scope)
        log.debug("refreshed Entra ID token for Event Hubs, expires_on=%s", token.expires_on)
        return token.token, float(token.expires_on)

    return oauth_cb


def connection_config(settings: Settings) -> dict[str, Any]:
    mode = settings.kafka_mode
    if mode == "local":
        return {"bootstrap.servers": settings.bootstrap_servers, "security.protocol": "PLAINTEXT"}

    if not settings.eventhubs_namespace_fqdn:
        raise ValueError("EVENTHUBS_NAMESPACE_FQDN is required for Event Hubs modes")
    base = {**EVENTHUBS_COMMON, "bootstrap.servers": f"{settings.eventhubs_namespace_fqdn}:9093"}

    if mode == "eventhubs-oauth":
        return {**base, "sasl.mechanism": "OAUTHBEARER", "oauth_cb": _oauth_cb_factory(settings)}
    if mode == "eventhubs-sas":
        if not settings.eventhubs_connection_string:
            raise ValueError("EVENTHUBS_CONNECTION_STRING is required for eventhubs-sas mode")
        return {
            **base,
            "sasl.mechanism": "PLAIN",
            "sasl.username": "$ConnectionString",
            "sasl.password": settings.eventhubs_connection_string,
        }
    raise ValueError(f"unknown KAFKA_MODE={mode!r}")


def producer_config(settings: Settings, client_suffix: str = "producer") -> dict[str, Any]:
    return {
        **connection_config(settings),
        "client.id": f"{settings.service_name}-{client_suffix}-{settings.instance_id}",
        # Durability: wait for all in-sync replicas; idempotence removes duplicates caused by
        # producer retries and keeps per-partition ordering (supported by Event Hubs).
        "acks": "all",
        "enable.idempotence": True,
        "max.in.flight.requests.per.connection": 5,
        "request.timeout.ms": 60_000,
        "delivery.timeout.ms": 120_000,
        "retry.backoff.ms": 250,
        "linger.ms": 10,
        "batch.size": 256_000,
        "message.max.bytes": 1_000_000,
        "compression.type": settings.compression,
    }


def consumer_config(settings: Settings, group_id: str) -> dict[str, Any]:
    return {
        **connection_config(settings),
        "group.id": group_id,
        "client.id": f"{group_id}-{settings.instance_id}",
        # Static membership: a restarting replica rejoins without a full rebalance.
        "group.instance.id": f"{group_id}-{settings.instance_id}",
        "partition.assignment.strategy": "cooperative-sticky",
        "auto.offset.reset": "earliest",
        # At-least-once: offsets are *stored* only after the handler finished (or the event was
        # safely parked in retry/DLQ); the background committer then commits stored offsets.
        "enable.auto.commit": True,
        "enable.auto.offset.store": False,
        "auto.commit.interval.ms": 5_000,
        "session.timeout.ms": 30_000,
        "heartbeat.interval.ms": 3_000,
        "max.poll.interval.ms": 300_000,
        "fetch.max.bytes": 1_000_000,
    }


def warm_up(client: Any) -> None:
    """Trigger the OAuth callback / metadata fetch before first use."""
    if hasattr(client, "poll"):
        client.poll(0)
    time.sleep(0)
