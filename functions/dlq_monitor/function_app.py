"""DLQ monitor (Azure Functions, Python v2 model).

Reads every *.dlq event hub through the AMQP consumer group "dlq-monitor" (provisioned by
Terraform; it is independent of the Kafka consumer groups used by the microservices), logs a
structured record that KQL can query, and posts a compact alert to Microsoft Teams.

Connection is identity-based: app setting EventHubConnection__fullyQualifiedNamespace + managed identity.
"""

from __future__ import annotations

import json
import logging
import os
import urllib.request

import azure.functions as func

app = func.FunctionApp()

DLQ_HUBS = ["trip-service.dlq", "ticketing-service.dlq", "notification-service.dlq"]


def summarize(event: func.EventHubEvent, hub: str) -> dict:
    props = {k: (v.decode() if isinstance(v, bytes) else v) for k, v in (event.metadata.get("Properties") or {}).items()}
    body = event.get_body()
    try:
        ce = json.loads(body)
        ce_type, ce_id = ce.get("type"), ce.get("id")
    except (ValueError, AttributeError):
        ce_type, ce_id = None, None
    return {
        "dlq": hub,
        "service": hub.removesuffix(".dlq"),
        "event_type": ce_type,
        "event_id": ce_id,
        "error_type": props.get("x-error-type"),
        "error_message": props.get("x-error-message"),
        "original_topic": props.get("x-original-topic"),
        "attempt": props.get("x-attempt"),
        "partition_key": event.partition_key,
        "environment": os.environ.get("ENVIRONMENT"),
    }


def notify_teams(records: list[dict]) -> None:
    url = os.environ.get("TEAMS_WEBHOOK_URL", "")
    if not url.startswith("https://"):  # unresolved Key Vault reference or not configured
        return
    lines = [f"- **{r['service']}** `{r['event_type']}` {r['error_type']}: {r['error_message']}" for r in records[:10]]
    payload = {"text": f"{len(records)} event(s) dead-lettered in {records[0]['environment']}\n" + "\n".join(lines)}
    req = urllib.request.Request(  # noqa: S310 - https enforced above, URL comes from Key Vault
        url, data=json.dumps(payload).encode(), headers={"Content-Type": "application/json"}
    )
    try:
        urllib.request.urlopen(req, timeout=10)  # noqa: S310 - URL comes from Key Vault
    except OSError as exc:
        logging.warning("teams notification failed: %s", exc)


def _make(hub: str):
    def handler(events: list[func.EventHubEvent]) -> None:
        records = [summarize(e, hub) for e in events]
        for r in records:
            # customDimensions in App Insights: traces | where message == "dead_letter" | extend d=customDimensions
            logging.error("dead_letter", extra={"custom_dimensions": r})
        notify_teams(records)

    return handler


for _hub in DLQ_HUBS:
    app.function_name(name=f"dlq_{_hub.replace('.', '_').replace('-', '_')}")(
        app.event_hub_message_trigger(
            arg_name="events",
            event_hub_name=_hub,
            connection="EventHubConnection",
            consumer_group="dlq-monitor",
            cardinality=func.Cardinality.MANY,
        )(_make(_hub))
    )
