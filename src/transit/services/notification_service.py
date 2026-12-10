"""Consumer that fans out passenger notifications. Its downstream (SMS/e-mail/push provider) is
deliberately flaky so the retry topic and the dead-letter topic are exercised.

  consumes trip.events.v1 + ticketing.events.v1  (group: notification-service)
  failures -> notification-service.retry -> ... -> notification-service.dlq
"""

from __future__ import annotations

import logging
import os
import random

from transit import config, topics
from transit.consumer import EventContext, build_service_consumers
from transit.errors import PermanentError, TransientError
from transit.events import CloudEvent, TicketEvent, TripEvent
from transit.producer import EventProducer
from transit.runtime import run_consumers, setup_observability

log = logging.getLogger("transit.notification_service")

SERVICE = "notification-service"
DELAY_ALERT_SECONDS = int(os.environ.get("DELAY_ALERT_SECONDS", "300"))


class NotificationProvider:
    """Simulated external provider: fails FAILURE_RATE of calls with a transient error."""

    def __init__(self, failure_rate: float):
        self.failure_rate = failure_rate
        self.sent: list[tuple[str, str]] = []

    def send(self, to: str, text: str) -> None:
        if random.random() < self.failure_rate:
            raise TransientError("provider returned HTTP 503")
        self.sent.append((to, text))
        log.info("notification sent to=%s text=%s", to, text)


def make_handler(provider: NotificationProvider):
    def handle(event: CloudEvent, ctx: EventContext) -> None:
        payload = event.payload()
        if isinstance(payload, TicketEvent):
            if payload.status not in ("purchased", "expired"):
                return
            if not payload.contact:
                # A retry will never fix missing data -> straight to the DLT for a human to look at.
                raise PermanentError(f"ticket {payload.ticket_id} has no contact")
            provider.send(payload.contact, f"Ticket {payload.ticket_id[:8]} {payload.status} for trip {payload.trip_id}")
        elif isinstance(payload, TripEvent):
            if payload.status == "stop_arrived" and payload.delay_seconds >= DELAY_ALERT_SECONDS:
                provider.send(
                    f"route:{payload.route_id}",
                    f"Bus {payload.bus_id} running {payload.delay_seconds // 60} min late",
                )
        if ctx.attempt:
            log.info("event %s succeeded on retry attempt %s", event.id, ctx.attempt)

    return handle


def main() -> None:
    settings = config.load()
    setup_observability(settings)
    producer = EventProducer(settings, client_suffix="parking")
    provider = NotificationProvider(float(os.environ.get("FAILURE_RATE", "0.2")))
    consumers = build_service_consumers(
        settings, SERVICE, [topics.TRIP_EVENTS, topics.TICKETING_EVENTS], make_handler(provider), producer
    )
    try:
        run_consumers(settings, consumers)
    finally:
        producer.flush()


if __name__ == "__main__":
    main()
