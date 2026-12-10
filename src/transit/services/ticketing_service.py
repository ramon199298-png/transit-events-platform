"""HTTP API + producer + consumer for tickets.

REST  POST /tickets, POST /tickets/{id}/validate, GET /tickets/{id}
produces  ticketing.events.v1  key = trip_id (tickets of one trip stay ordered)
consumes  trip.events.v1 (group: ticketing-service) -> expires unused tickets when a trip completes
"""

from __future__ import annotations

import logging
import os
import threading
import uuid

import uvicorn
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

from transit import config, topics
from transit.consumer import EventContext, build_service_consumers
from transit.events import CloudEvent, TicketEvent, TripEvent, make_event
from transit.producer import EventProducer
from transit.runtime import Health, setup_observability

log = logging.getLogger("transit.ticketing_service")

SERVICE = "ticketing-service"
SOURCE = "/transit/commerce/ticketing-service"


class PurchaseRequest(BaseModel):
    trip_id: str
    passenger_id: str
    fare_mxn: float = Field(ge=0)
    contact: str | None = None


class TicketStore:
    """In-memory store for the demo; production: Azure SQL / Cosmos DB with the ticket_id as key."""

    def __init__(self) -> None:
        self.tickets: dict[str, TicketEvent] = {}
        self.lock = threading.Lock()

    def put(self, t: TicketEvent) -> None:
        with self.lock:
            self.tickets[t.ticket_id] = t

    def get(self, ticket_id: str) -> TicketEvent | None:
        return self.tickets.get(ticket_id)

    def unused_for_trip(self, trip_id: str) -> list[TicketEvent]:
        with self.lock:
            return [t for t in self.tickets.values() if t.trip_id == trip_id and t.status == "purchased"]


def create_app(producer: EventProducer, store: TicketStore, health: Health | None = None) -> FastAPI:
    app = FastAPI(title="ticketing-service")

    def _publish(t: TicketEvent) -> None:
        event = make_event(
            SOURCE,
            f"transit.ticket.{t.status}",
            t,
            subject=t.ticket_id,
            dedup_key=f"{t.ticket_id}/{t.status}",
        )
        try:
            producer.publish_and_wait(topics.TICKETING_EVENTS, event, key=t.trip_id)
        except (TimeoutError, ConnectionError) as exc:
            raise HTTPException(503, f"event bus unavailable: {exc}") from exc

    @app.post("/tickets", status_code=201)
    def purchase(req: PurchaseRequest) -> TicketEvent:
        ticket = TicketEvent(ticket_id=str(uuid.uuid4()), status="purchased", **req.model_dump())
        _publish(ticket)  # durable in the broker before we answer 201
        store.put(ticket)
        return ticket

    @app.post("/tickets/{ticket_id}/validate")
    def validate(ticket_id: str) -> TicketEvent:
        t = store.get(ticket_id)
        if t is None:
            raise HTTPException(404, "ticket not found")
        if t.status != "purchased":
            raise HTTPException(409, f"ticket is {t.status}")
        validated = t.model_copy(update={"status": "validated"})
        _publish(validated)
        store.put(validated)
        return validated

    @app.get("/tickets/{ticket_id}")
    def get(ticket_id: str) -> TicketEvent:
        t = store.get(ticket_id)
        if t is None:
            raise HTTPException(404, "ticket not found")
        return t

    @app.get("/healthz")
    def healthz() -> dict:
        ok = health.ok() if health else True
        if not ok:
            raise HTTPException(503, "consumer loop stalled")
        return {"healthy": True, "consumers": health.stats() if health else {}}

    return app


def make_trip_handler(producer: EventProducer, store: TicketStore):
    def handle(event: CloudEvent, _ctx: EventContext) -> None:
        trip = event.payload()
        if not isinstance(trip, TripEvent) or trip.status != "completed":
            return
        for t in store.unused_for_trip(trip.trip_id):
            expired = t.model_copy(update={"status": "expired"})
            ev = make_event(
                SOURCE,
                "transit.ticket.expired",
                expired,
                subject=t.ticket_id,
                dedup_key=f"{t.ticket_id}/expired",
            )
            producer.publish(topics.TICKETING_EVENTS, ev, key=t.trip_id)
            store.put(expired)
        producer.flush(10)

    return handle


def main() -> None:
    settings = config.load()
    setup_observability(settings)
    producer = EventProducer(settings)
    store = TicketStore()
    consumers = build_service_consumers(
        settings, SERVICE, [topics.TRIP_EVENTS], make_trip_handler(producer, store), producer
    )
    stop = threading.Event()
    for c in consumers:
        threading.Thread(target=c.run, args=(stop,), name=c.group_id, daemon=True).start()
    app = create_app(producer, store, Health(consumers))
    try:
        uvicorn.run(app, host="0.0.0.0", port=int(os.environ.get("PORT", "8000")), log_config=None)
    finally:
        stop.set()
        producer.flush()


if __name__ == "__main__":
    main()
