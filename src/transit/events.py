"""Event contracts. Every message is a CloudEvents 1.0 envelope (structured JSON mode).

Versioning rule: additive, optional fields only within a topic version (v1). A breaking
change means a new topic (bus.location.v2) and a dual-publish migration window.
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from typing import Any, Literal

from pydantic import BaseModel, Field, ValidationError

from transit.errors import PermanentError


def _now() -> datetime:
    return datetime.now(UTC)


# ---------- payloads ----------
class BusLocation(BaseModel):
    bus_id: str
    route_id: str
    trip_id: str
    lat: float = Field(ge=-90, le=90)
    lon: float = Field(ge=-180, le=180)
    speed_kmh: float = Field(ge=0, le=200)
    heading: float = Field(ge=0, lt=360)
    recorded_at: datetime = Field(default_factory=_now)


class TripEvent(BaseModel):
    trip_id: str
    bus_id: str
    route_id: str
    status: Literal["started", "stop_arrived", "completed"]
    stop_id: str | None = None
    stop_sequence: int | None = None
    delay_seconds: int = 0
    occurred_at: datetime = Field(default_factory=_now)


class TicketEvent(BaseModel):
    ticket_id: str
    trip_id: str
    passenger_id: str
    status: Literal["purchased", "validated", "expired", "refunded"]
    fare_mxn: float = Field(ge=0)
    contact: str | None = None  # email/phone used by notification-service
    occurred_at: datetime = Field(default_factory=_now)


PAYLOADS: dict[str, type[BaseModel]] = {
    "transit.bus.location": BusLocation,
    "transit.trip.started": TripEvent,
    "transit.trip.stop_arrived": TripEvent,
    "transit.trip.completed": TripEvent,
    "transit.ticket.purchased": TicketEvent,
    "transit.ticket.validated": TicketEvent,
    "transit.ticket.expired": TicketEvent,
    "transit.ticket.refunded": TicketEvent,
}


# ---------- envelope ----------
class CloudEvent(BaseModel):
    specversion: Literal["1.0"] = "1.0"
    id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    source: str
    type: str
    subject: str | None = None
    time: datetime = Field(default_factory=_now)
    datacontenttype: Literal["application/json"] = "application/json"
    data: dict[str, Any]

    def payload(self) -> BaseModel:
        model = PAYLOADS.get(self.type)
        if model is None:
            raise PermanentError(f"unknown event type {self.type}")
        try:
            return model.model_validate(self.data)
        except ValidationError as exc:
            raise PermanentError(f"invalid payload for {self.type}: {exc.errors()[:3]}") from exc


def make_event(
    source: str, type_: str, payload: BaseModel, subject: str | None = None, dedup_key: str | None = None
) -> CloudEvent:
    """dedup_key -> deterministic event id (UUIDv5). A service that re-processes the same input
    after a crash emits the *same* id, so downstream idempotency checks drop the duplicate.
    Event Hubs has no Kafka transactions on Standard, so this is how we get effectively-once."""
    kwargs: dict[str, Any] = {}
    if dedup_key:
        kwargs["id"] = str(uuid.uuid5(uuid.NAMESPACE_URL, f"{type_}/{dedup_key}"))
    return CloudEvent(source=source, type=type_, subject=subject, data=payload.model_dump(mode="json"), **kwargs)


def encode(event: CloudEvent) -> bytes:
    return event.model_dump_json().encode()


def decode(raw: bytes | None) -> CloudEvent:
    if raw is None:
        raise PermanentError("empty message value (tombstone) is not a valid event here")
    try:
        return CloudEvent.model_validate_json(raw)
    except ValidationError as exc:
        raise PermanentError(f"not a valid CloudEvent: {exc.errors()[:3]}") from exc
