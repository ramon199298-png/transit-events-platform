"""Consumer + producer: turns raw GPS positions into trip lifecycle events.

  consumes  bus.location.v1   (group: trip-service)        key = bus_id
  produces  trip.events.v1    (started / stop_arrived / completed)  key = trip_id

Because positions are keyed by bus_id, all positions of a bus go to one partition and therefore
to one replica: the per-trip state below is partition-local. On a rebalance the new owner rebuilds
it from the next positions (production: externalize to Redis/Cosmos keyed by trip_id).
"""

from __future__ import annotations

import logging
import threading
from dataclasses import dataclass, field
from datetime import datetime

from transit import config, topics
from transit.consumer import EventContext, build_service_consumers
from transit.errors import PermanentError
from transit.events import BusLocation, CloudEvent, TripEvent, make_event
from transit.producer import EventProducer
from transit.routes import ROUTES, SECONDS_BETWEEN_STOPS, haversine_m
from transit.runtime import run_consumers, setup_observability

log = logging.getLogger("transit.trip_service")

SERVICE = "trip-service"
SOURCE = "/transit/operations/trip-service"
ARRIVAL_RADIUS_M = 60


@dataclass
class TripState:
    trip_id: str
    bus_id: str
    route_id: str
    started_at: datetime
    next_stop_idx: int = 0
    lock: threading.Lock = field(default_factory=threading.Lock)


class TripTracker:
    def __init__(self, producer: EventProducer):
        self.producer = producer
        self.trips: dict[str, TripState] = {}
        self._lock = threading.Lock()

    def _emit(
        self,
        state: TripState,
        status: str,
        seq: int | None = None,
        stop_id: str | None = None,
        delay: int = 0,
    ) -> None:
        payload = TripEvent(
            trip_id=state.trip_id,
            bus_id=state.bus_id,
            route_id=state.route_id,
            status=status,
            stop_id=stop_id,
            stop_sequence=seq,
            delay_seconds=delay,
        )
        event = make_event(
            SOURCE,
            f"transit.trip.{status}",
            payload,
            subject=state.trip_id,
            dedup_key=f"{state.trip_id}/{status}/{seq}",
        )
        self.producer.publish(topics.TRIP_EVENTS, event, key=state.trip_id)

    def handle(self, event: CloudEvent, _ctx: EventContext) -> None:
        loc = event.payload()
        if not isinstance(loc, BusLocation):
            raise PermanentError(f"unexpected event type {event.type} on {topics.BUS_LOCATION}")
        stops = ROUTES.get(loc.route_id)
        if stops is None:
            raise PermanentError(f"unknown route {loc.route_id}")

        with self._lock:
            state = self.trips.get(loc.trip_id)
            if state is None:
                state = TripState(loc.trip_id, loc.bus_id, loc.route_id, started_at=loc.recorded_at)
                self.trips[loc.trip_id] = state
                self._emit(state, "started")

        with state.lock:
            if state.next_stop_idx >= len(stops):
                return  # trip already completed; late/duplicate position
            stop = stops[state.next_stop_idx]
            if haversine_m(loc.lat, loc.lon, stop.lat, stop.lon) > ARRIVAL_RADIUS_M:
                return
            seq = state.next_stop_idx + 1
            scheduled = state.started_at.timestamp() + state.next_stop_idx * SECONDS_BETWEEN_STOPS
            delay = max(0, int(loc.recorded_at.timestamp() - scheduled))
            self._emit(state, "stop_arrived", seq=seq, stop_id=stop.stop_id, delay=delay)
            state.next_stop_idx += 1
            if state.next_stop_idx == len(stops):
                self._emit(state, "completed", seq=seq, stop_id=stop.stop_id, delay=delay)
                with self._lock:
                    self.trips.pop(loc.trip_id, None)
                log.info("trip %s completed", loc.trip_id)


def main() -> None:
    settings = config.load()
    setup_observability(settings)
    producer = EventProducer(settings)
    tracker = TripTracker(producer)
    consumers = build_service_consumers(settings, SERVICE, [topics.BUS_LOCATION], tracker.handle, producer)
    try:
        run_consumers(settings, consumers)
    finally:
        producer.flush()


if __name__ == "__main__":
    main()
