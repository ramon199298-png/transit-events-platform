"""Producer: simulates the AVL/GPS units on board each bus.

Publishes to bus.location.v1 keyed by bus_id, so every position of one bus lands in the same
partition and is consumed in order.
"""

from __future__ import annotations

import logging
import os
import random
import threading
import time
from datetime import UTC, datetime

from transit import config, topics
from transit.events import BusLocation, make_event
from transit.producer import EventProducer
from transit.routes import ROUTES
from transit.runtime import install_signal_handlers, setup_observability

log = logging.getLogger("transit.bus_location_simulator")

SOURCE = "/transit/avl/bus-location-simulator"


def trip_positions(route_id: str, steps_per_leg: int):
    stops = ROUTES[route_id]
    for a, b in zip(stops, stops[1:], strict=False):
        for i in range(steps_per_leg):
            f = i / steps_per_leg
            yield a.lat + (b.lat - a.lat) * f, a.lon + (b.lon - a.lon) * f
    yield stops[-1].lat, stops[-1].lon


def run_bus(
    bus_id: str,
    route_id: str,
    producer: EventProducer,
    interval: float,
    steps: int,
    stop: threading.Event,
    max_trips: int,
) -> None:
    trips = 0
    while not stop.is_set() and (max_trips <= 0 or trips < max_trips):
        trip_id = f"{route_id}-{bus_id}-{datetime.now(UTC):%Y%m%d%H%M%S}"
        for lat, lon in trip_positions(route_id, steps):
            if stop.is_set():
                return
            loc = BusLocation(
                bus_id=bus_id,
                route_id=route_id,
                trip_id=trip_id,
                lat=lat + random.uniform(-0.00003, 0.00003),
                lon=lon + random.uniform(-0.00003, 0.00003),
                speed_kmh=round(random.uniform(12, 45), 1),
                heading=round(random.uniform(0, 359), 1),
            )
            producer.publish(topics.BUS_LOCATION, make_event(SOURCE, "transit.bus.location", loc, bus_id), key=bus_id)
            time.sleep(interval * random.uniform(0.8, 1.2))
        trips += 1
        log.info("bus %s finished trip %s", bus_id, trip_id)


def main() -> None:
    settings = config.load()
    setup_observability(settings)
    stop = threading.Event()
    install_signal_handlers(stop)
    producer = EventProducer(settings)

    n_buses = int(os.environ.get("SIM_BUSES", "6"))
    interval = float(os.environ.get("SIM_INTERVAL_SECONDS", "1.0"))
    steps = int(os.environ.get("SIM_STEPS_PER_LEG", "8"))
    max_trips = int(os.environ.get("SIM_MAX_TRIPS", "0"))  # 0 = forever
    route_ids = list(ROUTES)

    threads = [
        threading.Thread(
            target=run_bus,
            args=(f"BUS-{i:03d}", route_ids[i % len(route_ids)], producer, interval, steps, stop, max_trips),
            daemon=True,
        )
        for i in range(1, n_buses + 1)
    ]
    for t in threads:
        t.start()
    log.info("simulating %s buses every ~%ss", n_buses, interval)
    try:
        while any(t.is_alive() for t in threads) and not stop.is_set():
            time.sleep(5)
            log.info("delivered=%s failed=%s", producer.delivered, producer.failed)
    finally:
        stop.set()
        producer.flush()


if __name__ == "__main__":
    main()
