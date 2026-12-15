from transit.consumer import EventContext
from transit.events import BusLocation, TicketEvent, TripEvent, make_event
from transit.services.metrics_aggregator import MetricsAggregator

CTX = EventContext("t", "t", 0, 0, None, 0, {})


class Clock:
    def __init__(self):
        self.now = 1_000.0

    def __call__(self):
        return self.now


class RecordingSink:
    def __init__(self):
        self.calls = []

    def add(self, name, value, attrs=None):
        self.calls.append(("add", name, value, attrs or {}))

    def record(self, name, value, attrs=None):
        self.calls.append(("record", name, value, attrs or {}))


def _trip(status, delay=0, route="R1"):
    return make_event(
        "/t",
        f"transit.trip.{status}",
        TripEvent(trip_id="T1", bus_id="BUS-001", route_id=route, status=status, stop_sequence=1, delay_seconds=delay),
    )


def _ticket(status, fare=10.0):
    return make_event(
        "/t",
        f"transit.ticket.{status}",
        TicketEvent(ticket_id="K1", trip_id="T1", passenger_id="P1", status=status, fare_mxn=fare),
    )


def _loc(bus="BUS-001", route="R1"):
    return make_event(
        "/t",
        "transit.bus.location",
        BusLocation(bus_id=bus, route_id=route, trip_id="T1", lat=19.4, lon=-99.1, speed_kmh=30, heading=0),
    )


def test_window_summary_per_route_on_time_and_revenue():
    clock, sink = Clock(), RecordingSink()
    agg = MetricsAggregator(sink, clock=clock)
    for delay in (0, 60, 600, 1200):
        agg.handle(_trip("stop_arrived", delay), CTX)
    agg.handle(_trip("completed"), CTX)
    agg.handle(_ticket("purchased", 12.0), CTX)
    agg.handle(_ticket("purchased", 12.0), CTX)
    agg.handle(_ticket("refunded", 12.0), CTX)
    clock.now += 60
    s = agg.flush_window()
    assert s["routes"]["R1"] == {"arrivals": 4, "on_time_pct": 50.0, "avg_delay_s": 465.0, "max_delay_s": 1200}
    assert s["tickets"] == {"purchased": 2, "refunded": 1}
    assert s["revenue_mxn"] == 12.0
    assert s["trips_completed"] == 1
    assert ("record", "transit.trip.delay_seconds", 1200, {"route_id": "R1"}) in sink.calls
    assert ("add", "transit.trip.stop_arrivals", 1, {"route_id": "R1", "on_time": "false"}) in sink.calls
    # next window starts empty
    assert agg.flush_window()["routes"] == {}


def test_bus_silence_gauge_and_forgetting():
    clock = Clock()
    agg = MetricsAggregator(clock=clock)
    agg.handle(_loc("BUS-001"), CTX)
    clock.now += 400
    agg.handle(_loc("BUS-002", "R2"), CTX)
    silence = dict((a["bus_id"], s) for s, a in agg.silence())
    assert silence == {"BUS-001": 400.0, "BUS-002": 0.0}
    clock.now += 3600
    assert [a["bus_id"] for _, a in agg.silence()] == ["BUS-002"]


def test_invalid_payload_is_counted_not_raised():
    agg = MetricsAggregator()
    bad = make_event(
        "/t", "transit.trip.stop_arrived", TripEvent(trip_id="T", bus_id="B", route_id="R1", status="stop_arrived")
    )
    bad.data["delay_seconds"] = "not-a-number"
    agg.handle(bad, CTX)
    assert agg.invalid == 1
