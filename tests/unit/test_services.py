from fastapi.testclient import TestClient

from transit import topics
from transit.config import Settings
from transit.consumer import EventContext
from transit.errors import PermanentError, TransientError
from transit.events import BusLocation, TicketEvent, decode, make_event
from transit.kafka_config import consumer_config, producer_config
from transit.producer import EventProducer
from transit.routes import ROUTES
from transit.services.notification_service import NotificationProvider, make_handler
from transit.services.ticketing_service import TicketStore, create_app
from transit.services.trip_service import TripTracker

from .fakes import FakeRawProducer

CTX = EventContext("t", "t", 0, 0, None, 0, {})


def _producer():
    raw = FakeRawProducer()
    return EventProducer(Settings(service_name="test"), producer=raw), raw


def _loc(lat, lon, trip="R1-BUS-001-x"):
    return make_event(
        "/t",
        "transit.bus.location",
        BusLocation(bus_id="BUS-001", route_id="R1", trip_id=trip, lat=lat, lon=lon, speed_kmh=30, heading=0),
    )


def test_trip_tracker_emits_full_lifecycle_keyed_by_trip():
    prod, raw = _producer()
    tracker = TripTracker(prod)
    for stop in ROUTES["R1"]:
        tracker.handle(_loc(stop.lat, stop.lon), CTX)
    types = [decode(m.value()).type for m in raw.produced]
    assert types[0] == "transit.trip.started"
    assert types.count("transit.trip.stop_arrived") == len(ROUTES["R1"])
    assert types[-1] == "transit.trip.completed"
    assert {m.topic() for m in raw.produced} == {topics.TRIP_EVENTS}
    assert {m.key() for m in raw.produced} == {b"R1-BUS-001-x"}


def test_trip_events_have_deterministic_ids_for_effectively_once():
    ids = []
    for _ in range(2):
        prod, raw = _producer()
        TripTracker(prod).handle(_loc(ROUTES["R1"][0].lat, ROUTES["R1"][0].lon), CTX)
        ids.append([decode(m.value()).id for m in raw.produced])
    assert ids[0] == ids[1]


def test_notification_missing_contact_is_permanent():
    handler = make_handler(NotificationProvider(0.0))
    ev = make_event(
        "/t",
        "transit.ticket.purchased",
        TicketEvent(ticket_id="1", trip_id="T", passenger_id="p", status="purchased", fare_mxn=10),
    )
    try:
        handler(ev, CTX)
        raise AssertionError("expected PermanentError")
    except PermanentError:
        pass


def test_notification_provider_outage_is_transient():
    handler = make_handler(NotificationProvider(1.0))
    ev = make_event(
        "/t",
        "transit.ticket.purchased",
        TicketEvent(ticket_id="1", trip_id="T", passenger_id="p", status="purchased", fare_mxn=10, contact="a@b.c"),
    )
    try:
        handler(ev, CTX)
        raise AssertionError("expected TransientError")
    except TransientError:
        pass


def test_ticket_api_publishes_before_answering():
    prod, raw = _producer()
    client = TestClient(create_app(prod, TicketStore()))
    r = client.post("/tickets", json={"trip_id": "T1", "passenger_id": "p1", "fare_mxn": 450, "contact": "x@y.z"})
    assert r.status_code == 201
    tid = r.json()["ticket_id"]
    assert raw.produced[-1].topic() == topics.TICKETING_EVENTS and raw.produced[-1].key() == b"T1"
    assert client.post(f"/tickets/{tid}/validate").json()["status"] == "validated"
    assert client.post(f"/tickets/{tid}/validate").status_code == 409


def test_eventhubs_client_config_follows_microsoft_recommendations():
    s = Settings(
        service_name="svc",
        kafka_mode="eventhubs-sas",
        eventhubs_namespace_fqdn="ns.servicebus.windows.net",
        eventhubs_connection_string="Endpoint=sb://ns/;SharedAccessKeyName=x;SharedAccessKey=y",
    )
    p = producer_config(s)
    c = consumer_config(s, "g")
    assert p["bootstrap.servers"] == "ns.servicebus.windows.net:9093"
    assert p["security.protocol"] == "SASL_SSL" and p["sasl.username"] == "$ConnectionString"
    assert p["metadata.max.age.ms"] < 240_000 and p["connections.max.idle.ms"] < 240_000
    assert p["request.timeout.ms"] >= 60_000 and p["message.max.bytes"] < 1_046_528
    assert p["enable.idempotence"] is True and p["acks"] == "all"
    assert c["enable.auto.offset.store"] is False
    assert c["max.poll.interval.ms"] > c["session.timeout.ms"]
