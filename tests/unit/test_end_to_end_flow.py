"""Broker-less end-to-end flow: simulator -> trip-service -> ticketing/notification -> retry -> DLQ -> replay.

Wires the real handlers, routers and ResilientConsumers through an in-memory "broker" so the whole
event chain (including retry topic delays and dead-lettering) is verified on every CI run.
The same scenario runs against a real broker in tests/integration (GitHub Actions Kafka service).
"""

from collections import defaultdict

from transit import topics
from transit.config import Settings
from transit.consumer import FailureRouter, ResilientConsumer, headers_dict
from transit.events import TicketEvent, decode, make_event
from transit.producer import EventProducer
from transit.routes import ROUTES
from transit.services.bus_location_simulator import SOURCE as SIM_SOURCE
from transit.services.bus_location_simulator import trip_positions
from transit.services.notification_service import NotificationProvider, make_handler
from transit.services.trip_service import TripTracker

from .fakes import FakeConsumer, FakeMessage


class MemoryBroker:
    """Topic -> list of messages; producers append, consumer groups keep their own cursor."""

    def __init__(self):
        self.log = defaultdict(list)
        self.cursors = defaultdict(int)

    def produce(self, topic, value=None, key=None, headers=None, on_delivery=None):
        msg = FakeMessage(topic, value, key, headers, offset=len(self.log[topic]))
        self.log[topic].append(msg)
        if on_delivery:
            on_delivery(None, msg)

    def poll(self, _t=0):
        return 0

    def flush(self, _t=0):
        return 0

    def drain(self, group, topic, consumer):
        n = 0
        while self.cursors[(group, topic)] < len(self.log[topic]):
            msg = self.log[topic][self.cursors[(group, topic)]]
            self.cursors[(group, topic)] += 1
            consumer.process(msg)
            n += 1
        return n


def settings(name):
    return Settings(service_name=name, inline_retries=1, inline_backoff_s=0, max_retry_topic_attempts=2, retry_delays_s=(0,))


def test_full_event_chain_with_retries_and_dead_letter():
    broker = MemoryBroker()
    producer = EventProducer(settings("sim"), producer=broker)

    # 1. simulator publishes one full trip on route R1, keyed by bus
    from transit.events import BusLocation

    for lat, lon in trip_positions("R1", steps_per_leg=3):
        loc = BusLocation(bus_id="BUS-007", route_id="R1", trip_id="TRIP-1", lat=lat, lon=lon, speed_kmh=30, heading=0)
        producer.publish(topics.BUS_LOCATION, make_event(SIM_SOURCE, "transit.bus.location", loc), key="BUS-007")

    # 2. trip-service consumes positions and emits lifecycle events
    trip_svc = settings("trip-service")
    trip_consumer = ResilientConsumer(
        trip_svc,
        "trip-service",
        [topics.BUS_LOCATION],
        TripTracker(producer).handle,
        FailureRouter(trip_svc, producer, "trip-service"),
        consumer=FakeConsumer(),
        sleep=lambda _s: None,
    )
    broker.drain("trip-service", topics.BUS_LOCATION, trip_consumer)
    trip_types = [decode(m.value()).type for m in broker.log[topics.TRIP_EVENTS]]
    assert trip_types[0] == "transit.trip.started" and trip_types[-1] == "transit.trip.completed"
    assert trip_types.count("transit.trip.stop_arrived") == len(ROUTES["R1"])

    # 3. tickets: one with contact (deliverable), one without (poison for notification-service)
    for tid, contact in (("T-ok", "rider@example.com"), ("T-bad", None)):
        t = TicketEvent(ticket_id=tid, trip_id="TRIP-1", passenger_id="P", status="purchased", fare_mxn=420, contact=contact)
        producer.publish(topics.TICKETING_EVENTS, make_event("/ticketing", "transit.ticket.purchased", t), key="TRIP-1")

    # 4. notification-service with a provider that is DOWN -> everything transient goes to retry
    notif = settings("notification-service")
    provider = NotificationProvider(failure_rate=1.0)
    router = FailureRouter(notif, producer, "notification-service")
    main = ResilientConsumer(
        notif, "notification-service", [], make_handler(provider), router, consumer=FakeConsumer(), sleep=lambda _s: None
    )
    retry = ResilientConsumer(
        notif,
        "notification-service-retry",
        [],
        make_handler(provider),
        router,
        is_retry_consumer=True,
        consumer=FakeConsumer(),
        sleep=lambda _s: None,
    )
    broker.drain("notification-service", topics.TICKETING_EVENTS, main)
    retry_t, dlq_t = topics.retry_topic("notification-service"), topics.dlq_topic("notification-service")
    assert len(broker.log[retry_t]) == 1  # T-ok: transient
    assert len(broker.log[dlq_t]) == 1  # T-bad: permanent, no retries wasted
    assert headers_dict(broker.log[dlq_t][0])["x-error-type"] == "PermanentError"

    # 5. provider still down: retry attempts exhaust -> DLQ
    while broker.drain("notification-service-retry", retry_t, retry):
        pass
    assert len(broker.log[dlq_t]) == 2
    exhausted = headers_dict(broker.log[dlq_t][1])
    assert exhausted["x-error-type"] == "TransientError"
    assert exhausted["x-original-topic"] == topics.TICKETING_EVENTS

    # 6. provider recovers; operator replays the DLQ into the retry topic (what dlq-replayer does)
    provider.failure_rate = 0.0
    for msg in broker.log[dlq_t]:
        hdrs = [(k, v) for k, v in msg.headers() if k not in ("x-attempt", "x-not-before-ms")]
        broker.produce(retry_t, msg.value(), msg.key(), hdrs + [("x-attempt", b"0"), ("x-not-before-ms", b"0")])
    broker.drain("notification-service-retry", retry_t, retry)
    assert [to for to, _ in provider.sent] == ["rider@example.com"]
    assert len(broker.log[dlq_t]) == 3  # the contact-less ticket is dead-lettered again: needs a data fix
