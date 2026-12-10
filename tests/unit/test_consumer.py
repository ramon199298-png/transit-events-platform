import time

import pytest

from transit.config import Settings
from transit.consumer import (
    H_ATTEMPT,
    H_ERROR_TYPE,
    H_NOT_BEFORE,
    H_ORIGINAL_TOPIC,
    FailureRouter,
    ResilientConsumer,
    headers_dict,
)
from transit.errors import PermanentError, TransientError
from transit.events import BusLocation, encode, make_event
from transit.producer import EventProducer

from .fakes import FakeConsumer, FakeMessage, FakeRawProducer

SERVICE = "trip-service"


def settings(**kw):
    base = dict(
        service_name=SERVICE,
        inline_retries=2,
        inline_backoff_s=0.0,
        max_retry_topic_attempts=3,
        retry_delays_s=(5, 30, 120),
    )
    base.update(kw)
    return Settings(**base)


def event_bytes():
    loc = BusLocation(bus_id="BUS-1", route_id="R1", trip_id="T1", lat=19.4, lon=-99.1, speed_kmh=20, heading=10)
    return encode(make_event("/test", "transit.bus.location", loc))


def build(handler, *, retry=False, s=None):
    s = s or settings()
    raw = FakeRawProducer()
    prod = EventProducer(s, producer=raw)
    router = FailureRouter(s, prod, SERVICE)
    consumer = FakeConsumer()
    rc = ResilientConsumer(
        s,
        "g",
        ["bus.location.v1"],
        handler,
        router,
        is_retry_consumer=retry,
        consumer=consumer,
        sleep=lambda _s: None,
    )
    return rc, raw, consumer


def test_success_stores_offset_and_parks_nothing():
    calls = []
    rc, raw, consumer = build(lambda e, c: calls.append(e.id))
    msg = FakeMessage("bus.location.v1", event_bytes(), offset=7)
    assert rc.process(msg) == "processed"
    assert consumer.stored == [7]
    assert raw.produced == []
    assert len(calls) == 1


def test_transient_is_retried_inline_then_succeeds():
    attempts = {"n": 0}

    def flaky(_e, _c):
        attempts["n"] += 1
        if attempts["n"] < 3:
            raise TransientError("503")

    rc, raw, _ = build(flaky)
    assert rc.process(FakeMessage("bus.location.v1", event_bytes())) == "processed"
    assert attempts["n"] == 3
    assert raw.produced == []


def test_transient_exhausting_inline_retries_goes_to_retry_topic_with_delay():
    def always_fail(_e, _c):
        raise TransientError("503")

    rc, raw, consumer = build(always_fail)
    before = int(time.time() * 1000)
    assert rc.process(FakeMessage("bus.location.v1", event_bytes(), offset=3)) == "retried"
    parked = raw.produced[0]
    h = headers_dict(parked)
    assert parked.topic() == "trip-service.retry"
    assert h[H_ATTEMPT] == "1"
    assert h[H_ORIGINAL_TOPIC] == "bus.location.v1"
    assert int(h[H_NOT_BEFORE]) >= before + 5000
    assert consumer.stored == [3]  # source offset advances only after the copy is parked


def test_permanent_error_goes_straight_to_dlq():
    def bad(_e, _c):
        raise PermanentError("no contact")

    rc, raw, _ = build(bad)
    assert rc.process(FakeMessage("bus.location.v1", event_bytes())) == "dead_lettered"
    assert raw.produced[0].topic() == "trip-service.dlq"
    assert headers_dict(raw.produced[0])[H_ERROR_TYPE] == "PermanentError"


def test_poison_message_goes_to_dlq_without_calling_handler():
    called = []
    rc, raw, _ = build(lambda e, c: called.append(1))
    assert rc.process(FakeMessage("bus.location.v1", b"{not json")) == "dead_lettered"
    assert called == []
    assert raw.produced[0].value() == b"{not json"  # original bytes preserved for forensics


def test_retry_attempts_exhausted_goes_to_dlq_keeping_original_topic():
    def always_fail(_e, _c):
        raise TransientError("still down")

    rc, raw, _ = build(always_fail, retry=True)
    headers = [(H_ATTEMPT, b"3"), (H_ORIGINAL_TOPIC, b"bus.location.v1"), (H_NOT_BEFORE, b"0")]
    msg = FakeMessage("trip-service.retry", event_bytes(), headers=headers)
    assert rc.process(msg) == "dead_lettered"
    h = headers_dict(raw.produced[0])
    assert raw.produced[0].topic() == "trip-service.dlq"
    assert h[H_ORIGINAL_TOPIC] == "bus.location.v1"
    assert h[H_ATTEMPT] == "3"


def test_retry_consumer_waits_until_not_before_and_pauses_partition():
    slept = []
    s = settings()
    raw = FakeRawProducer()
    router = FailureRouter(s, EventProducer(s, producer=raw), SERVICE)
    consumer = FakeConsumer()
    rc = ResilientConsumer(
        s,
        "g",
        ["x"],
        lambda e, c: None,
        router,
        is_retry_consumer=True,
        consumer=consumer,
        sleep=lambda d: (slept.append(d), time.sleep(0.01)),
    )
    nb = str(int(time.time() * 1000) + 50).encode()
    rc.process(FakeMessage("trip-service.retry", event_bytes(), headers=[(H_ATTEMPT, b"1"), (H_NOT_BEFORE, nb)]))
    assert consumer.paused and consumer.resumed
    assert slept


def test_duplicate_event_ids_are_skipped():
    calls = []
    rc, _, consumer = build(lambda e, c: calls.append(1))
    payload = event_bytes()
    rc.process(FakeMessage("bus.location.v1", payload, offset=1))
    assert rc.process(FakeMessage("bus.location.v1", payload, offset=2)) == "duplicate"
    assert calls == [1]
    assert consumer.stored == [1, 2]


def test_offset_not_stored_if_parking_fails():
    s = settings()
    raw = FakeRawProducer(fail=True)
    router = FailureRouter(s, EventProducer(s, producer=raw), SERVICE)
    consumer = FakeConsumer()

    def bad(_e, _c):
        raise PermanentError("x")

    rc = ResilientConsumer(s, "g", ["x"], bad, router, consumer=consumer, sleep=lambda _s: None)
    with pytest.raises(RuntimeError):
        rc.process(FakeMessage("bus.location.v1", event_bytes()))
    assert consumer.stored == []


@pytest.mark.parametrize("attempt,expected", [(1, 5), (2, 30), (3, 120), (9, 120)])
def test_retry_backoff_schedule(attempt, expected):
    assert settings().retry_delay_for(attempt) == expected
