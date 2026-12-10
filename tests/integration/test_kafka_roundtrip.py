"""Runs against a real broker: local docker compose, the Kafka service container in CI, or
Event Hubs (KAFKA_MODE=eventhubs-oauth + EVENTHUBS_NAMESPACE_FQDN) as a post-deploy smoke test.

  pytest -m integration tests/integration
"""

import threading
import time
import uuid

import pytest
from confluent_kafka import Consumer

from transit import config, topics
from transit.consumer import build_service_consumers
from transit.errors import PermanentError
from transit.events import TicketEvent, make_event
from transit.kafka_config import consumer_config
from transit.producer import EventProducer

pytestmark = pytest.mark.integration


def test_produce_consume_and_dead_letter_roundtrip():
    s = config.load()
    run_id = uuid.uuid4().hex[:8]
    service = "notification-service"
    producer = EventProducer(s)
    seen: list[str] = []

    def handler(event, _ctx):
        payload = event.payload()
        if not payload.ticket_id.startswith(run_id):
            return  # older events in the topic, not ours
        if payload.ticket_id.endswith("poison"):
            raise PermanentError("poison for test")
        seen.append(payload.ticket_id)

    good = TicketEvent(ticket_id=f"{run_id}-ok", trip_id=run_id, passenger_id="p", status="purchased", fare_mxn=1)
    bad = good.model_copy(update={"ticket_id": f"{run_id}-poison"})
    for t in (good, bad):
        producer.publish(topics.TICKETING_EVENTS, make_event("/it", "transit.ticket.purchased", t), key=run_id)
    assert producer.flush(30) == 0

    # unique consumer groups per run so the test never steals offsets from real services
    s_test = config.Settings(**{**s.__dict__, "service_name": f"it-{run_id}"})
    consumers = build_service_consumers(s_test, service, [topics.TICKETING_EVENTS], handler, producer)
    for c in consumers:
        c.group_id = f"it-{run_id}-{c.group_id}"
        c.consumer = Consumer(consumer_config(s_test, c.group_id))
    stop = threading.Event()
    threads = [threading.Thread(target=c.run, args=(stop,)) for c in consumers]
    for t in threads:
        t.start()
    deadline = time.time() + 60
    while time.time() < deadline and not (good.ticket_id in seen and consumers[0].stats["dead_lettered"] >= 1):
        time.sleep(1)
    stop.set()
    for t in threads:
        t.join(30)
    assert good.ticket_id in seen
    assert consumers[0].stats["dead_lettered"] >= 1
