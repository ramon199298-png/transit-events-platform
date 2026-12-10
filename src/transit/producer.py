"""Thin, opinionated Kafka producer: keyed CloudEvents, delivery reports, clean shutdown."""

from __future__ import annotations

import logging
import threading
import time
from collections.abc import Callable
from typing import Any

from confluent_kafka import KafkaError, Message, Producer

from transit.config import Settings
from transit.events import CloudEvent, encode
from transit.kafka_config import producer_config, warm_up

log = logging.getLogger(__name__)

Headers = list[tuple[str, bytes]]


class EventProducer:
    def __init__(self, settings: Settings, client_suffix: str = "producer", producer: Any | None = None):
        self._producer = producer or Producer(producer_config(settings, client_suffix))
        self.delivered = 0
        self.failed = 0
        warm_up(self._producer)

    def _on_delivery(self, err: KafkaError | None, msg: Message) -> None:
        if err is not None:
            self.failed += 1
            log.error("delivery failed topic=%s key=%s err=%s", msg.topic(), msg.key(), err)
        else:
            self.delivered += 1

    def publish(
        self,
        topic: str,
        event: CloudEvent,
        key: str,
        headers: Headers | None = None,
        on_delivery: Callable[[KafkaError | None, Message], None] | None = None,
    ) -> None:
        base_headers: Headers = [
            ("ce_type", event.type.encode()),
            ("ce_id", event.id.encode()),
            ("content-type", b"application/cloudevents+json"),
        ]
        self.publish_raw(topic, encode(event), key.encode(), base_headers + (headers or []), on_delivery)

    def publish_raw(
        self,
        topic: str,
        value: bytes | None,
        key: bytes | None,
        headers: Headers | None = None,
        on_delivery: Callable[[KafkaError | None, Message], None] | None = None,
    ) -> None:
        while True:
            try:
                self._producer.produce(
                    topic, value=value, key=key, headers=headers, on_delivery=on_delivery or self._on_delivery
                )
                break
            except BufferError:
                # Local queue full: serve delivery callbacks to make room (back-pressure).
                self._producer.poll(0.5)
        self._producer.poll(0)

    def publish_and_wait(self, topic: str, event: CloudEvent, key: str, timeout: float = 10.0) -> None:
        """Synchronous publish for request/response paths (e.g. the ticket purchase API must not
        answer 201 before the event is durably stored in the broker)."""
        result: dict[str, KafkaError | None] = {}
        done = threading.Event()

        def _cb(err: KafkaError | None, msg: Message) -> None:
            result["err"] = err
            self._on_delivery(err, msg)
            done.set()

        self.publish(topic, event, key, on_delivery=_cb)
        deadline = time.monotonic() + timeout
        while not done.is_set() and time.monotonic() < deadline:
            self._producer.poll(0.05)
        if not done.is_set():
            raise TimeoutError(f"no delivery report for {event.id} within {timeout}s")
        if result.get("err") is not None:
            raise ConnectionError(f"broker rejected {event.id}: {result['err']}")

    def flush(self, timeout: float = 30.0) -> int:
        remaining = self._producer.flush(timeout)
        if remaining:
            log.error("%s messages were not delivered before flush timeout", remaining)
        return remaining
