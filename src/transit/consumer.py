"""Resilient consumer: at-least-once processing with inline retries, a delayed retry topic
and a dead-letter topic (DLT).

                 ┌──────── success ─────────────► store offset
  source topic ──┤
                 └─ TransientError (after N inline retries) ─► <service>.retry  (x-attempt=1, x-not-before)
                 └─ PermanentError / poison message ──────────► <service>.dlq

  <service>.retry ─► same handler after the delay ─► success | retry (attempt+1) | DLQ when attempts exhausted

The offset of the failed message is only stored *after* the copy in retry/DLQ was acknowledged
by the broker, so nothing is lost if the pod dies in between (worst case: a duplicate, which the
idempotency cache / idempotent handlers absorb).
"""

from __future__ import annotations

import logging
import threading
import time
from collections import OrderedDict
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from confluent_kafka import Consumer, KafkaError, Message, TopicPartition

from transit import topics
from transit.config import Settings
from transit.errors import PermanentError, TransientError
from transit.events import CloudEvent, decode
from transit.kafka_config import consumer_config
from transit.producer import EventProducer

log = logging.getLogger(__name__)

H_ORIGINAL_TOPIC = "x-original-topic"
H_ORIGINAL_PARTITION = "x-original-partition"
H_ORIGINAL_OFFSET = "x-original-offset"
H_ATTEMPT = "x-attempt"
H_NOT_BEFORE = "x-not-before-ms"
H_ERROR_TYPE = "x-error-type"
H_ERROR_MESSAGE = "x-error-message"
H_FAILED_BY = "x-failed-by"
H_FAILED_AT = "x-failed-at-ms"


def headers_dict(msg: Message) -> dict[str, str]:
    return {k: (v.decode() if isinstance(v, bytes) else str(v)) for k, v in (msg.headers() or [])}


@dataclass(frozen=True)
class EventContext:
    topic: str
    original_topic: str
    partition: int
    offset: int
    key: str | None
    attempt: int
    headers: dict[str, str]


Handler = Callable[[CloudEvent, EventContext], None]


class RecentIds:
    """Bounded idempotency cache keyed by CloudEvent id. Per replica, best-effort; in production
    pair it with idempotent writes (upserts / unique constraints) in the handler's datastore."""

    def __init__(self, maxsize: int = 100_000):
        self._ids: OrderedDict[str, None] = OrderedDict()
        self._maxsize = maxsize
        self._lock = threading.Lock()  # shared by the main and retry consumer threads

    def seen(self, event_id: str) -> bool:
        with self._lock:
            return event_id in self._ids

    def add(self, event_id: str) -> None:
        with self._lock:
            self._ids[event_id] = None
            self._ids.move_to_end(event_id)
            while len(self._ids) > self._maxsize:
                self._ids.popitem(last=False)


class FailureRouter:
    """Decides whether a failed message goes to the retry topic or the DLT and publishes it."""

    def __init__(self, settings: Settings, producer: EventProducer, service: str):
        self.settings = settings
        self.producer = producer
        self.service = service

    def route(self, msg: Message, exc: BaseException, failed_attempt: int, now_ms: int | None = None) -> str:
        now_ms = now_ms or int(time.time() * 1000)
        h = headers_dict(msg)
        next_attempt = failed_attempt + 1
        permanent = isinstance(exc, PermanentError)
        exhausted = next_attempt > self.settings.max_retry_topic_attempts

        destination = topics.dlq_topic(self.service) if (permanent or exhausted) else topics.retry_topic(self.service)
        out = {
            H_ORIGINAL_TOPIC: h.get(H_ORIGINAL_TOPIC, msg.topic()),
            H_ORIGINAL_PARTITION: h.get(H_ORIGINAL_PARTITION, str(msg.partition())),
            H_ORIGINAL_OFFSET: h.get(H_ORIGINAL_OFFSET, str(msg.offset())),
            H_ERROR_TYPE: type(exc).__name__,
            H_ERROR_MESSAGE: str(exc)[:500],
            H_FAILED_BY: self.service,
            H_FAILED_AT: str(now_ms),
            H_ATTEMPT: str(failed_attempt if destination.endswith(".dlq") else next_attempt),
        }
        if destination.endswith(".retry"):
            out[H_NOT_BEFORE] = str(now_ms + self.settings.retry_delay_for(next_attempt) * 1000)
        # keep CloudEvents / content headers from the original message
        passthrough = [(k, v) for k, v in (msg.headers() or []) if not k.startswith("x-")]
        headers = passthrough + [(k, v.encode()) for k, v in out.items()]

        errors: list[KafkaError] = []

        def _cb(err: KafkaError | None, _m: Message) -> None:
            if err is not None:
                errors.append(err)

        self.producer.publish_raw(destination, msg.value(), msg.key(), headers, on_delivery=_cb)
        # Block until the broker acked the parked copy; only then may the source offset advance.
        if self.producer.flush(30) or errors:
            raise RuntimeError(f"could not park message in {destination}: {errors}")
        log.warning(
            "routed to %s topic=%s partition=%s offset=%s attempt=%s error=%s",
            destination,
            msg.topic(),
            msg.partition(),
            msg.offset(),
            out[H_ATTEMPT],
            out[H_ERROR_TYPE],
        )
        return destination


class ResilientConsumer:
    def __init__(
        self,
        settings: Settings,
        group_id: str,
        subscribe_to: list[str],
        handler: Handler,
        router: FailureRouter,
        *,
        is_retry_consumer: bool = False,
        consumer: Any | None = None,
        dedupe: RecentIds | None = None,
        sleep: Callable[[float], None] = time.sleep,
    ):
        self.settings = settings
        self.group_id = group_id
        self.topics = subscribe_to
        self.handler = handler
        self.router = router
        self.is_retry_consumer = is_retry_consumer
        self.consumer = consumer or Consumer(consumer_config(settings, group_id))
        self.dedupe = dedupe or RecentIds()
        self._sleep = sleep
        self.last_poll = time.monotonic()
        self.stats = {"processed": 0, "duplicates": 0, "retried": 0, "dead_lettered": 0}

    # ---- lifecycle ----
    def run(self, stop: threading.Event) -> None:
        self.consumer.subscribe(self.topics, on_assign=self._log_assign, on_revoke=self._log_revoke)
        log.info("consumer %s subscribed to %s", self.group_id, self.topics)
        next_stats = time.monotonic() + 60
        try:
            while not stop.is_set():
                msg = self.consumer.poll(1.0)
                self.last_poll = time.monotonic()
                if self.last_poll >= next_stats:
                    log.info("stats group=%s %s", self.group_id, self.stats)
                    next_stats = self.last_poll + 60
                if msg is None:
                    continue
                self.process(msg, stop)
        finally:
            # close() commits stored offsets and leaves the group cleanly.
            self.consumer.close()
            log.info("consumer %s closed stats=%s", self.group_id, self.stats)

    @staticmethod
    def _log_assign(_c: Any, partitions: list[TopicPartition]) -> None:
        log.info("assigned %s", [(p.topic, p.partition) for p in partitions])

    @staticmethod
    def _log_revoke(_c: Any, partitions: list[TopicPartition]) -> None:
        log.info("revoked %s", [(p.topic, p.partition) for p in partitions])

    # ---- per message ----
    def process(self, msg: Message, stop: threading.Event | None = None) -> str:
        if msg.error():
            if msg.error().code() != KafkaError._PARTITION_EOF:
                log.error("consumer error: %s", msg.error())
            return "error"

        h = headers_dict(msg)
        attempt = int(h.get(H_ATTEMPT, "0"))
        if self.is_retry_consumer:
            self._wait_until(msg, int(h.get(H_NOT_BEFORE, "0")), stop)

        outcome: str
        try:
            event = decode(msg.value())
            if self.dedupe.seen(event.id):
                self.stats["duplicates"] += 1
                outcome = "duplicate"
            else:
                ctx = EventContext(
                    topic=msg.topic(),
                    original_topic=h.get(H_ORIGINAL_TOPIC, msg.topic()),
                    partition=msg.partition(),
                    offset=msg.offset(),
                    key=msg.key().decode() if msg.key() else None,
                    attempt=attempt,
                    headers=h,
                )
                self._handle_with_inline_retries(event, ctx)
                self.dedupe.add(event.id)
                self.stats["processed"] += 1
                outcome = "processed"
        except Exception as exc:  # noqa: BLE001 - every failure must be parked, never dropped
            destination = self.router.route(msg, exc, failed_attempt=attempt)
            key = "dead_lettered" if destination.endswith(".dlq") else "retried"
            self.stats[key] += 1
            outcome = key

        self.consumer.store_offsets(message=msg)
        return outcome

    def _handle_with_inline_retries(self, event: CloudEvent, ctx: EventContext) -> None:
        tries = self.settings.inline_retries + 1
        for i in range(tries):
            try:
                self.handler(event, ctx)
                return
            except PermanentError:
                raise
            except (TransientError, TimeoutError, ConnectionError):
                if i == tries - 1:
                    raise
                backoff = self.settings.inline_backoff_s * (2**i)
                log.info("transient failure on %s, inline retry %s in %.1fs", event.id, i + 1, backoff)
                self._sleep(backoff)

    def _wait_until(self, msg: Message, not_before_ms: int, stop: threading.Event | None) -> None:
        """Delay a retry until x-not-before. The partition is paused so the fetcher does not
        buffer more data; delays are well below max.poll.interval.ms (300s)."""
        delay = not_before_ms / 1000 - time.time()
        if delay <= 0:
            return
        tp = [TopicPartition(msg.topic(), msg.partition())]
        self.consumer.pause(tp)
        try:
            end = time.monotonic() + delay
            while time.monotonic() < end and not (stop and stop.is_set()):
                self._sleep(min(1.0, end - time.monotonic()))
        finally:
            self.consumer.resume(tp)


def build_service_consumers(
    settings: Settings,
    service: str,
    subscribe_to: list[str],
    handler: Handler,
    producer: EventProducer,
) -> list[ResilientConsumer]:
    """Main consumer + retry consumer for a service, sharing one producer for parking messages."""
    router = FailureRouter(settings, producer, service)
    dedupe = RecentIds()
    return [
        ResilientConsumer(settings, topics.consumer_group(service), subscribe_to, handler, router, dedupe=dedupe),
        ResilientConsumer(
            settings,
            topics.consumer_group(service, "retry"),
            [topics.retry_topic(service)],
            handler,
            router,
            is_retry_consumer=True,
            dedupe=dedupe,
        ),
    ]
