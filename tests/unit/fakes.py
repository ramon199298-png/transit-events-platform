"""In-memory fakes for confluent_kafka Message / Consumer / Producer."""

from __future__ import annotations


class FakeMessage:
    def __init__(self, topic, value, key=b"k", headers=None, partition=0, offset=0, error=None):
        self._t, self._v, self._k, self._h = topic, value, key, headers or []
        self._p, self._o, self._e = partition, offset, error

    def topic(self):
        return self._t

    def value(self):
        return self._v

    def key(self):
        return self._k

    def headers(self):
        return self._h

    def partition(self):
        return self._p

    def offset(self):
        return self._o

    def error(self):
        return self._e


class FakeConsumer:
    def __init__(self):
        self.stored = []
        self.paused = []
        self.resumed = []

    def store_offsets(self, message):
        self.stored.append(message.offset())

    def pause(self, tps):
        self.paused += tps

    def resume(self, tps):
        self.resumed += tps


class FakeRawProducer:
    def __init__(self, fail=False):
        self.produced = []
        self.fail = fail
        self._pending = []

    def produce(self, topic, value=None, key=None, headers=None, on_delivery=None):
        msg = FakeMessage(topic, value, key, headers)
        self.produced.append(msg)
        self._pending.append((on_delivery, msg))

    def poll(self, _t=0):
        while self._pending:
            cb, msg = self._pending.pop(0)
            if cb:
                cb("boom" if self.fail else None, msg)
        return 0

    def flush(self, _t=0):
        self.poll()
        return 0
