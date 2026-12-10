"""Operational job: inspect or replay a service's dead-letter topic.

Replays go to <service>.retry (NOT the original topic) so only the failing service reprocesses
them; other consumer groups of the original topic never see duplicates.

  DLQ_SERVICE=notification-service DRY_RUN=true   -> report grouped by error type, commits nothing
  DLQ_SERVICE=notification-service DRY_RUN=false  -> replay (optionally FILTER_ERROR_TYPE=...)

Runs as a Kubernetes Job (k8s/base/dlq-replayer-job.yaml) or locally. Exits when the DLQ is drained.
"""

from __future__ import annotations

import collections
import json
import logging
import os
import sys
import time

from confluent_kafka import Consumer

from transit import config, topics
from transit.consumer import H_ATTEMPT, H_ERROR_TYPE, H_NOT_BEFORE, headers_dict
from transit.kafka_config import consumer_config
from transit.producer import EventProducer
from transit.runtime import setup_observability

log = logging.getLogger("transit.dlq_replayer")


def main() -> int:
    settings = config.load()
    setup_observability(settings)
    service = os.environ["DLQ_SERVICE"]
    dry_run = os.environ.get("DRY_RUN", "true").lower() == "true"
    only_error = os.environ.get("FILTER_ERROR_TYPE")
    max_messages = int(os.environ.get("MAX_MESSAGES", "10000"))
    idle_exit_s = float(os.environ.get("IDLE_EXIT_SECONDS", "15"))

    group = topics.consumer_group("dlq-replayer", service) if not dry_run else f"dlq-inspector-{int(time.time())}"
    cfg = consumer_config(settings, group)
    cfg.update({"enable.auto.commit": False, "group.instance.id": f"{group}-{settings.instance_id}"})
    consumer = Consumer(cfg)
    consumer.subscribe([topics.dlq_topic(service)])
    producer = None if dry_run else EventProducer(settings, client_suffix="replayer")

    by_error: collections.Counter[str] = collections.Counter()
    replayed = skipped = 0
    last_msg = time.monotonic()
    try:
        while replayed + skipped < max_messages and time.monotonic() - last_msg < idle_exit_s:
            msg = consumer.poll(1.0)
            if msg is None or msg.error():
                continue
            last_msg = time.monotonic()
            h = headers_dict(msg)
            err = h.get(H_ERROR_TYPE, "unknown")
            by_error[err] += 1
            if dry_run:
                continue
            if only_error and err != only_error:
                skipped += 1
                consumer.commit(message=msg, asynchronous=False)
                continue
            new_headers = [(k, v) for k, v in (msg.headers() or []) if k not in (H_ATTEMPT, H_NOT_BEFORE)]
            new_headers += [
                (H_ATTEMPT, b"0"),
                (H_NOT_BEFORE, b"0"),
                ("x-replayed-at-ms", str(int(time.time() * 1000)).encode()),
            ]
            producer.publish_raw(topics.retry_topic(service), msg.value(), msg.key(), new_headers)
            if producer.flush(30):
                raise RuntimeError("replay not acknowledged; aborting without committing")
            consumer.commit(message=msg, asynchronous=False)
            replayed += 1
    finally:
        consumer.close()

    report = {
        "service": service,
        "dry_run": dry_run,
        "by_error_type": dict(by_error),
        "replayed": replayed,
        "skipped": skipped,
    }
    print(json.dumps(report))
    return 0


if __name__ == "__main__":
    sys.exit(main())
