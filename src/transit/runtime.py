"""Process plumbing shared by all workers: JSON logging, optional Azure Monitor (OpenTelemetry),
health endpoint for Container Apps probes and graceful SIGTERM handling."""

from __future__ import annotations

import json
import logging
import os
import signal
import threading
import time
from http.server import BaseHTTPRequestHandler, HTTPServer
from typing import Any

from transit.config import Settings

log = logging.getLogger(__name__)


class JsonFormatter(logging.Formatter):
    def __init__(self, service: str):
        super().__init__()
        self.service = service

    def format(self, record: logging.LogRecord) -> str:
        payload = {
            "ts": self.formatTime(record, "%Y-%m-%dT%H:%M:%S"),
            "level": record.levelname,
            "service": self.service,
            "logger": record.name,
            "msg": record.getMessage(),
        }
        if record.exc_info:
            payload["exc"] = self.formatException(record.exc_info)
        return json.dumps(payload)


def setup_observability(settings: Settings) -> None:
    handler = logging.StreamHandler()
    handler.setFormatter(JsonFormatter(settings.service_name))
    logging.basicConfig(level=os.environ.get("LOG_LEVEL", "INFO"), handlers=[handler], force=True)
    # azure-identity / azure-core log every token request and HTTP call at INFO: keep only warnings
    logging.getLogger("azure").setLevel(os.environ.get("AZURE_LOG_LEVEL", "WARNING"))
    if os.environ.get("APPLICATIONINSIGHTS_CONNECTION_STRING"):
        try:
            from azure.monitor.opentelemetry import configure_azure_monitor

            configure_azure_monitor(logger_name="transit")
            log.info("Azure Monitor OpenTelemetry enabled")
        except ImportError:
            log.warning("azure-monitor-opentelemetry not installed; skipping App Insights export")


class Health:
    """Liveness = every consumer polled recently (detects a stuck poll loop)."""

    def __init__(self, consumers: list[Any], stale_after_s: float = 120.0):
        self.consumers = consumers
        self.stale_after_s = stale_after_s

    def ok(self) -> bool:
        now = time.monotonic()
        return all(now - c.last_poll < self.stale_after_s for c in self.consumers)

    def stats(self) -> dict[str, Any]:
        return {c.group_id: c.stats for c in self.consumers}


def start_health_server(port: int, health: Health) -> HTTPServer:
    class _H(BaseHTTPRequestHandler):
        def do_GET(self) -> None:  # noqa: N802
            healthy = health.ok()
            body = json.dumps({"healthy": healthy, "consumers": health.stats()}).encode()
            self.send_response(200 if healthy else 503)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *_args: Any) -> None:
            return

    server = HTTPServer(("0.0.0.0", port), _H)
    threading.Thread(target=server.serve_forever, daemon=True, name="health").start()
    return server


def install_signal_handlers(stop: threading.Event) -> None:
    def _stop(signum: int, _frame: Any) -> None:
        log.info("signal %s received, draining", signum)
        stop.set()

    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)


def run_consumers(
    settings: Settings,
    consumers: list[Any],
    extra_threads: list[threading.Thread] | None = None,
    stop: threading.Event | None = None,
) -> None:
    stop = stop or threading.Event()
    install_signal_handlers(stop)
    start_health_server(settings.health_port, Health(consumers))
    threads = [threading.Thread(target=c.run, args=(stop,), name=c.group_id) for c in consumers]
    threads += extra_threads or []
    for t in threads:
        t.start()
    for t in threads:
        t.join()
