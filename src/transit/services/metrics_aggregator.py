"""Business metrics for the operations dashboard (Azure Workbook) and alerts.

  consumes bus.location.v1 + trip.events.v1 + ticketing.events.v1   (group: metrics-aggregator)
  exports  OpenTelemetry metrics -> Application Insights (customMetrics)
           + one JSON "window summary" log line per minute -> Container Insights (ContainerLogV2)

Its own consumer group means it reads every event independently of the business services: adding
analytics never slows down or changes trip/ticketing/notification processing (Kafka fan-out).

Metrics are best-effort: a malformed event is counted and skipped, never parked in a retry/DLQ
topic (that is the business services' job), so this service only needs *receive* permissions.

  metric                          type       dimensions          used by
  transit.trip.delay_seconds      histogram  route_id            avg delay per route, alert > 15 min
  transit.trip.stop_arrivals      counter    route_id, on_time   on-time %
  transit.trips.completed         counter    route_id            trips per hour
  transit.tickets                 counter    status              tickets/min by status
  transit.revenue_mxn             counter    -                   revenue (purchased - refunded)
  transit.bus.positions           counter    route_id            GPS throughput
  transit.bus.silence_seconds     gauge      bus_id, route_id    alert: bus silent > 5 min
"""

from __future__ import annotations

import json
import logging
import os
import threading
import time
from dataclasses import dataclass, field
from typing import Any, Protocol

from transit import config, topics
from transit.consumer import EventContext, ResilientConsumer
from transit.events import BusLocation, CloudEvent, TicketEvent, TripEvent
from transit.runtime import run_consumers, setup_observability

log = logging.getLogger("transit.metrics_aggregator")

SERVICE = "metrics-aggregator"
ON_TIME_THRESHOLD_S = int(os.environ.get("ON_TIME_THRESHOLD_SECONDS", "120"))
WINDOW_SECONDS = int(os.environ.get("METRICS_WINDOW_SECONDS", "60"))
FORGET_BUS_AFTER_S = int(os.environ.get("FORGET_BUS_AFTER_SECONDS", "3600"))


class MetricsSink(Protocol):
    def add(self, name: str, value: float, attrs: dict[str, str] | None = None) -> None: ...
    def record(self, name: str, value: float, attrs: dict[str, str] | None = None) -> None: ...


class OTelSink:
    """OpenTelemetry instruments. With APPLICATIONINSIGHTS_CONNECTION_STRING set, runtime.setup_observability
    installs the Azure Monitor exporter and these land in App Insights `customMetrics`; without it the
    OTel API is a no-op (local docker compose)."""

    def __init__(self, gauge_callback):
        from opentelemetry import metrics
        from opentelemetry.metrics import Observation

        meter = metrics.get_meter("transit.metrics")
        self._counters = {
            n: meter.create_counter(n)
            for n in (
                "transit.trip.stop_arrivals",
                "transit.trips.completed",
                "transit.tickets",
                "transit.revenue_mxn",
                "transit.bus.positions",
            )
        }
        self._histograms = {"transit.trip.delay_seconds": meter.create_histogram("transit.trip.delay_seconds", unit="s")}

        def _observe(_options):
            return [Observation(v, a) for v, a in gauge_callback()]

        meter.create_observable_gauge("transit.bus.silence_seconds", callbacks=[_observe], unit="s")

    def add(self, name: str, value: float, attrs: dict[str, str] | None = None) -> None:
        self._counters[name].add(value, attrs or {})

    def record(self, name: str, value: float, attrs: dict[str, str] | None = None) -> None:
        self._histograms[name].record(value, attrs or {})


class NullSink:
    def add(self, name: str, value: float, attrs: dict[str, str] | None = None) -> None:
        return

    def record(self, name: str, value: float, attrs: dict[str, str] | None = None) -> None:
        return


@dataclass
class RouteWindow:
    arrivals: int = 0
    on_time: int = 0
    delay_sum: int = 0
    max_delay: int = 0


@dataclass
class Window:
    started: float
    routes: dict[str, RouteWindow] = field(default_factory=dict)
    tickets: dict[str, int] = field(default_factory=dict)
    revenue_mxn: float = 0.0
    positions: int = 0
    trips_completed: int = 0


class MetricsAggregator:
    def __init__(self, sink: MetricsSink | None = None, clock=time.time):
        self.clock = clock
        self.sink: MetricsSink = sink or NullSink()
        self.last_seen: dict[str, tuple[float, str]] = {}  # bus_id -> (epoch s, route_id)
        self.window = Window(started=clock())
        self.invalid = 0
        self._lock = threading.Lock()

    # ---- consumer handler (never raises: metrics must not park events) ----
    def handle(self, event: CloudEvent, _ctx: EventContext) -> None:
        try:
            payload = event.payload()
        except Exception as exc:  # noqa: BLE001
            self.invalid += 1
            log.warning("skipping invalid event %s type=%s: %s", event.id, event.type, exc)
            return
        with self._lock:
            if isinstance(payload, BusLocation):
                self._on_location(payload)
            elif isinstance(payload, TripEvent):
                self._on_trip(payload)
            elif isinstance(payload, TicketEvent):
                self._on_ticket(payload)

    def _on_location(self, p: BusLocation) -> None:
        self.last_seen[p.bus_id] = (self.clock(), p.route_id)
        self.window.positions += 1
        self.sink.add("transit.bus.positions", 1, {"route_id": p.route_id})

    def _on_trip(self, p: TripEvent) -> None:
        if p.status == "completed":
            self.window.trips_completed += 1
            self.sink.add("transit.trips.completed", 1, {"route_id": p.route_id})
            return
        if p.status != "stop_arrived":
            return
        on_time = p.delay_seconds <= ON_TIME_THRESHOLD_S
        r = self.window.routes.setdefault(p.route_id, RouteWindow())
        r.arrivals += 1
        r.on_time += int(on_time)
        r.delay_sum += p.delay_seconds
        r.max_delay = max(r.max_delay, p.delay_seconds)
        self.sink.record("transit.trip.delay_seconds", p.delay_seconds, {"route_id": p.route_id})
        self.sink.add("transit.trip.stop_arrivals", 1, {"route_id": p.route_id, "on_time": str(on_time).lower()})

    def _on_ticket(self, p: TicketEvent) -> None:
        self.window.tickets[p.status] = self.window.tickets.get(p.status, 0) + 1
        self.sink.add("transit.tickets", 1, {"status": p.status})
        if p.status == "purchased":
            self.window.revenue_mxn += p.fare_mxn
            self.sink.add("transit.revenue_mxn", p.fare_mxn)
        elif p.status == "refunded":
            self.window.revenue_mxn -= p.fare_mxn
            self.sink.add("transit.revenue_mxn", -p.fare_mxn)

    # ---- gauges / windows ----
    def silence(self) -> list[tuple[float, dict[str, str]]]:
        """Seconds since each known bus last reported. Buses unseen for an hour are forgotten
        (end of service), so the 'bus silent' alert only covers buses that were running."""
        now = self.clock()
        with self._lock:
            for bus in [b for b, (t, _) in self.last_seen.items() if now - t > FORGET_BUS_AFTER_S]:
                del self.last_seen[bus]
            return [(round(now - t, 1), {"bus_id": b, "route_id": r}) for b, (t, r) in self.last_seen.items()]

    def flush_window(self) -> dict[str, Any]:
        with self._lock:
            w, self.window = self.window, Window(started=self.clock())
        routes = {
            rid: {
                "arrivals": r.arrivals,
                "on_time_pct": round(100 * r.on_time / r.arrivals, 1),
                "avg_delay_s": round(r.delay_sum / r.arrivals, 1),
                "max_delay_s": r.max_delay,
            }
            for rid, r in sorted(w.routes.items())
        }
        silence = self.silence()
        summary = {
            "window_s": round(self.clock() - w.started),
            "routes": routes,
            "tickets": w.tickets,
            "revenue_mxn": round(w.revenue_mxn, 2),
            "positions": w.positions,
            "trips_completed": w.trips_completed,
            "active_buses": len(silence),
            "max_bus_silence_s": max((s for s, _ in silence), default=0),
        }
        log.info("window summary %s", json.dumps(summary, separators=(",", ":")))
        return summary


class _DropRouter:
    """The handler never raises, so this is only a safety net: log and move on (no retry/DLQ topics)."""

    def route(self, msg: Any, exc: BaseException, failed_attempt: int, now_ms: int | None = None) -> str:
        log.error("dropping event topic=%s offset=%s error=%s", msg.topic(), msg.offset(), exc)
        return "dropped.dlq"


def _window_loop(agg: MetricsAggregator, stop: threading.Event) -> None:
    while not stop.wait(WINDOW_SECONDS):
        agg.flush_window()


def main() -> None:
    settings = config.load()
    setup_observability(settings)
    agg = MetricsAggregator()
    try:
        agg.sink = OTelSink(agg.silence)
    except ImportError:
        log.warning("opentelemetry not installed: metrics only in the window summary logs")
    consumer = ResilientConsumer(
        settings,
        topics.consumer_group(SERVICE),
        [topics.BUS_LOCATION, topics.TRIP_EVENTS, topics.TICKETING_EVENTS],
        agg.handle,
        _DropRouter(),  # type: ignore[arg-type]
    )
    stop = threading.Event()
    windows = threading.Thread(target=_window_loop, args=(agg, stop), name="windows", daemon=True)
    run_consumers(settings, [consumer], extra_threads=[windows], stop=stop)


if __name__ == "__main__":
    main()
