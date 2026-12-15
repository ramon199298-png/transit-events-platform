"""Single container image, one entrypoint: SERVICE_NAME selects the microservice."""

from __future__ import annotations

import importlib
import os
import sys

SERVICES = {
    "bus-location-simulator": "transit.services.bus_location_simulator",
    "trip-service": "transit.services.trip_service",
    "ticketing-service": "transit.services.ticketing_service",
    "notification-service": "transit.services.notification_service",
    "dlq-replayer": "transit.services.dlq_replayer",
    "metrics-aggregator": "transit.services.metrics_aggregator",
}


def main() -> None:
    name = os.environ.get("SERVICE_NAME", "")
    if name not in SERVICES:
        sys.exit(f"SERVICE_NAME must be one of {sorted(SERVICES)}, got {name!r}")
    result = importlib.import_module(SERVICES[name]).main()
    sys.exit(result or 0)


if __name__ == "__main__":
    main()
