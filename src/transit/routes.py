"""Static route catalogue used by the simulator and trip-service (stand-in for a GTFS feed)."""

from __future__ import annotations

import math
from dataclasses import dataclass


@dataclass(frozen=True)
class Stop:
    stop_id: str
    name: str
    lat: float
    lon: float


ROUTES: dict[str, list[Stop]] = {
    # Paseo de la Reforma, CDMX (approximate coordinates)
    "R1": [
        Stop("R1-S1", "Chapultepec", 19.4236, -99.1764),
        Stop("R1-S2", "Estela de Luz", 19.4247, -99.1713),
        Stop("R1-S3", "Angel de la Independencia", 19.4270, -99.1677),
        Stop("R1-S4", "Glorieta Insurgentes", 19.4296, -99.1629),
        Stop("R1-S5", "El Caballito", 19.4363, -99.1477),
    ],
    # Avenida Insurgentes Sur
    "R2": [
        Stop("R2-S1", "Insurgentes", 19.4232, -99.1630),
        Stop("R2-S2", "Durango", 19.4183, -99.1649),
        Stop("R2-S3", "Alvaro Obregon", 19.4146, -99.1677),
        Stop("R2-S4", "Nuevo Leon", 19.4071, -99.1712),
    ],
}

SECONDS_BETWEEN_STOPS = 120  # scheduled headway used for delay calculation


def haversine_m(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    r = 6_371_000
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp, dl = math.radians(lat2 - lat1), math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * r * math.asin(math.sqrt(a))
