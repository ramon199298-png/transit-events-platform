"""Runtime settings, read from environment variables (12-factor)."""

from __future__ import annotations

import os
import socket
from dataclasses import dataclass, field


def _env(name: str, default: str | None = None) -> str | None:
    value = os.environ.get(name)
    return value if value not in (None, "") else default


def _int(name: str, default: int) -> int:
    return int(_env(name, str(default)))  # type: ignore[arg-type]


def _float(name: str, default: float) -> float:
    return float(_env(name, str(default)))  # type: ignore[arg-type]


@dataclass(frozen=True)
class Settings:
    service_name: str = field(default_factory=lambda: _env("SERVICE_NAME", "unknown"))  # type: ignore[arg-type]
    environment: str = field(default_factory=lambda: _env("ENVIRONMENT", "local"))  # type: ignore[arg-type]

    # local            -> PLAINTEXT against docker-compose Kafka
    # eventhubs-oauth  -> SASL_SSL + OAUTHBEARER with Entra ID (managed identity)  [prod]
    # eventhubs-sas    -> SASL_SSL + PLAIN with a SAS connection string             [fallback]
    kafka_mode: str = field(default_factory=lambda: _env("KAFKA_MODE", "local"))  # type: ignore[arg-type]
    bootstrap_servers: str = field(
        default_factory=lambda: _env("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")  # type: ignore[arg-type]
    )
    eventhubs_namespace_fqdn: str | None = field(default_factory=lambda: _env("EVENTHUBS_NAMESPACE_FQDN"))
    eventhubs_connection_string: str | None = field(default_factory=lambda: _env("EVENTHUBS_CONNECTION_STRING"))
    azure_client_id: str | None = field(default_factory=lambda: _env("AZURE_CLIENT_ID"))

    # Event Hubs Standard only accepts uncompressed batches; gzip on Premium/Dedicated.
    compression: str = field(default_factory=lambda: _env("KAFKA_COMPRESSION", "none"))  # type: ignore[arg-type]

    # Resilience
    inline_retries: int = field(default_factory=lambda: _int("INLINE_RETRIES", 2))
    inline_backoff_s: float = field(default_factory=lambda: _float("INLINE_BACKOFF_SECONDS", 0.5))
    max_retry_topic_attempts: int = field(default_factory=lambda: _int("MAX_RETRY_ATTEMPTS", 3))
    retry_delays_s: tuple[int, ...] = field(
        default_factory=lambda: tuple(
            int(x)
            for x in _env("RETRY_DELAYS_SECONDS", "5,30,120").split(",")  # type: ignore[union-attr]
        )
    )

    health_port: int = field(default_factory=lambda: _int("HEALTH_PORT", 8080))
    instance_id: str = field(default_factory=lambda: _env("CONTAINER_APP_REPLICA_NAME", socket.gethostname()))  # type: ignore[arg-type]

    def retry_delay_for(self, attempt: int) -> int:
        """Delay before retry-topic attempt N (1-based). Last value repeats."""
        idx = min(attempt - 1, len(self.retry_delays_s) - 1)
        return self.retry_delays_s[max(idx, 0)]


def load() -> Settings:
    return Settings()
