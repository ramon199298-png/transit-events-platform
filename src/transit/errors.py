"""Error taxonomy that drives the retry / dead-letter decision."""


class TransientError(Exception):
    """Temporary failure (timeouts, 5xx, throttling). Retry inline, then via the retry topic."""


class PermanentError(Exception):
    """The event can never succeed as-is (bad schema, business rule). Go straight to the DLQ."""
