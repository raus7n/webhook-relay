import random
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime


def retry_delay(attempt: int, base_s: float, cap_s: float) -> float:
    """Exponential backoff with equal jitter: attempt 1 waits base/2..base, then doubles, capped.

    Jitter stops every delivery that failed in one outage from retrying at the same instant.
    """
    ceiling = min(cap_s, base_s * 2 ** min(attempt - 1, 40))
    return ceiling / 2 + random.uniform(0, ceiling / 2)


def parse_retry_after(value: str | None) -> float | None:
    if not value:
        return None
    value = value.strip()
    if value.isascii() and value.isdigit():
        return float(value[:9])
    try:
        when = parsedate_to_datetime(value)
    except (TypeError, ValueError):
        return None
    if when.tzinfo is None:
        when = when.replace(tzinfo=UTC)
    return max(0.0, (when - datetime.now(UTC)).total_seconds())
