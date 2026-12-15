from collections.abc import Callable
from datetime import UTC, datetime

Clock = Callable[[], datetime]
Stopwatch = Callable[[], float]


def utc_now() -> datetime:
    """The current time in UTC."""
    return datetime.now(UTC)
