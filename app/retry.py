import random

from app.config import BACKOFF_BASE, BACKOFF_MAX


def backoff_delay(attempt: int, jitter: bool = True) -> float:
    """Seconds to wait before retrying after `attempt` failed attempts.

    Doubles each time (base, 2*base, 4*base, ...) up to BACKOFF_MAX.
    Jitter (+/-20%) stops many failed jobs retrying at the same instant.
    """
    delay = min(BACKOFF_BASE * 2 ** (attempt - 1), BACKOFF_MAX)
    if jitter:
        delay *= random.uniform(0.8, 1.2)
    return delay
