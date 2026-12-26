from prometheus_client.core import GaugeMetricFamily
from redis import RedisError

from app.config import (
    DEAD_KEY,
    DELAYED_KEY,
    LEASES_KEY,
    QUEUE_HIGH,
    QUEUE_KEY,
    QUEUE_LOW,
)
from app.redis_queue import r


class QueueDepthCollector:
    """Reads queue sizes from Redis at the moment Prometheus scrapes.

    A gauge like 'how many jobs are waiting' is a fact about Redis right now,
    so we read it on demand instead of keeping a copy that could go stale.
    """

    def collect(self):
        try:
            sizes = {
                "high": r.llen(QUEUE_HIGH),
                "normal": r.llen(QUEUE_KEY),
                "low": r.llen(QUEUE_LOW),
                "delayed": r.zcard(DELAYED_KEY),
                "leased": r.zcard(LEASES_KEY),
                "dead": r.llen(DEAD_KEY),
            }
        except RedisError:
            return  # Redis down: report nothing rather than fail the scrape
        gauge = GaugeMetricFamily(
            "jobqueue_queue_depth",
            "Jobs in each part of the queue",
            labels=["queue"],
        )
        for name, size in sizes.items():
            gauge.add_metric([name], size)
        yield gauge
