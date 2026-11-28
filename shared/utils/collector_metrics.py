"""
shared/utils/collector_metrics.py

Per-collector instrumentation.

Collectors previously emitted a heartbeat and nothing else. A heartbeat proves
the process is running; it says nothing about whether the process is doing its
job. A collector whose upstream started returning 403, or whose parser silently
rejects every record after a schema change, keeps answering its heartbeat while
producing zero events -- and on the dashboard it is indistinguishable from a
healthy one.

These counters make that distinguishable. The signal to alert on is the
*ingest rate* and the *reject ratio*, not liveness:

    sentinel_collector_ingested_total{service="collector-crypto"}
    sentinel_collector_rejected_total{service="collector-crypto"}
    sentinel_collector_upstream_errors_total{service="collector-crypto"}
    sentinel_collector_last_success_epoch{service="collector-crypto"}

`last_success_epoch` is a gauge rather than a counter because the useful query
is `time() - last_success`, i.e. staleness.
"""

import logging
import time
from typing import Any, Callable, Dict, Optional

from shared.utils.market_session import Session, current_session
from shared.utils.metrics import _GAUGE_METRICS, MetricsCollector, bind_redis

logger = logging.getLogger("sentinel.collector_metrics")


def us_equity_window_open(now: float) -> bool:
    """True while US equities trade at all (pre-market through after-hours).

    Pass as `window_open` to `watch_for_starvation` for collectors whose data
    follows the cash session. Weekends and exchange holidays read as closed.
    """
    from datetime import datetime, timezone

    return current_session(datetime.fromtimestamp(now, tz=timezone.utc)) != Session.CLOSED


def us_equity_active_window_open(now: float) -> bool:
    """Pre-market and the cash session only. For a collector that evaluates nothing once the market closes (radar warned through
    after-hours on 23 Nov, up to 19:01 ET): its starvation alarm ends at the close."""
    from datetime import datetime, timezone

    return current_session(datetime.fromtimestamp(now, tz=timezone.utc)) in (Session.PRE_MARKET, Session.REGULAR)


class CollectorMetrics:
    """Counters for one collector.

    Deliberately tiny: a collector should be able to adopt this in three lines,
    because instrumentation that is laborious to add does not get added.

        metrics = CollectorMetrics("collector-crypto")
        await metrics.start(redis_client)
        ...
        metrics.ingested(len(batch))     # published successfully
        metrics.rejected("missing_price") # parsed but unusable
        metrics.upstream_error("binance") # the source failed us
    """

    def __init__(self, name: str):
        self.name = name
        self._ingested = 0
        self._rejected = 0
        self._errors = 0
        # None until the first record arrives, so the watcher can tell
        # "never received anything" from "received some, now quiet".
        self._last_ingest_at: Optional[float] = None
        # Last arrival per upstream source inside this collector. One collector
        # can carry several legs (collector-social: telegram, reddit, twitter),
        # and the process-level `last_success` is fresh while any one of them
        # delivers, which hides a dead leg. None means "expected, never seen".
        self._source_last_at: Dict[str, Optional[float]] = {}

    async def start(self, redis_client: Any = None) -> None:
        """Bind Redis so these counters reach the gateway's /metrics."""
        # Seed the gauges so a collector that has not yet ingested anything is
        # visible as 0 rather than absent -- an absent series is easy to miss.
        MetricsCollector.set_gauge(f"collector_last_success_epoch:{self.name}", 0.0)
        MetricsCollector.increment(f"collector_ingested_total:{self.name}", 0)
        MetricsCollector.increment(f"collector_rejected_total:{self.name}", 0)
        MetricsCollector.increment(f"collector_upstream_errors_total:{self.name}", 0)
        if redis_client is not None:
            try:
                await bind_redis(redis_client, service_name=self.name)
            except Exception as e:
                logger.debug("Metrics binding skipped for %s: %s", self.name, e)

    def ingested(self, count: int = 1, source: Optional[str] = None) -> None:
        """Records records successfully published downstream.

        `source` names the leg that delivered them, for collectors with more
        than one; it feeds `source_freshness()`.
        """
        if count <= 0:
            return
        now = time.time()
        self._ingested += count
        self._last_ingest_at = now
        MetricsCollector.increment(f"collector_ingested_total:{self.name}", count)
        MetricsCollector.set_gauge(f"collector_last_success_epoch:{self.name}", now)
        # A record arriving is the evidence the starvation flag was waiting
        # for; waiting up to a check interval for the watcher to notice leaves
        # a flowing collector reading as starved.
        if _GAUGE_METRICS.get(f"collector_starved:{self.name}") == 1.0:
            MetricsCollector.set_gauge(f"collector_starved:{self.name}", 0.0)
        if source:
            self._source_last_at[source] = now
            MetricsCollector.set_gauge(f"collector_source_last_success_epoch:{self.name}:{source}", now)

    def expect_sources(self, *sources: str) -> None:
        """Declares legs that should deliver, so a never-delivering one shows."""
        for source in sources:
            self._source_last_at.setdefault(source, None)

    def source_freshness(self, now: Optional[float] = None) -> Dict[str, Optional[float]]:
        """Seconds since each declared or seen source last delivered.

        None for a source that has not delivered since this process started.
        """
        t = time.time() if now is None else now
        return {
            src: (None if at is None else round(max(0.0, t - at), 1))
            for src, at in sorted(self._source_last_at.items())
        }

    def rejected(self, reason: str = "unspecified", count: int = 1) -> None:
        """Records records received but not usable.

        A steady trickle is normal. A reject ratio that jumps toward 1.0 means
        the upstream changed shape, which is the failure this exists to catch.
        """
        if count <= 0:
            return
        self._rejected += count
        MetricsCollector.increment(f"collector_rejected_total:{self.name}", count)
        MetricsCollector.increment(f"collector_rejected_reason:{self.name}:{reason}", count)

    def upstream_error(self, source: str = "unspecified", count: int = 1) -> None:
        """Records a failure attributable to the data source, not to us."""
        if count <= 0:
            return
        self._errors += count
        MetricsCollector.increment(f"collector_upstream_errors_total:{self.name}", count)
        MetricsCollector.increment(f"collector_upstream_error_source:{self.name}:{source}", count)

    async def watch_for_starvation(
        self,
        expect_within_sec: float = 300.0,
        check_interval_sec: float = 60.0,
        source: str = "upstream",
        window_open: Optional[Callable[[float], bool]] = None,
        clock: Callable[[], float] = time.time,
    ) -> None:
        """Logs loudly when a connected source stops producing.

        A collector that connects successfully and then receives nothing is the
        hardest failure to notice: no exception, no restart, a healthy heartbeat,
        and an empty panel that looks identical to a quiet market. The AIS
        collector sat in exactly this state -- "Subscribed" and then silence for
        an hour, because the upstream accepts an inactive API key without ever
        returning an error.

        Run this as a background task alongside the ingest loop:

            safe_create_task(metrics.watch_for_starvation(source="aisstream"))

        It never raises and never exits on its own: the collector should keep
        trying, but the operator should be told it is trying in vain.

        `window_open(now)` says whether data is expected at all. A collector
        that follows the US cash session is legitimately silent for 17.5 hours
        a day; with a fixed window radar logged "produced nothing" 14,682
        times, and a genuine mid-session stall looked like the other 14,681.
        Outside the window the flag is cleared and idle time is measured from
        the moment the window reopened, not from the last pre-close record.
        `clock` exists so a test can drive the watcher through a session.
        """
        import asyncio

        started = clock()
        warned = False
        reopened_at = started
        was_open = True

        while True:
            try:
                await asyncio.sleep(check_interval_sec)
                now = clock()
                is_open = True if window_open is None else bool(window_open(now))
                if not is_open:
                    was_open = False
                    warned = False
                    MetricsCollector.set_gauge(f"collector_starved:{self.name}", 0.0)
                    continue
                if not was_open:
                    reopened_at = now
                    was_open = True
                idle = now - max(self._last_ingest_at or started, reopened_at)

                if self._ingested == 0 and idle >= expect_within_sec:
                    if not warned:
                        logger.error(
                            "%s has received NOTHING from %s in %.0fs despite a "
                            "successful connection. The credential may be inactive, "
                            "or the subscription may match no data. This is not a "
                            "quiet period -- zero messages have ever arrived.",
                            self.name, source, idle,
                        )
                        warned = True
                    MetricsCollector.set_gauge(f"collector_starved:{self.name}", 1.0)

                elif self._ingested > 0 and idle >= expect_within_sec:
                    logger.warning(
                        "%s has produced nothing for %.0fs (%d records total). "
                        "The upstream may have gone quiet or stopped.",
                        self.name, idle, self._ingested,
                    )
                    MetricsCollector.set_gauge(f"collector_starved:{self.name}", 1.0)

                else:
                    if warned:
                        logger.info("%s is receiving data again.", self.name)
                        warned = False
                    MetricsCollector.set_gauge(f"collector_starved:{self.name}", 0.0)

            except asyncio.CancelledError:
                raise
            except Exception as e:
                # Telemetry must never take down the collector it observes.
                logger.debug("Starvation watch error for %s: %s", self.name, e)

    @property
    def reject_ratio(self) -> Optional[float]:
        """Rejected / (ingested + rejected), or None before anything arrived."""
        total = self._ingested + self._rejected
        return None if total == 0 else self._rejected / total

    def snapshot(self) -> dict:
        """Current counts, for heartbeat metadata and health endpoints."""
        return {
            "ingested": self._ingested,
            "rejected": self._rejected,
            "upstream_errors": self._errors,
            "reject_ratio": self.reject_ratio,
        }


# One instance per collector name, reachable from anywhere in the process.
#
# The counters underneath are already process-global -- `MetricsCollector` is a
# module-level dict -- but `_ingested` and `_last_ingest_at` are not, and those
# are what `watch_for_starvation` reads. So a second CollectorMetrics built in a
# fetch function would increment the exported series correctly while leaving the
# watcher in the instance held by main() convinced nothing had ever arrived.
#
# That scope mismatch is the whole reason this is needed. The radar collector
# called `metrics.start()` and `metrics.watch_for_starvation()` in main() and
# `metrics.ingested()` nowhere, because `metrics` was local to main() and the
# data arrives three functions away; the AIS collector called `.ingested()` on a
# name its scope never defined and the NameError was swallowed by a broad
# `except`. Nine collectors still construct the object in main() and publish
# from elsewhere, which is why nine of them export a flat zero.
#
# Handing out one instance per name makes "record what just arrived" a one-line
# call at the publish site, with no argument to thread through and no second
# instance to disagree with the first.
_INSTANCES: Dict[str, "CollectorMetrics"] = {}


def for_service(name: str) -> "CollectorMetrics":
    """The CollectorMetrics for this collector, creating it once.

    `start()` still has to be called once, by whoever owns the Redis client --
    this only removes the need to pass the object down a call stack.
    """
    existing = _INSTANCES.get(name)
    if existing is None:
        existing = CollectorMetrics(name)
        _INSTANCES[name] = existing
    return existing


def parser_skip(service: str, reason: str, count: int = 1) -> None:
    """A parser skipped a record it could not read. Counted under the collector's reject total and `reason`, so a source that changes shape
    shows as a climbing reject count instead of as silence. An in-memory counter: safe to call from pure parsers."""
    for_service(service).rejected(reason, count)
