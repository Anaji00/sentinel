"""Same-time-of-day baselines for activity scores, with a robust (median and MAD) z that never includes the observation being scored.

Intraday volume follows a U-shaped daily profile, so a reading is compared with readings from the same session bucket, not with the whole
day. Buckets are the registered ones (Upgrade pre-registrations - 12 Nov, phase 3). Shadow tool: nothing here changes a live score.
Pure; no I/O.
"""
from __future__ import annotations

import collections
import statistics
from datetime import datetime
from typing import Deque, Dict, Iterable, NamedTuple, Optional, Tuple
from zoneinfo import ZoneInfo

_ET = ZoneInfo("America/New_York")
# (name, first minute of the Eastern day, first minute after the bucket)
BUCKETS = (("before the open", 0, 570), ("opening", 570, 600), ("morning", 600, 690), ("midday", 690, 840),
           ("afternoon", 840, 930), ("closing", 930, 960), ("after the close", 960, 1440))
REGULAR = tuple(b[0] for b in BUCKETS[1:6])
MAD_TO_SIGMA = 1.4826
MIN_BASELINE = 30


def bucket_of(when: datetime) -> str:
    """The session bucket of a timestamp (naive times are taken as Eastern)."""
    et = when.astimezone(_ET) if when.tzinfo else when.replace(tzinfo=_ET)
    minute = et.hour * 60 + et.minute
    for name, lo, hi in BUCKETS:
        if lo <= minute < hi:
            return name
    return BUCKETS[-1][0]


def robust_z(x: float, baseline: Iterable[float], floor_rel: float = 0.05, min_obs: int = MIN_BASELINE) -> Optional[float]:
    """(x - median) / (1.4826 x MAD) of the baseline; None when it is too short. The scale is floored at `floor_rel` of the median
    (and at 1e-9) so a flat baseline does not turn a small move into a huge score. `x` must not be part of `baseline`."""
    base = list(baseline)
    if len(base) < min_obs:
        return None
    med = statistics.median(base)
    mad = statistics.median(abs(v - med) for v in base)
    scale = MAD_TO_SIGMA * max(mad, floor_rel * abs(med), 1e-9)
    return (x - med) / scale


class SlotBaseline:
    """Rolling same-bucket history per (key, bucket); scoring happens BEFORE the observation is added, so it never sees itself."""

    def __init__(self, maxlen: int = 400) -> None:
        self._maxlen = maxlen
        self._hist: Dict[Tuple[str, str], Deque[float]] = collections.defaultdict(lambda: collections.deque(maxlen=self._maxlen))

    def score_then_add(self, key: str, when: datetime, value: float) -> Optional[float]:
        bucket = bucket_of(when)
        hist = self._hist[(key, bucket)]
        z = robust_z(value, hist)
        hist.append(value)
        return z

    def size(self, key: str, when: datetime) -> int:
        return len(self._hist[(key, bucket_of(when))])


IV_LOW_PCT = 33.0
IV_HIGH_PCT = 67.0


def iv_band(iv_percentile: Optional[float]) -> str:
    """Tercile of the name's own implied-volatility percentile (0-100); 'iv_unknown' when it is not measured."""
    if iv_percentile is None or iv_percentile != iv_percentile:
        return "iv_unknown"
    return "iv_low" if iv_percentile < IV_LOW_PCT else "iv_high" if iv_percentile >= IV_HIGH_PCT else "iv_mid"


def earnings_band(days_to_earnings: Optional[int]) -> str:
    """Proximity to a report: 'earn_near' from the day before to two days after (volume is event-driven there),
    'earn_pre' for the ten days before that, else 'earn_far'. Unknown is 'earn_unknown', never 'far'."""
    if days_to_earnings is None:
        return "earn_unknown"
    if -2 <= days_to_earnings <= 1:
        return "earn_near"
    return "earn_pre" if 2 <= days_to_earnings <= 10 else "earn_far"


class Scored(NamedTuple):
    z: Optional[float]
    level: str          # "conditioned" (same bucket, IV band and earnings band), "bucket" (fallback) or "none"


class ConditionedBaseline:
    """Same-bucket baselines further split by IV percentile band and earnings proximity, so a quiet-vol midday volume
    is not scored against an earnings-week one. A cell under MIN_BASELINE readings falls back to the plain bucket
    history; under that too, the score is None. Scoring precedes adding, so a reading never sees itself."""

    def __init__(self, maxlen: int = 400) -> None:
        self._maxlen = maxlen
        self._cond: Dict[Tuple[str, str, str, str], Deque[float]] = collections.defaultdict(
            lambda: collections.deque(maxlen=self._maxlen))
        self._plain: Dict[Tuple[str, str], Deque[float]] = collections.defaultdict(
            lambda: collections.deque(maxlen=self._maxlen))

    def score_then_add(self, key: str, when: datetime, value: float, iv_percentile: Optional[float] = None,
                       days_to_earnings: Optional[int] = None) -> Scored:
        bucket = bucket_of(when)
        cond = self._cond[(key, bucket, iv_band(iv_percentile), earnings_band(days_to_earnings))]
        plain = self._plain[(key, bucket)]
        z = robust_z(value, cond)
        level = "conditioned"
        if z is None:
            z = robust_z(value, plain)
            level = "bucket" if z is not None else "none"
        cond.append(value)
        plain.append(value)
        return Scored(z, level)


__all__ = ["BUCKETS", "ConditionedBaseline", "MAD_TO_SIGMA", "MIN_BASELINE", "REGULAR", "Scored", "SlotBaseline",
           "bucket_of", "earnings_band", "iv_band", "robust_z"]
