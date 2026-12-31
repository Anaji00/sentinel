"""
services/agents/signal_engine.py

Trading signals that have earned the right to exist.

Two loops:

  The study (every six hours). Reads the last STUDY_LOOKBACK_DAYS of events,
  turns them into signal-family episodes (shared/utils/signal_families.py),
  measures what each episode's instruments did afterwards from the price bars,
  and grades every family and horizon (shared/utils/reaction_study.py). The full
  table -- proven, unproven and why -- is stored for the API, so the reasoning
  is visible rather than asserted.

  The live loop (every minute). New events become observations. An observation
  counts only if its family and horizon are `proven`. Proven observations on one
  instrument are combined; a signal is raised only when every proven family
  agrees on direction, the instrument has a live price, and the combined
  probability clears MIN_SIGNAL_PROBABILITY. Each signal is stored as a
  `trade_signal` event, and when it expires its outcome is measured from the
  bars and recorded, so the platform's own track record is scored too.

Nothing unmeasured, unproven or contradicted can raise a signal. Halted by the
`trade_signals` feature flag or the platform's master kill switch.
"""

from __future__ import annotations

import asyncio
import json
import logging
import math
import os
from array import array
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple

from services.agents import signal_study_process
from shared.kafka import SentinelProducer, Topics
from shared.models import NormalizedEvent, RawEvent
from shared.models.events import EventType
from shared.utils.feature_flags import FeatureFlagManager
from shared.utils.market_session import Session, instrument_closed_at, session_label_at
from shared.utils.asset_universe import exchange_of, load_asset_meta, priceable_now
from shared.utils.quiet_failures import dropped, swallowed
from shared.utils.short_data import HARD_TO_BORROW_FEE
from shared.utils import tradable_cells
from shared.utils.reaction_study import (
    HORIZONS, SIZE_BENCHMARKS, CellResult, Series, combine, cost_bps, evaluate_cell, finalize, size_benchmark,
    trailing_dollar_volume,
    measure, pre_move, scaled_horizon_stats, shrinkage_comparison, shrunk_hit_rate,
)
from shared.utils.signal_families import (
    FAMILY_DESCRIPTIONS, PRICE_DIRECTED, episodes, observations,
)
from shared.utils.signal_store import (
    ACTIVE_KEY, AWAITING_KEY, CURSOR_KEY, EVIDENCE_KEY, MAX_NEEDS_BARS, MAX_NEEDS_DAILY, NEEDS_BARS_KEY, NEEDS_DAILY_KEY,
    OUTCOMES_KEY, SHADOW_KEY, STUDY_KEY,
)
from shared.utils.tasks import safe_create_task

HIER_SHADOW_KEY = "sentinel:signals:hier_shadow"   # record-only: flat vs hierarchical hit-rate ranking, read by nothing

logger = logging.getLogger("agent.signal_engine")


STUDY_INTERVAL_SEC = 6 * 3600
LIVE_INTERVAL_SEC = 60
SHADOW_CAP = 5000
# The study reads the permanent archive (signal_event_archive), so its window
# is no longer capped by the 90-day retention on events; it deepens as history
# accrues, up to this.
STUDY_LOOKBACK_DAYS = int(os.getenv("SIGNAL_STUDY_LOOKBACK_DAYS", "365"))
# Event types with years of point-in-time history in the archive (EDGAR 8-Ks,
# stamped at acceptance; headlines, including Alpaca stock news, from Sept 2019),
# studied that far back at the daily horizons. Headline families come from
# keyword rules (shared/utils/headline_mapping.py) and FinBERT, not a generative
# model, so old headlines carry no memory of later prices. The default reaches
# past the archive's start; the archive, not this, bounds the span.
HISTORY_LOOKBACK_DAYS = int(os.getenv("SIGNAL_STUDY_HISTORY_DAYS", str(10 * 365 + 30)))
DEEP_HISTORY_TYPES = ["filing", "earnings_reaction", "insider_trade", "thirteen_f", "headline",
                     "insider_cluster"]
ARCHIVE_INTERVAL_SEC = 3600
# Tape families (volume spikes, blocks) touch ~1,500 tickers with a few
# episodes each. Every instrument any other family points at is studied; the
# tape families share this many of their most frequent.
MAX_TAPE_INSTRUMENTS = 300
MIN_SIGNAL_PROBABILITY = 0.55
# A live price older than this makes an instrument untradeable right now.
MAX_PRICE_AGE = timedelta(days=3)
SIGNAL_SOURCE = "signal_engine"
OUTCOMES_KEPT = 2000
# How long an expired signal may wait for its exit price. A signal expiring
# after Friday's close is first priced at Monday's open; a long weekend adds a
# day. Past this the instrument has stopped printing and the signal is closed
# unpriced.
GRADE_GRACE = timedelta(days=5)

SIGNAL_EVENT_TYPES = [
    "headline", "social_signal", "vessel_dark", "vessel_sts", "supply_chain_metric",
    "filing", "regulatory_event", "insider_cluster", "earnings_surprise", "options_flow",
    "market_anomaly", "equity_block", "thirteen_f", "earnings_reaction", "insider_trade",
]

_EVENTS_SQL = """
    SELECT event_id::text AS event_id, type, source, created_at, occurred_at, headline,
           summary, tags, sentiment, primary_entity_id, financial_data, region
    FROM events
    WHERE created_at > $1 AND created_at <= $2
      AND type = ANY($3::text[])
      AND NOT (type = 'market_anomaly' AND source NOT IN ('alpaca_quant_radar', 'finra_short_volume'))
      AND NOT (type = 'options_flow'
               AND COALESCE((financial_data->>'premium_usd')::float, 0) < 50000)
"""

# The study's reads, from the archive rather than events.
_STUDY_EVENTS_SQL = _EVENTS_SQL.replace("FROM events", "FROM signal_event_archive")

# Copies the newest signal events into the archive. Idempotent: the archive's
# key is (event_id, created_at), so a re-copy is a no-op.
_ARCHIVE_TOPUP_SQL = """
    INSERT INTO signal_event_archive
    SELECT event_id::text, type, source, created_at, occurred_at, headline, summary,
           tags, sentiment, primary_entity_id, financial_data, region
    FROM events
    WHERE created_at > $1
      AND type = ANY($2::text[])
      AND NOT (type = 'market_anomaly' AND source NOT IN ('alpaca_quant_radar', 'finra_short_volume'))
      AND NOT (type = 'options_flow'
               AND COALESCE((financial_data->>'premium_usd')::float, 0) < 50000)
    ON CONFLICT DO NOTHING
"""

# The study reads the 5-minute continuous aggregate (22 Nov 2026): after the August 2026 window was refreshed, scripts/replay_series_vs_5m.py finds it equal to the raw query
# to the cent on every bucket for 500 tickers over 365 days (2.1m buckets, none missing either side). The live paths keep the raw query because the aggregate lags raw
# bars by its refresh window. The aggregate refreshes only the last day, so the study uses it only when it covers every session day of the window
# (shared/utils/series_coverage.py); otherwise it reads the raw bars (counted). `_SERIES_SQL` below is the raw query and the live paths' only series.
_STUDY_SERIES_SQL = """
    SELECT extract(epoch FROM bucket_time)::float8 AS t, close AS c FROM tradfi_bars_5m
    WHERE ticker = $1 AND bucket_time > $2 ORDER BY bucket_time
"""
_SERIES_SQL = """
    SELECT extract(epoch FROM time_bucket('5 minutes', time))::float8 AS t,
           last(close, time) AS c
    FROM tradfi_bars
    WHERE ticker = $1 AND time > $2
    GROUP BY 1 ORDER BY 1
"""


# Adjusted daily closes from the permanent daily_bars table, for the stretch
# before the intraday series begins.
_FIRST_RAW_SQL = "SELECT min(time) AS t FROM tradfi_bars WHERE ticker = $1 AND time > $2"
_RAW_DAY_BUCKETS_SQL = "SELECT count(DISTINCT time_bucket('5 minutes', time)) AS n FROM tradfi_bars WHERE ticker = $1 AND time >= $2 AND time < $3"
MAX_SUSPECT_DAY_CHECKS = 12
_SESSION_DAYS_SQL = "SELECT day FROM daily_bars WHERE ticker = $1 AND day >= $2::date AND close > 0"
_DAILY_SQL = """
    SELECT day, close FROM daily_bars
    WHERE ticker = $1 AND day >= $2::date AND close > 0
    ORDER BY day
"""
_DOLLAR_VOLUME_SQL = """
    SELECT day, close * volume AS dv FROM daily_bars
    WHERE ticker = $1 AND day >= $2::date AND close > 0 AND volume > 0
    ORDER BY day
"""

try:
    from zoneinfo import ZoneInfo
    _NY = ZoneInfo("America/New_York")
except Exception:  # pragma: no cover - tzdata missing
    _NY = None


def _close_ts(day: Any) -> float:
    """The epoch of 16:00 New York on `day`: the moment the daily close existed.

    Stamped at the true close, not a fixed UTC hour, so an event at 16:30 ET is
    never entered at that day's 16:00 close -- which would be a price from
    before the event, and a reaction it could not have traded."""
    if _NY is not None:
        return datetime(day.year, day.month, day.day, 16, 0, tzinfo=_NY).timestamp()
    return datetime(day.year, day.month, day.day, 21, 0, tzinfo=timezone.utc).timestamp()


def merge_daily(daily: Optional[Series], intraday: Optional[Series]) -> Optional[Series]:
    """Daily closes strictly before the first intraday bar, then the intraday bars."""
    if not daily or not daily[0]:
        return intraday
    if not intraday or not intraday[0]:
        return daily
    first = intraday[0][0]
    times, closes = array("d"), array("d")
    for t, c in zip(*daily):
        if t < first:
            times.append(t)
            closes.append(c)
    times.extend(intraday[0])
    closes.extend(intraday[1])
    return (times, closes)


def _row(r: Any) -> Dict[str, Any]:
    d = dict(r)
    fd = d.get("financial_data")
    if isinstance(fd, str):
        try:
            d["financial_data"] = json.loads(fd)
        except ValueError:
            d["financial_data"] = {}
    return d


def _ts(v: Any) -> Optional[float]:
    if isinstance(v, datetime):
        return (v if v.tzinfo else v.replace(tzinfo=timezone.utc)).timestamp()
    try:
        return datetime.fromisoformat(str(v).replace("Z", "+00:00")).timestamp()
    except ValueError:
        return None



def _observations_of(rows: list) -> list:
    """Every observation of a batch of archived event rows, in order; pure, so it can run in a worker thread."""
    out: list = []
    for r in rows:
        out.extend(observations(_row(r)))
    return out


class SignalEngine:
    """Scheduled, not reactive: the reaction study and the live signal loop.

    Deliberately not a Kafka-consuming agent. It acts on no message -- it reads
    the events table on its own clock -- so a subscription would deserialise a
    topic only to discard it.
    """

    def __init__(self, db_client: Any, redis_client: Any) -> None:
        self.db = db_client
        self.redis = redis_client
        self.flags = FeatureFlagManager(redis_client)
        self._cells: Dict[Tuple[str, str], Dict[str, Any]] = {}
        self._liquidity: Dict[str, Tuple[Any, Optional[float]]] = {}
        self._asset_meta: Optional[Dict[str, list]] = None
        self._asset_meta_at = 0.0
        self._producer: Optional[SentinelProducer] = None

    async def run(self) -> None:
        self._producer = SentinelProducer(service_name="signal-engine")
        await self._producer.start()
        safe_create_task(self._archive_loop(), name="signal-archive")
        study = safe_create_task(self._study_loop(), name="signal-study")
        live = safe_create_task(self._live_loop(), name="signal-live")
        try:
            await asyncio.gather(study, live)
        finally:
            study.cancel()
            live.cancel()
            await self._producer.close()

    # -- prices ---------------------------------------------------------------

    async def _series(self, instrument: str, since: datetime, study: bool = False) -> Optional[Series]:
        rows = None
        if study:
            rows = await self.db.query(_STUDY_SERIES_SQL, instrument, since)
            why = "no rows"
            if rows:
                from shared.utils import series_coverage as sc
                sessions = [r["day"] for r in await self.db.query(_SESSION_DAYS_SQL, instrument, since.date()) or []]
                first = await self.db.query_one(_FIRST_RAW_SQL, instrument, since)
                per_day = sc.bucket_days(float(r["t"]) for r in rows)
                checkable, suspects, why = sc.suspect_days(per_day, sessions, first_raw_day=first["t"] if first else None)
                complete = checkable and len(suspects) <= MAX_SUSPECT_DAY_CHECKS
                if checkable and not complete:
                    why = f"{len(suspects)} thin or empty days"
                # A quiet day is not a gap: each suspect day is compared with the raw bars of that one day (an index range read, not the year's re-bucketing).
                for d in suspects if complete else []:
                    lo = datetime(d.year, d.month, d.day, tzinfo=timezone.utc)
                    raw_n = (await self.db.query_one(_RAW_DAY_BUCKETS_SQL, instrument, lo, lo + timedelta(days=1)) or {}).get("n") or 0
                    if int(raw_n) != per_day.get(d, 0):
                        complete, why = False, f"{d}: aggregate {per_day.get(d, 0)} buckets, raw {raw_n}"
                        break
                if not complete:
                    rows = None
            if not rows:
                dropped("agents.signal_engine.study_series_fallback", "the 5-minute aggregate does not cover the window; read the raw bars", logger, detail=f"{instrument}: {why}")
        if not rows:
            rows = await self.db.query(_SERIES_SQL, instrument, since)
        if not rows:
            return None
        times, closes = array("d"), array("d")
        for r in rows:
            c = r.get("c")
            if c is None:
                continue
            # Bars stamped while the market was shut are replays of the last
            # print; measuring a reaction against them measures nothing.
            t = float(r["t"])
            if instrument_closed_at(instrument, datetime.fromtimestamp(t, timezone.utc)):
                continue
            times.append(t)
            closes.append(float(c))
        return (times, closes) if times else None

    async def _daily_series(self, instrument: str, since: datetime) -> Optional[Series]:
        try:
            rows = await self.db.query(_DAILY_SQL, instrument, since.date())
        except Exception as exc:
            swallowed("agents.signal_engine.daily_series", exc, logger)
            return None
        times, closes = array("d"), array("d")
        for r in rows or []:
            try:
                times.append(_close_ts(r["day"]))
                closes.append(float(r["close"]))
            except (TypeError, ValueError, KeyError, AttributeError):
                continue
        return (times, closes) if times else None

    async def _dollar_volume(self, instrument: str, since: datetime) -> Optional[Series]:
        try:
            rows = await self.db.query(_DOLLAR_VOLUME_SQL, instrument, since.date())
        except Exception as exc:
            swallowed("agents.signal_engine.dollar_volume", exc, logger)
            return None
        times, values = array("d"), array("d")
        for r in rows or []:
            times.append(_close_ts(r["day"]))
            values.append(float(r["dv"]))
        return (times, values) if times else None

    # -- the study ------------------------------------------------------------

    async def _archive_recent(self, hours: int = 72) -> None:
        """Copy the last few days of signal events into the permanent archive."""
        try:
            since = datetime.now(timezone.utc) - timedelta(hours=hours)
            await self.db.execute(_ARCHIVE_TOPUP_SQL, since, SIGNAL_EVENT_TYPES)
        except Exception as exc:
            swallowed("agents.signal_engine.archive", exc, logger)

    async def _archive_loop(self):
        while True:
            await self._archive_recent()
            await asyncio.sleep(ARCHIVE_INTERVAL_SEC)

    async def _study_loop(self):
        from shared.utils.retry_sleep import is_connection_error, next_delay

        await asyncio.sleep(30)
        failures = 0
        while True:
            try:
                if signal_study_process.own_process():
                    summary, self._cells = await signal_study_process.run_in_own_process()
                else:
                    summary = await self.run_study()
                logger.info("Reaction study: %s", summary)
                failures = 0
            except Exception as exc:
                # Only a dropped connection is retried soon; a timeout or any other failure waits the full interval (the study is the heaviest read; review L4).
                failures = failures + 1 if is_connection_error(exc) else 0
                logger.error("Reaction study failed: %s", exc, exc_info=True)
            # A failed study retries in 15 minutes, up to four times (a database restart cost a night's run on 13 Nov), not after the full six hours.
            await asyncio.sleep(next_delay(failures, STUDY_INTERVAL_SEC))

    async def _load_observations(self, start: datetime, end: datetime,
                                 types: Optional[List[str]] = None, step_days: int = 1) -> list:
        obs = []
        day = start
        while day < end:
            nxt = min(end, day + timedelta(days=step_days))
            rows = await self.db.query(_STUDY_EVENTS_SQL, day, nxt, types or SIGNAL_EVENT_TYPES)
            # Headline mapping and observation building are CPU work: in a thread, not on the loop (12 Nov measurement, 5.6 s in 600 s).
            obs.extend(await asyncio.to_thread(_observations_of, rows))
            day = nxt
        return obs

    async def run_study(self) -> Dict[str, Any]:
        await self._archive_recent()
        now = datetime.now(timezone.utc)
        since = now - timedelta(days=STUDY_LOOKBACK_DAYS)
        obs = await self._load_observations(since, now)
        # The EDGAR history is selected by acceptance time, so the one-year
        # window read one year of the five on record; the rest never became an
        # episode. Filings before the window are read here, measured at the
        # daily horizons on daily closes.
        deep_since = now - timedelta(days=HISTORY_LOOKBACK_DAYS)
        if deep_since < since:
            obs += await self._load_observations(deep_since, since, DEEP_HISTORY_TYPES, step_days=30)
        eps = await asyncio.to_thread(episodes, obs)
        per_family: Dict[str, int] = {}
        by_inst: Dict[str, list] = {}
        for e in eps:
            per_family[e.family] = per_family.get(e.family, 0) + 1
            by_inst.setdefault(e.instrument, []).append(e)

        # Daily prices from the earliest episode, not from the lookback: the
        # archive is selected by when a row was written, and EDGAR history
        # written today reaches back five years. Read from `since`, every
        # filing older than a year found no price series and was dropped from
        # the measurement without a word -- most 8-K families sat at
        # "insufficient data" with thousands of filings on record.
        daily_since = min([since] + [e.known_at for e in eps]) - timedelta(days=7)
        bench_intraday = await self._series("SPY", since - timedelta(days=1), study=True)
        bench_merged = merge_daily(await self._daily_series("SPY", daily_since), bench_intraday)
        # Size-matched indexes for the daily horizons (reaction_study.size_benchmark).
        size_bench: Dict[str, Optional[Series]] = {"SPY": bench_merged}
        for _floor, etf in SIZE_BENCHMARKS:
            if etf not in size_bench:
                size_bench[etf] = merge_daily(await self._daily_series(etf, daily_since),
                                              await self._series(etf, since - timedelta(days=1), study=True))
        measured: Dict[Tuple[str, str], list] = {}
        intel = {inst for inst, es in by_inst.items() if any(e.family not in PRICE_DIRECTED for e in es)}
        tape_only = sorted(
            (inst for inst in by_inst if inst not in intel), key=lambda i: -len(by_inst[i]),
        )[:MAX_TAPE_INSTRUMENTS]
        ranked = [(i, by_inst[i]) for i in sorted(intel)] + [(i, by_inst[i]) for i in tape_only]
        skipped_instruments = len(by_inst) - len(ranked)
        needs_bars: List[Tuple[str, int]] = []
        untradeable = 0
        try:
            asset_meta = await load_asset_meta(self.redis.raw)
        except Exception as exc:
            swallowed("agents.signal_engine.study_asset_meta", exc, logger)
            asset_meta = None
        for inst, inst_eps in ranked:
            intraday = await self._series(inst, since - timedelta(days=1), study=True)
            # Years of adjusted daily closes ahead of the intraday bars, so the
            # 1d and 5d horizons can measure episodes from before minute
            # history began. The 1h horizon never reads daily points: its
            # volatility and its windows come from the intraday series alone.
            first = min(e.known_at for e in inst_eps)
            series = merge_daily(await self._daily_series(inst, min(since, first) - timedelta(days=7)), intraday)
            if series is None:
                if inst in intel and not inst.endswith("=F"):
                    # A name the free feed cannot serve (delisted, foreign OTC, placeholder, warrant) is counted as
                    # untradeable, not as a gap to fill: delisted history has its own job (collector _delisted_backfill).
                    if priceable_now(inst, asset_meta):
                        needs_bars.append((inst, len(inst_eps)))
                    else:
                        untradeable += 1
                continue
            marks = [e.known_at.timestamp() for e in inst_eps]
            dv = await self._dollar_volume(inst, min(since, first) - timedelta(days=40))
            matched = {e.known_at: size_bench.get(size_benchmark(trailing_dollar_volume(dv, e.known_at.timestamp())))
                       or bench_merged for e in inst_eps}
            for hname, h in HORIZONS.items():
                use = series if h >= timedelta(days=1) else intraday
                if use is None:
                    continue
                stats = scaled_horizon_stats(use, h, marks)
                for e in inst_eps:
                    bench = matched[e.known_at] if h >= timedelta(days=1) else bench_intraday
                    m = measure(e, h, use, bench, stats)
                    if m is not None:
                        measured.setdefault((e.family, hname), []).append(m)
            del series, intraday

        cells: List[CellResult] = []
        now_utc = datetime.now(timezone.utc)
        first_seen: Dict[str, datetime] = {}
        for e in eps:
            if e.family not in first_seen or e.known_at < first_seen[e.family]:
                first_seen[e.family] = e.known_at
        for fam, n in per_family.items():
            age = (now_utc - first_seen[fam]).total_seconds() / 86400.0 if fam in first_seen else None
            for hname in HORIZONS:
                cells.append(evaluate_cell(fam, hname, measured.get((fam, hname), []), n, first_episode_age_days=age))
        finalize(cells)

        table = [c.as_dict() for c in cells]
        for row in table:
            row["description"] = FAMILY_DESCRIPTIONS.get(row["family"], row["family"])
        verdicts: Dict[str, int] = {}
        for c in cells:
            verdicts[c.verdict] = verdicts.get(c.verdict, 0) + 1
        payload = {
            "generated_at": now.isoformat(),
            "lookback_days": STUDY_LOOKBACK_DAYS,
            "history_lookback_days": {t: HISTORY_LOOKBACK_DAYS for t in DEEP_HISTORY_TYPES},
            "episodes": len(eps),
            "instruments": len(by_inst),
            "instruments_not_studied": skipped_instruments,
            "instruments_without_bars": len(needs_bars),
            "instruments_untradeable": untradeable,
            # Queued names Alpaca lists only over the counter: its free feed serves bars for about a third of them.
            "instruments_otc_without_bars": sum(1 for i, _n in needs_bars if exchange_of(i, asset_meta) == "OTC"),
            "verdicts": verdicts,
            "cells": table,
        }
        await self.redis.raw.set(STUDY_KEY, json.dumps(payload, default=str))
        # Ask the market collector for the history these families point at.
        wanted = [i for i, _n in sorted(needs_bars, key=lambda x: -x[1])[:MAX_NEEDS_BARS]]
        await self.redis.raw.delete(NEEDS_BARS_KEY)
        if wanted:
            await self.redis.raw.sadd(NEEDS_BARS_KEY, *wanted)
        # The longer, daily-only list (the collector backfills these without minute bars).
        ranked_needs = [i for i, _n in sorted(needs_bars, key=lambda x: -x[1])[:MAX_NEEDS_DAILY]]
        await self.redis.raw.delete(NEEDS_DAILY_KEY)
        if ranked_needs:
            await self.redis.raw.sadd(NEEDS_DAILY_KEY, *ranked_needs)
        self._cells = {(c.family, c.horizon): c.as_dict() for c in cells}
        return {"episodes": len(eps), "cells": len(cells), "verdicts": verdicts}

    async def _proven(self) -> Dict[Tuple[str, str], Dict[str, Any]]:
        if not self._cells:
            blob = await self.redis.raw.get(STUDY_KEY)
            if blob:
                for c in json.loads(blob).get("cells", []):
                    self._cells[(c["family"], c["horizon"])] = c
                await self._shrinkage_shadow()
        return {k: v for k, v in self._cells.items() if v.get("verdict") == "proven" and tradable_cells.is_tradable_cell(*k)}

    async def _shrinkage_shadow(self) -> None:
        """Record-only: how the flat and the hierarchical hit rate rank the study's cells against the held-out half. Logged and
        kept in one Redis key; the live evidence still uses shrunk_hit_rate and nothing reads this key."""
        try:
            report = shrinkage_comparison(list(self._cells.values()))
            await self.redis.raw.set(HIER_SHADOW_KEY, json.dumps({**report, "at": datetime.now(timezone.utc).isoformat()}), ex=14 * 86400)
            logger.info("Hit-rate shrinkage shadow: %s", report)
        except Exception as exc:
            swallowed("agents.signal_engine.shrinkage_shadow", exc, logger)

    async def _shadow_cells(self) -> Dict[Tuple[str, str], Dict[str, Any]]:
        """Proven cells G4 did not clear (reports/Event backtest scope.md): measured and recorded, never raised."""
        await self._proven()
        return {k: v for k, v in self._cells.items() if v.get("verdict") == "proven" and not tradable_cells.is_tradable_cell(*k)}

    async def _record_shadow(self, family: str, hname: str, instrument: str, direction: int, event_id: Any, why: str, now: datetime) -> None:
        """A would-be signal kept for research: a capped sorted set, no evidence key, nothing published."""
        try:
            entry = {"family": family, "horizon": hname, "instrument": instrument, "direction": direction,
                     "event_id": str(event_id), "why": why, "at": now.isoformat()}
            await self.redis.raw.zadd(SHADOW_KEY, {json.dumps(entry): now.timestamp()})
            await self.redis.raw.zremrangebyrank(SHADOW_KEY, 0, -SHADOW_CAP - 1)
            await self.redis.raw.expire(SHADOW_KEY, 45 * 86400)
        except Exception as exc:
            swallowed("agents.signal_engine.shadow_record", exc, logger)

    async def _instrument_ok(self, instrument: str, direction: int, now: datetime) -> Tuple[bool, str]:
        """G4's instrument gate: liquid, and for a short shortable and easy to borrow. Unknown is not a pass."""
        day = now.date()
        hit = self._liquidity.get(instrument)
        if hit is None or hit[0] != day:
            series = await self._dollar_volume(instrument, now - timedelta(days=45))
            vals = list(series[1])[-30:] if series else []
            hit = (day, (sum(vals) / len(vals)) if vals else None)
            self._liquidity[instrument] = hit
        asset = None
        if direction < 0:
            if self._asset_meta is None or now.timestamp() - self._asset_meta_at > 3600:
                try:
                    self._asset_meta = await load_asset_meta(self.redis.raw)
                    self._asset_meta_at = now.timestamp()
                except Exception as exc:
                    swallowed("agents.signal_engine.asset_meta", exc, logger)
            asset = (self._asset_meta or {}).get(instrument)
        return tradable_cells.instrument_ok(hit[1], direction, asset)

    # -- the live loop --------------------------------------------------------

    async def _live_loop(self):
        await asyncio.sleep(45)
        while True:
            try:
                await self.live_tick()
                await self.expire_signals()
            except Exception as exc:
                logger.error("Signal live loop failed: %s", exc, exc_info=True)
            await asyncio.sleep(LIVE_INTERVAL_SEC)

    async def live_tick(self) -> int:
        raw = self.redis.raw
        now = datetime.now(timezone.utc)
        cursor_blob = await raw.get(CURSOR_KEY)
        cursor = (
            datetime.fromisoformat(cursor_blob.decode() if isinstance(cursor_blob, bytes) else cursor_blob)
            if cursor_blob else now - timedelta(minutes=10)
        )
        proven = await self._proven()
        shadow = await self._shadow_cells()
        # With nothing proven no event can raise or record anything, so they are not read.
        rows = await self.db.query(_EVENTS_SQL, cursor, now, SIGNAL_EVENT_TYPES) if proven or shadow else []
        await raw.set(CURSOR_KEY, now.isoformat())
        if not rows:
            return 0

        touched = set()
        recent_cache: Dict[str, Optional[Series]] = {}
        for r in rows:
            row = _row(r)
            for o in observations(row):
                for hname in HORIZONS:
                    cell = proven.get((o.family, hname))
                    if not cell:
                        if (o.family, hname) in shadow:
                            await self._record_shadow(o.family, hname, o.instrument, o.direction, o.event_id,
                                                      "proven cell not cleared by G4", now)
                        continue
                    if o.instrument not in recent_cache:
                        recent_cache[o.instrument] = await self._series(o.instrument, now - timedelta(days=4))
                    recent = recent_cache[o.instrument]
                    if recent is None or now.timestamp() - recent[0][-1] > MAX_PRICE_AGE.total_seconds():
                        continue  # no live price: not tradeable now
                    direction = o.direction
                    if o.family in PRICE_DIRECTED:
                        pm = pre_move(recent, o.known_at)
                        if pm is None or abs(pm) < 0.001:
                            continue
                        direction = (1 if pm > 0 else -1) * int(cell.get("sign") or 1)
                    if direction == 0:
                        continue
                    ok, why = await self._instrument_ok(o.instrument, direction, now)
                    if not ok:
                        dropped("agents.signal_engine.not_tradable", f"signal withheld, instrument not tradable: {why}", logger,
                                detail=f"{o.instrument} {o.family} {hname}")
                        await self._record_shadow(o.family, hname, o.instrument, direction, o.event_id, why, now)
                        continue
                    evidence = {
                        "family": o.family, "direction": direction, "event_id": o.event_id,
                        "headline": (row.get("headline") or "")[:200],
                        "hit": shrunk_hit_rate(float(cell["hit_rate"]), int(cell["units"])),
                        "mean_bps": cell.get("mean_bps"), "units": cell.get("units"),
                        "q": cell.get("q"), "at": o.known_at.isoformat(),
                    }
                    key = EVIDENCE_KEY.format(instrument=o.instrument, horizon=hname)
                    await raw.zadd(key, {json.dumps(evidence): o.known_at.timestamp()})
                    await raw.zremrangebyscore(key, 0, now.timestamp() - HORIZONS[hname].total_seconds())
                    await raw.expire(key, int(HORIZONS[hname].total_seconds()) + 3600)
                    touched.add((o.instrument, hname))

        raised = 0
        for inst, hname in touched:
            raised += await self._evaluate(inst, hname, now)
        return raised

    async def _evaluate(self, instrument: str, hname: str, now: datetime) -> int:
        if not await self.flags.is_enabled("trade_signals", ticker=instrument):
            return 0
        raw = self.redis.raw
        items = [json.loads(x) for x in await raw.zrange(EVIDENCE_KEY.format(instrument=instrument, horizon=hname), 0, -1)]
        latest: Dict[str, Dict[str, Any]] = {}
        for ev in items:
            latest[ev["family"]] = ev
        directions = {ev["direction"] for ev in latest.values()}
        if len(directions) != 1:
            return 0  # proven families disagree: no signal
        direction = directions.pop()
        prob = combine([ev["hit"] for ev in latest.values()])
        if prob < MIN_SIGNAL_PROBABILITY:
            return 0
        signal_id = f"{instrument}:{hname}:{'long' if direction > 0 else 'short'}"
        if hname == "1h" and (session_label_at(instrument, now) != Session.REGULAR.name
                              or session_label_at(instrument, now + HORIZONS[hname]) != Session.REGULAR.name):
            # An hour's signal outside the hour it could be traded in: 102 of
            # 130 graded outcomes to 19 Oct 2026 were "no price at expiry",
            # most of them 1h signals raised after the close.
            dropped("agents.signal_engine.outside_session", f"{signal_id} at {now.isoformat()}", logger)
            return 0
        existing = await raw.hget(ACTIVE_KEY, signal_id)
        if existing:
            sig = json.loads(existing)
            sig["evidence"] = list(latest.values())
            sig["probability"] = round(prob, 3)
            await raw.hset(ACTIVE_KEY, signal_id, json.dumps(sig))
            return 0
        cost = cost_bps(instrument)
        if direction < 0:
            # A short pays its borrow over the horizon, and a name too costly to
            # borrow is not shorted at all: the filing families' edge sits
            # mostly in small issuers, where borrow is dearest.
            fee = await self._borrow_fee(instrument)
            if fee is not None and fee > HARD_TO_BORROW_FEE:
                dropped("agents.signal_engine.hard_to_borrow", f"{instrument}: borrow {fee:.1f}%/yr", logger)
                return 0
            cost += borrow_cost_bps(fee, HORIZONS[hname])
        recent = await self._series(instrument, now - timedelta(days=4))
        entry_price = float(recent[1][-1]) if recent else None
        spy_recent = await self._series("SPY", now - timedelta(days=4))
        expected_bps = round(sum(float(ev.get("mean_bps") or 0) for ev in latest.values()), 1)
        sig = {
            "id": signal_id, "instrument": instrument, "horizon": hname,
            "direction": "long" if direction > 0 else "short",
            "probability": round(prob, 3), "expected_bps": expected_bps,
            "cost_bps": round(cost, 1),
            "created_at": now.isoformat(),
            "expires_at": (now + HORIZONS[hname]).isoformat(),
            "entry_price": entry_price,
            # Graded net of the market, as the study judges the families.
            "spy_entry": float(spy_recent[1][-1]) if spy_recent else None,
            "evidence": list(latest.values()),
            "families": sorted(latest),
        }
        await raw.hset(ACTIVE_KEY, signal_id, json.dumps(sig))
        await self._publish(sig)
        logger.info("Trade signal %s p=%.2f from %s", signal_id, prob, ", ".join(sig["families"]))
        return 1

    async def _publish(self, sig: Dict[str, Any]) -> None:
        fams = ", ".join(sig["families"])
        side = "LONG" if sig["direction"] == "long" else "SHORT"
        event_type = EventType.TRADE_SIGNAL
        event = NormalizedEvent.model_validate({
            "type": event_type,
            "occurred_at": sig["created_at"],
            "source": SIGNAL_SOURCE,
            "primary_entity": {"id": sig["instrument"], "type": "instrument", "name": sig["instrument"]},
            "headline": (
                f"{sig['instrument']} {'leans up' if sig['direction'] == 'long' else 'leans down'} over the next "
                f"{sig['horizon']} ({sig['probability']:.0%} likely), from {fams.replace('_', ' ')}"
            ),
            "summary": (
                f"Raised because {len(sig['families'])} proven signal famil"
                f"{'y' if len(sig['families']) == 1 else 'ies'} agree ({fams}). Expected move "
                f"{sig['expected_bps']} bps against {sig['cost_bps']} bps of costs. Every family "
                "behind it passed the reaction study: enough independent episodes, false-discovery "
                "control, a held-out confirmation and the cost hurdle."
            ),
            "financial_data": {"ticker": sig["instrument"], "side": "BUY" if side == "LONG" else "SELL"},
            "tags": ["trade_signal", f"exposes:{sig['instrument']}", f"horizon:{sig['horizon']}",
                     f"direction:{sig['direction']}"] + [f"family:{f}" for f in sig["families"]],
            "anomaly_score": sig["probability"],
        })
        await self._producer.send(
            Topics.RAW_TRADFI,
            RawEvent(source=SIGNAL_SOURCE, occurred_at=event.occurred_at,
                     raw_payload={"normalized_event": event.model_dump(mode="json")}).model_dump(mode="json"),
            key=sig["instrument"],
        )

    async def _borrow_fee(self, instrument: str) -> Optional[float]:
        """The latest quoted annual borrow fee in percent, or None."""
        try:
            row = await self.db.query_one(_FEE_SQL, instrument.upper())
            return float(row["fee_rate"]) if row and row.get("fee_rate") is not None else None
        except Exception as exc:
            swallowed("agents.signal_engine.borrow_fee", exc, logger)
            return None

    async def expire_signals(self) -> int:
        """Take expired signals off the board, then grade every one whose exit
        price now exists.

        Grading used to happen on the first pass after expiry, which runs within
        a minute of it. The exit price is the first bar stamped at or after the
        expiry, and bars are stamped at the start of their five minutes, so that
        bar could not exist yet: every signal closed "no price at expiry" and the
        calibration behind the probabilities never received an outcome. Expired
        signals now wait in AWAITING_KEY until the bar exists, or GRADE_GRACE
        passes."""
        raw = self.redis.raw
        now = datetime.now(timezone.utc)
        for sid, blob in (await raw.hgetall(ACTIVE_KEY) or {}).items():
            sig = json.loads(blob)
            exp = _ts(sig.get("expires_at"))
            if exp is None or exp > now.timestamp():
                continue
            # Keyed by creation too: a fresh signal with the same id may expire
            # while this one is still waiting.
            await raw.hset(AWAITING_KEY, f"{sid}@{sig['created_at']}", blob)
            await raw.hdel(ACTIVE_KEY, sid)
        closed = 0
        for wid, blob in (await raw.hgetall(AWAITING_KEY) or {}).items():
            sig = json.loads(blob)
            exp = _ts(sig.get("expires_at"))
            if exp is None:
                continue
            series = await self._series(sig["instrument"], datetime.fromtimestamp(exp, timezone.utc) - timedelta(hours=1))
            exit_px = exit_price(series, exp)
            if exit_px is None and now.timestamp() - exp < GRADE_GRACE.total_seconds():
                continue
            spy_exit = exit_price(await self._series("SPY", datetime.fromtimestamp(exp, timezone.utc) - timedelta(hours=1)),
                                  exp) if sig.get("spy_entry") else None
            outcome = grade(sig, exit_px, spy_exit)
            # Kept apart from the correlation calibration list: "this signal made money after costs" is not the outcome a
            # correlation's confidence is fitted to, and the signal's own probability is never read from that fit.
            await raw.lpush(OUTCOMES_KEY, json.dumps(outcome))
            await raw.ltrim(OUTCOMES_KEY, 0, OUTCOMES_KEPT - 1)
            await raw.hdel(AWAITING_KEY, wid)
            closed += 1
        return closed


_FEE_SQL = "SELECT fee_rate FROM borrow_rates WHERE ticker = $1 AND fee_rate IS NOT NULL ORDER BY day DESC LIMIT 1"


def borrow_cost_bps(fee_pct_annual: Optional[float], horizon: timedelta) -> float:
    """Borrow paid over a holding period, in bps, from an annual fee in percent."""
    if not fee_pct_annual:
        return 0.0
    return float(fee_pct_annual) * 100.0 * horizon.total_seconds() / (365 * 86400)


def exit_price(series: Optional[Series], expires_ts: float) -> Optional[float]:
    """The first close stamped at or after the expiry, or None while none exists."""
    if series is None:
        return None
    for t, c in zip(*series):
        if t >= expires_ts:
            return float(c)
    return None


def grade(sig: Dict[str, Any], exit_px: Optional[float], spy_exit: Optional[float] = None) -> Dict[str, Any]:
    """A closed signal's outcome: its return in the signal's direction, net of
    SPY's move over the same window when both SPY prices are known, and a hit
    when that beats the signal's own costs."""
    outcome: Dict[str, Any] = {"id": sig["id"], "instrument": sig["instrument"], "horizon": sig["horizon"],
                               "direction": sig["direction"], "probability": sig["probability"],
                               "families": sig["families"], "created_at": sig["created_at"],
                               "expires_at": sig["expires_at"]}
    entry = sig.get("entry_price")
    entry_f = float(entry) if isinstance(entry, (int, float)) and math.isfinite(entry) else 0.0
    exit_f = float(exit_px) if isinstance(exit_px, (int, float)) and math.isfinite(exit_px) else 0.0
    if exit_f > 0 and entry_f > 0:
        sign = 1 if sig["direction"] == "long" else -1
        move = math.log(exit_f / entry_f)
        spy_entry = sig.get("spy_entry")
        spy_entry_f = float(spy_entry) if isinstance(spy_entry, (int, float)) and math.isfinite(spy_entry) else 0.0
        spy_exit_f = float(spy_exit) if isinstance(spy_exit, (int, float)) and math.isfinite(spy_exit) else 0.0
        if spy_entry_f > 0 and spy_exit_f > 0:
            move -= math.log(spy_exit_f / spy_entry_f)
            outcome["net_of"] = "SPY"
        ret_bps = 1e4 * sign * move
        outcome.update(exit_price=exit_f, return_bps=round(ret_bps, 1), hit=ret_bps > float(sig["cost_bps"]))
    else:
        outcome.update(return_bps=None, hit=None,
                       note="no entry price" if not entry else "no price within the grace period")
    return outcome


__all__ = ["GRADE_GRACE", "SignalEngine", "borrow_cost_bps", "exit_price", "grade"]
