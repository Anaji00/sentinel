"""
services/correlation/statistical_discovery.py

STATISTICAL CORRELATION DISCOVERY ENGINE (§4.1 - §4.4)
======================================================
Systematic, scheduled statistical discovery engine:
1. Prunes candidate asset pairs using Tier-3 graph topology & core watchlists (§4.1).
2. Reads historical price series from Tier-2 TimescaleDB Continuous Aggregates (CAGGs).
3. Computes rolling Pearson/Spearman correlations, bidirectional Granger causality, and cointegration (§4.2).
4. Fits intra-tradfi sector excitation point processes with IntraTradFiHawkesCorrelator (§4.3).
5. Calibrates significance cutoffs using ThresholdCalibrationHarness (§4.4).
6. Writes results strictly as governed graph proposals via Kafka Topics.ONTOLOGY_PROPOSALS.
"""

import asyncio
import json
import logging
import math
import os
import time
from typing import Dict, List, Tuple, Set, Optional, Any
from datetime import datetime

import numpy as np

from shared.kafka import SentinelProducer, Topics
from shared.utils.edge_proposals import stamp_replication
from shared.utils.residual_corr import is_market_beta_pair
from shared.utils import correlation_switches, quant_calc, switches
from shared.utils.feature_flags import FeatureFlagManager
from services.correlation.sector_hawkes import IntraTradFiHawkesCorrelator, GICS_SECTORS
from services.reasoning.calibration_harness import ThresholdCalibrationHarness
from services.correlation.edge_survival import EdgeSurvivalTracker, EdgeRegistration
from shared.utils.regime import current_regime
from shared.utils.entity_resolution import looks_like_ticker
from shared.utils.equities import asset_class
from shared.utils.quiet_failures import dropped, swallowed
from shared.utils.market_session import instrument_closed_at
from shared.utils.partial_correlation import partial_network
from services.correlation import peer_graph

logger = logging.getLogger("correlation.statistical_discovery")

UNIVERSE_KEPT_S = 6 * 3600      # how long the list of names with the most bars is used before it is counted again (Alessio, 31 Dec 2026)
UNIVERSE_STALE_S = 24 * 3600    # how long the last good list may stand in when that count fails


def pearson_on_returns(prices_a, prices_b):
    """Pearson correlation of two price series' returns, with its p-value.

    Extracted so discovery and the out-of-sample re-test compute the *same*
    statistic. They must: a verdict reached with a different measure than the
    one that found the edge would fail edges that never changed, and the
    difference would look like the edge decaying rather than like a bug.

    Returns (r, p) or (None, None) when the series cannot support the estimate.
    """
    min_len = min(len(prices_a), len(prices_b))
    if min_len < 20:
        return None, None

    x = np.array(prices_a[-min_len:], dtype=np.float64)
    y = np.array(prices_b[-min_len:], dtype=np.float64)

    ret_x = np.diff(x) / (x[:-1] + 1e-8)
    ret_y = np.diff(y) / (y[:-1] + 1e-8)

    # A flat series has no correlation to measure, only floating-point noise.
    if len(ret_x) < 15 or np.std(ret_x) < 1e-6 or np.std(ret_y) < 1e-6:
        return None, None

    r = float(np.corrcoef(ret_x, ret_y)[0, 1])
    n = len(ret_x)
    df = n - 2
    t_stat = r * math.sqrt(df / max(1e-6, 1.0 - r ** 2)) if abs(r) < 0.9999 else 999.0
    # Student's t, as the peer graph uses. The normal curve gave p-values too small on short samples (29 Nov 2026).
    return r, peer_graph._two_sided_p(abs(t_stat), df)


def retest_statistic(method: str, a: List[float], b: List[float]) -> Tuple[Optional[float], Optional[float]]:
    """(statistic, p-value) for re-testing an edge with the method that found it:
    the F statistic of A Granger-causing B for a Granger edge, the return
    correlation otherwise."""
    if method == "granger":
        gc = quant_calc.granger_causality(list(a), list(b), max_lag=3)
        if not gc:
            return None, None
        return float(gc.get("f_statistic", 0.0)), _granger_p(gc)
    return pearson_on_returns(a, b)


def _granger_p(gc_result: Dict[str, Any]) -> float:
    """Extracts a Granger p-value, defaulting to 1.0 when absent.

    A missing p-value means the test produced no measurement. Defaulting it to a
    significant value would stamp an unmeasured relationship onto the graph as a
    strong one, so the safe default is "not significant".
    """
    p = (gc_result or {}).get("p_value")
    if p is None:
        return 1.0
    try:
        val = float(p)
    except (TypeError, ValueError):
        return 1.0
    return val if math.isfinite(val) else 1.0

def _bar_time(value: Any) -> Optional[datetime]:
    """A bar's time as a datetime, from the driver's datetime or an ISO string."""
    return datetime.fromisoformat(value.replace("Z", "+00:00")) if isinstance(value, str) else value


# How old the newest bar may be before a series is not a series any more.
#
# `fetch_price_series` had no WHERE on time, so a hundred rows from a dead
# ticker were indistinguishable from a hundred rows from a live one. CL=F, BZ=F,
# GC=F, SI=F and NG=F stopped on 2026-09-04 and this job went on publishing from
# them for 12.7 days -- "Statistical Correlation Link: BZ=F <-> CL=F r=1.000,
# p=0.0000" under FDR control at alpha=0.05, which lends a dead series the full
# authority of a live measurement. A correlation between two frozen series is
# perfect by construction: neither moves.
#
# Six hours spans an overnight gap and a weekend morning without complaining,
# and is two orders of magnitude short of twelve days.
MAX_SERIES_STALENESS_SEC = int(os.getenv("DISCOVERY_MAX_SERIES_STALENESS_SEC", str(6 * 3600)))

# Core candidate seed tickers (Tech / Semi / Defense / Energy / Macro Proxies)
DEFAULT_WATCHLIST_TICKERS = [
    "NVDA", "TSM", "AAPL", "MSFT", "AMD", "AVGO", "QQQ", "SPY",
    "GOOGL", "AMZN", "META", "INTC", "ASML", "MU",
    "XOM", "CVX", "OXY", "LMT", "RTX", "GD",
    "CL=F", "GC=F", "TNX", "DXY", "EURUSD", "BTC-USD", "ETH-USD"
]

# Sector ETF mappings for Intra-TradFi Hawkes Contagion
SECTOR_ETF_MAP = {
    "Technology": "XLK",
    "Healthcare": "XLV",
    "Financials": "XLF",
    "Consumer Cyclical": "XLY",
    "Communication Services": "XLC",
    "Industrials": "XLI",
    "Consumer Defensive": "XLP",
    "Energy": "XLE",
    "Utilities": "XLU",
    "Real Estate": "XLRE",
    "Basic Materials": "XLB",
}


# One probe per named symbol on the (ticker, time) index, not a scan of 30 days of bars.
_ANY_BAR_SQL = """
    SELECT t AS ticker FROM unnest($1::text[]) AS t
    WHERE EXISTS (SELECT 1 FROM tradfi_bars b WHERE b.ticker = t AND b.time > NOW() - INTERVAL '30 days')
"""

class StatisticalDiscoveryEngine:
    """
    Continuous statistical correlation discovery engine.
    Reads durable TimescaleDB CAGGs, runs mathematical causal/correlation tests,
    and updates the Neo4j Knowledge Graph via governed proposals.
    """

    _universe: List[str] = []         # replaced, never changed in place
    _universe_at: float = 0.0

    def __init__(
        self,
        db_client=None,
        redis_client=None,
        neo4j_client=None,
        producer: Optional[SentinelProducer] = None,
        candidate_tickers: Optional[List[str]] = None,
    ):
        self.db = db_client
        self.redis = redis_client
        self.neo4j = neo4j_client
        self.producer = producer
        self.candidate_tickers = candidate_tickers or DEFAULT_WATCHLIST_TICKERS
        self.sector_hawkes = IntraTradFiHawkesCorrelator()
        self.calibrator = ThresholdCalibrationHarness(db_client=self.db, redis_client=self.redis)
        self.flags = FeatureFlagManager(redis_client=self.redis)
        self.survival = EdgeSurvivalTracker(redis_client=self.redis)

    # ── 1. CANDIDATE PAIR GENERATION (§4.1) ────────────────────────────────────

    async def build_candidate_pairs(self) -> List[Tuple[str, str]]:
        """
        Builds candidate pairs pruned by Tier-3 Knowledge Graph topology
        and core cross-asset proxies, preventing combinatorial O(N^2) noise.
        """
        pairs: Set[Tuple[str, str]] = set()

        # 1. Structural graph relationships from Neo4j
        if self.neo4j:
            try:
                query = """
                MATCH (a)-[r:CUSTOMER_OF|SUPPLIER_TO|COMPETES_WITH|SYMPATHY_MOVER|COMMODITY_EXPOSURE|FX_EXPOSURE_TO|RELATED_TO]->(b)
                WHERE (a:Company OR a:Entity) AND (b:Company OR b:Entity OR b:Commodity OR b:Index OR b:CryptoAsset OR b:MacroFactor)
                RETURN toUpper(coalesce(a.name, a.id)) AS src, toUpper(coalesce(b.name, b.id)) AS tgt
                // Supply ties first, then the rest: 200 pairs are tested.
                ORDER BY CASE type(r) WHEN 'SUPPLIER_TO' THEN 0 WHEN 'CUSTOMER_OF' THEN 0 WHEN 'COMMODITY_EXPOSURE' THEN 1
                         WHEN 'COMPETES_WITH' THEN 2 ELSE 3 END, coalesce(r.weight, 1.0) DESC, src, tgt
                LIMIT 200
                """
                records = await self.neo4j.query(query)
                for r in (records or []):
                    src, tgt = r.get("src"), r.get("tgt")
                    if not (src and tgt and src != tgt and len(src) <= 10 and len(tgt) <= 10):
                        continue
                    # A short uppercase string is not an instrument.
                    #
                    # The only gate was length, so anything the graph called an
                    # entity became a candidate for Granger causality and
                    # cointegration. Measured on the live candidate list:
                    # EVENT1, EVENT2, EVENT3, EVENT_1, EVENT_2, EVENT_3 --
                    # which are nodes named `event_1` and `event(s)`, model
                    # output stored as entities -- alongside MEA1304, a flight
                    # callsign, and ARZANA and MISHELL, which are vessels.
                    #
                    # `asset_class` returns None for all of them and a real
                    # class for CL=F, GC=F, BTC-USD and QQQ, which the
                    # ticker-shape predicates reject. It is not perfect:
                    # APATE, a vessel, is five uppercase letters and classifies
                    # as an equity. It has no bars, so it still shows up in the
                    # "no usable price history" report below rather than
                    # silently consuming an evaluation.
                    if asset_class(src) is None or asset_class(tgt) is None:
                        dropped(
                            "correlation.candidate_not_an_instrument",
                            "a graph entity that is not a tradeable symbol",
                            logger,
                            detail=f"{src}/{tgt}",
                            # The kind, not the instance. Keying on the symbol
                            # would make each of the graph's entity names its
                            # own first occurrence, which is entry 680 in this
                            # document, committed by me one line at a time.
                            # Two kinds are worth telling apart: a vessel named
                            # APATE is shaped exactly like a ticker and needs a
                            # different answer from a node called `event(s)`.
                            variant=(
                                "ticker_shaped"
                                if looks_like_ticker(src) or looks_like_ticker(tgt)
                                else "not_a_symbol"
                            ),
                        )
                        continue
                    pair = (src, tgt) if src < tgt else (tgt, src)
                    pairs.add(pair)
            except Exception as e:
                logger.debug(f"Neo4j topology pair extraction fallback: {e}")

        # 2. Add high-conviction core semi/tech peer pairs
        core_peers = [
            ("NVDA", "TSM"), ("NVDA", "AMD"), ("NVDA", "AVGO"), ("NVDA", "QQQ"),
            ("AAPL", "MSFT"), ("AAPL", "TSM"), ("AMD", "INTC"), ("ASML", "TSM"),
            ("XOM", "CVX"), ("XOM", "CL=F"), ("CVX", "CL=F"), ("OXY", "CL=F"),
            ("LMT", "RTX"), ("LMT", "GD"), ("SPY", "QQQ"), ("SPY", "TNX"),
            ("GC=F", "DXY"), ("CL=F", "DXY"), ("EURUSD", "DXY"), ("BTC-USD", "QQQ"),
        ]
        for src, tgt in core_peers:
            pair = (src, tgt) if src < tgt else (tgt, src)
            pairs.add(pair)

        # 3. The rest of the universe this platform actually holds bars for.
        #
        # The list above is thirty hand-written pairs, and the job reported
        # "evaluated 17 candidate pairs" against a store holding 2,335,815 rows
        # across 1,181 tickers. Eight of the twenty core equity/commodity pairs
        # were unevaluable, and they were exactly the cross-asset ones: TNX,
        # DXY, BTC-USD, ETH-USD, EURUSD and XLI have zero rows, under any
        # spelling. So equities-vs-rates, vs-the-dollar, vs-FX and vs-crypto
        # could not be tested at all and every surviving pair was
        # equity-against-equity -- on a platform whose stated purpose is
        # cross-asset correlation.
        #
        # Widened from the data rather than from a longer hand-list: the tickers
        # with enough recent history to support an estimate are paired against
        # the core names, which keeps the candidate count bounded and the pairs
        # meaningful while making the engine's reach a function of what is
        # collected instead of what somebody remembered to type.
        liquid = await self._tickers_with_history()
        if liquid:
            anchors = [t for t in ("SPY", "QQQ", "CL=F", "GC=F", "TLT") if t in liquid]
            for anchor in anchors:
                for other in liquid:
                    if other == anchor:
                        continue
                    pair = (anchor, other) if anchor < other else (other, anchor)
                    pairs.add(pair)

        # 4. Say what cannot be tested, rather than dropping it silently.
        #
        # A pair whose series is missing is skipped downstream with no record,
        # which is how six symbols came to be named in the candidate list for
        # months while none of them existed. Naming them is the difference
        # between a gap that is visible and one that has to be measured to find.
        if liquid:
            named = {t for pair in pairs for t in pair if not str(t).startswith("MACRO:")}
            absent = await self._without_any_bar(named - set(liquid))
            if absent:
                logger.warning(
                    "Candidate pairs name %s symbol(s) with no usable price history, "
                    "so every pair involving them is unevaluable: %s",
                    len(absent), ", ".join(absent[:20]),
                )

        return list(pairs)

    async def _without_any_bar(self, tickers: set) -> list:
        """Of `tickers`, those with no bar at all in 30 days, sorted. `_tickers_with_history` returns only the busiest names, so being outside it
        is not having no history: the warning named XOM, CVX, LMT and five more with 1,000 to 2,900 bars in three days (5 Dec 2026). A store
        that cannot be read names nothing and is counted."""
        if self.db is None or not tickers:
            return []
        try:
            rows = await self.db.query(_ANY_BAR_SQL, sorted(str(t) for t in tickers))
        except Exception as e:
            swallowed("correlation.statistical_discovery._without_any_bar", e, logger)
            return []
        return sorted(set(str(t) for t in tickers) - {str(r["ticker"]) for r in (rows or [])})

    async def _tickers_with_history(self, min_bars: int = 200, limit: int = 60) -> list:
        """Tickers with enough recent bars for a correlation to mean anything.

        `min_bars` sits well above the twenty `pearson_on_returns` requires, so a
        symbol that only just qualifies does not enter the candidate set and then
        fail the FDR correction on noise.

        The answer is kept for UNIVERSE_KEPT_S: counting a month of bars on every pass read 3.5 TB between 14 and 31 December 2026 for a list that
        hardly moves in hours. It is held in memory, so the first pass after a restart asks again. An empty or failed answer is never kept: the
        last good list stands in for up to UNIVERSE_STALE_S while each pass asks again, and after that the list is empty.
        """
        if self.db is None:
            return []
        age = time.monotonic() - self._universe_at
        if self._universe and age < UNIVERSE_KEPT_S:
            return list(self._universe)
        found = await self._read_tickers_with_history(min_bars, limit)
        if found:
            self._universe, self._universe_at = found, time.monotonic()
            return list(found)
        return list(self._universe) if age < UNIVERSE_STALE_S else []

    async def _read_tickers_with_history(self, min_bars: int, limit: int) -> list:
        """The count itself; an empty list when it fails."""
        try:
            rows = await self.db.query(
                """
                SELECT ticker, COUNT(*) AS n
                  FROM tradfi_bars
                 WHERE time > NOW() - INTERVAL '30 days'
                 GROUP BY ticker
                HAVING COUNT(*) >= $1
                 ORDER BY n DESC
                 LIMIT $2
                """,
                min_bars, limit,
            )
            return [r["ticker"] for r in (rows or []) if r.get("ticker")]
        except Exception as e:
            # Counted, not whispered. A universe query that silently fails takes
            # the engine back to the seventeen hand-listed pairs it was widened
            # from, and a DEBUG line in a deployment that emits none would never
            # say so.
            swallowed("correlation.statistical_discovery._tickers_with_history", e, logger)
            return []

    # ── 2. PRICE & SURPRISE SERIES RETRIEVAL FROM TIMESCALEDB (§4.1, §4.2, §5.2) ──

    async def fetch_price_series(self, ticker: str, limit: int = 100) -> List[float]:
        """
        Fetches historical closing price series from TimescaleDB Continuous Aggregates (CAGGs),
        falling back to tradfi_bars hypertable.
        """
        return [close for _, close in await self.fetch_timed_series(ticker, limit)]

    async def fetch_timed_series(self, ticker: str, limit: int = 100) -> List[Tuple[Any, float]]:
        """The newest `limit` closes with the time of each bar, oldest first. Two names are compared by these times: paired by position,
        one missing bar set every later bar of the pair against a different moment (24 Dec 2026)."""
        if not self.db:
            return []

        try:
            # Query 5-minute continuous aggregate first
            # Is this series alive at all?
            #
            # Asked once, about the newest bar, rather than by filtering rows to
            # a window. The distinction matters: filtering rows would also
            # truncate a healthy series to whatever fits the window -- six hours
            # of five-minute bars is 72, short of the 100 these tests want -- so
            # it would weaken every live correlation to exclude the dead ones.
            # A series is either current or it is not, and that is a property of
            # its last observation.
            fresh = await self.db.query(
                """
                SELECT 1
                FROM tradfi_bars
                WHERE ticker = $1
                  AND time > NOW() - ($2 || ' seconds')::INTERVAL
                LIMIT 1
                """,
                ticker.upper(), str(MAX_SERIES_STALENESS_SEC),
            )
            if not fresh:
                # Counted, not silent: a series going quiet is the event this
                # missed for twelve days, and it should be visible when it
                # happens rather than inferred from correlations that look odd.
                # Keyed by asset class, not by ticker.
                #
                # 421 series were refused in fifteen minutes on a Sunday, which
                # is correct -- equities have no bar since Friday's close -- and
                # was indistinguishable in the count from the feed failing.
                # Equity markets close and crypto does not, so the class is
                # what separates "the market is shut" from "this feed stopped":
                # every equity stale at once is a weekend, crypto stale at all
                # is a fault. Keying on the ticker would make each of several
                # hundred symbols its own first occurrence, which is the
                # mistake made once already in this audit.
                dropped(
                    "correlation.statistical_discovery.stale_series",
                    f"no bar within {MAX_SERIES_STALENESS_SEC}s; not correlated",
                    logger,
                    detail=ticker.upper(),
                    variant=asset_class(ticker) or "unclassified",
                )
                return []

            query_cagg = """
            SELECT bucket_time, close FROM tradfi_bars_5m
            WHERE ticker = $1
            ORDER BY bucket_time DESC
            LIMIT $2
            """
            rows = await self.db.query(query_cagg, ticker.upper(), limit)
            if not rows:
                # Fallback to 1-minute tradfi_bars hypertable
                query_bars = """
                SELECT time AS bucket_time, close FROM tradfi_bars
                WHERE ticker = $1
                ORDER BY time DESC
                LIMIT $2
                """
                rows = await self.db.query(query_bars, ticker.upper(), limit)

            if rows:
                return [(_bar_time(r.get("bucket_time")), float(r["close"])) for r in reversed(rows) if r.get("close") is not None]
        except Exception as e:
            logger.debug(f"TimescaleDB price series fetch error for {ticker}: {e}")

        return []

    async def fetch_aligned_pair(self, a: str, b: str, limit: int = 120) -> Tuple[List[float], List[float]]:
        """The most recent `limit` 5-minute buckets both names traded, oldest first."""
        if not self.db:
            return [], []
        try:
            rows = await self.db.query(
                """
                SELECT ticker, bucket_time, close FROM tradfi_bars_5m
                WHERE ticker = ANY($1::text[]) AND close IS NOT NULL AND close > 0
                  AND bucket_time > NOW() - INTERVAL '30 days'
                """,
                [a.upper(), b.upper()],
            )
        except Exception as e:
            swallowed("correlation.statistical_discovery.aligned_pair", e, logger)
            return [], []
        by: Dict[str, Dict[Any, float]] = {a.upper(): {}, b.upper(): {}}
        for r in rows or []:
            try:
                t = str(r["ticker"]).upper()
                ts = r["bucket_time"]
                if isinstance(ts, str):
                    ts = datetime.fromisoformat(ts.replace("Z", "+00:00"))
                if instrument_closed_at(t, ts):
                    continue
                by.setdefault(t, {})[ts] = float(r["close"])
            except (TypeError, ValueError, KeyError) as e:
                swallowed("correlation.statistical_discovery.aligned_pair_row", e, logger)
        shared = sorted(set(by[a.upper()]) & set(by[b.upper()]))[-limit:]
        return [by[a.upper()][t] for t in shared], [by[b.upper()][t] for t in shared]

    # ── 3. SIGNIFICANCE THRESHOLD RETRIEVAL (§4.4) ─────────────────────────────

    async def get_calibrated_thresholds(self) -> Dict[str, float]:
        """Retrieves dynamically calibrated significance thresholds from Redis or defaults."""
        defaults = {
            "min_correlation_coef": 0.65,
            "max_p_value": 0.05,
            "min_granger_f_stat": 3.84,
            "min_hawkes_branching_ratio": 0.25,
            "min_cointegration_p_value": 0.05,
        }
        if self.redis:
            try:
                raw = await self.redis.raw.get("sentinel:calibration:correlation_thresholds")
                if raw:
                    cached = json.loads(raw if isinstance(raw, str) else raw.decode("utf-8"))
                    for k, v in defaults.items():
                        defaults[k] = float(cached.get(k, v))
            except Exception as e:
                logger.debug(f"Redis calibration threshold fetch fallback: {e}")
        return defaults

    # ── 4. PAIRWISE STATISTICAL DISCOVERY (§4.2) ───────────────────────────────

    async def discover_pairwise_correlations(self) -> List[Dict[str, Any]]:
        """
        Computes Pearson, Spearman, Granger Causality, and Cointegration across candidate pairs.
        Emits governed graph proposals for statistically significant discoveries.
        """
        pairs = await self.build_candidate_pairs()
        thresholds = await self.get_calibrated_thresholds()
        publish_granger = correlation_switches.on(correlation_switches.PUBLISH_GRANGER)
        discoveries: List[Dict[str, Any]] = []
        # Parallel to `discoveries` by index; holds the context needed to emit an
        # edge once family-wide FDR control has been applied.
        pending: List[Dict[str, Any]] = []

        for ticker_a, ticker_b in pairs:
            try:
                # Aligned on the buckets both traded. The last 120 bars of each,
                # paired by position, compared different hours whenever either
                # name had a gap -- which every thinly traded name does.
                # A monthly release has no five-minute bars to share: its last 120 values were set against ten hours of prices. Nothing
                # ever wrote those values, so no link came of it.
                if ticker_a.startswith("MACRO:") or ticker_b.startswith("MACRO:"):
                    continue
                prices_a, prices_b = await self.fetch_aligned_pair(ticker_a, ticker_b, limit=120)
                min_len = len(prices_a)
                if min_len < 20:
                    continue

                run_granger = correlation_switches.on(correlation_switches.PUBLISH_GRANGER)

                def _score_pair(pa: List[float], pb: List[float]):
                    x = np.array(pa, dtype=np.float64)
                    y = np.array(pb, dtype=np.float64)

                    ret_x = np.diff(x) / (x[:-1] + 1e-8)
                    ret_y = np.diff(y) / (y[:-1] + 1e-8)

                    if len(ret_x) < 15 or np.std(ret_x) < 1e-6 or np.std(ret_y) < 1e-6:
                        return None

                    # 1. Pearson Correlation (two-sided: normal, or Student-t on df = n - 2 with the switch)
                    r_p = float(np.corrcoef(ret_x, ret_y)[0, 1])
                    if not math.isfinite(r_p):
                        return None
                    n = len(ret_x)
                    df = n - 2
                    t_stat = r_p * math.sqrt(df / max(1e-6, 1.0 - r_p ** 2)) if abs(r_p) < 0.9999 else 999.0
                    if switches.set_on(switches.LINK_TEST_STUDENT_T):
                        from scipy.stats import t as _student_t
                        p_p = float(2.0 * _student_t.sf(abs(t_stat), df))
                    else:
                        p_p = 2.0 * (1.0 - 0.5 * (1.0 + math.erf(abs(t_stat) / math.sqrt(2.0))))

                    # 2. Granger Causality (A -> B and B -> A) — skip dead compute when disabled
                    if run_granger:
                        x_list = list(x)
                        y_list = list(y)
                        ab = quant_calc.granger_causality(x_list, y_list, max_lag=3)
                        ba = quant_calc.granger_causality(y_list, x_list, max_lag=3)
                    else:
                        ab = {"x_granger_causes_y": False}
                        ba = {"x_granger_causes_y": False}
                    return r_p, p_p, ab, ba

                scored = await asyncio.to_thread(_score_pair, prices_a, prices_b)
                if scored is None:
                    continue
                r_pearson, p_pearson, gc_ab, gc_ba = scored

                discovery = {
                    "pair": f"{ticker_a}:{ticker_b}",
                    "ticker_a": ticker_a,
                    "ticker_b": ticker_b,
                    "pearson_r": round(r_pearson, 4),
                    "pearson_p": round(p_pearson, 4),
                    "granger_a_causes_b": gc_ab.get("x_granger_causes_y", False),
                    "granger_b_causes_a": gc_ba.get("x_granger_causes_y", False),
                }
                discoveries.append(discovery)

                # Defer emission until the whole family of tests is known, so
                # false-discovery-rate control can be applied across the sweep.
                pending.append({
                    "ticker_a": ticker_a,
                    "ticker_b": ticker_b,
                    "r_pearson": r_pearson,
                    "p_pearson": p_pearson,
                    "gc_ab": gc_ab,
                    "gc_ba": gc_ba,
                    "min_len": min_len,
                })

            except Exception as e:
                logger.debug(f"Pairwise statistical discovery error for {ticker_a}:{ticker_b}: {e}")

        # ── FALSE DISCOVERY RATE CONTROL (§4.2) ────────────────────────────────
        # Each scheduled sweep runs |pairs| x N tests. Screening each one at a raw
        # alpha would promote roughly alpha * family_size spurious edges into the
        # graph every cycle. BH bounds the expected false-discovery proportion
        # among the edges actually emitted.
        alpha = float(thresholds.get("max_p_value", 0.05))

        pearson_bh = quant_calc.benjamini_hochberg(
            [rec["p_pearson"] for rec in pending], alpha=alpha
        )
        # Both Granger directions form one family — they are the same test applied
        # across the sweep, so their multiplicity is shared.
        granger_ps: List[float] = []
        for rec in pending:
            granger_ps.append(_granger_p(rec["gc_ab"]))
            granger_ps.append(_granger_p(rec["gc_ba"]))
        granger_bh = quant_calc.benjamini_hochberg(granger_ps, alpha=alpha)

        logger.info(
            "FDR control (alpha=%.3f): Pearson %d/%d significant (q<=%.4f), "
            "Granger %d/%d significant (q<=%.4f).",
            alpha,
            pearson_bh["num_rejected"], len(pending), pearson_bh["threshold"],
            granger_bh["num_rejected"], len(granger_ps), granger_bh["threshold"],
        )

        # The regime these estimates were learned under, resolved once per
        # batch and stamped on every edge.
        #
        # The gap this closes: the shared regime resolves and Kelly partitions
        # on it, and nothing else does. Volatility, correlation and payoff
        # statistics are computed over fixed windows with no notion of whether
        # the window spans a break -- so a correlation learned under an inverted
        # curve is indistinguishable from one learned under steepening, and
        # anything that reads the graph applies both as though they were the
        # same evidence.
        #
        # Stamping is deliberately the first step rather than partitioning.
        # Partitioning needs enough history in each regime to be worth having,
        # and there is none until the label is recorded. `unknown` is written
        # rather than omitted, so an edge learned before the macro brief existed
        # is identifiable as unlabelled rather than silently assumed current.
        learned_regime = await current_regime(self.redis)

        for i, rec in enumerate(pending):
            ticker_a, ticker_b = rec["ticker_a"], rec["ticker_b"]
            r_pearson, p_pearson = rec["r_pearson"], rec["p_pearson"]
            gc_ab, gc_ba, min_len = rec["gc_ab"], rec["gc_ba"], rec["min_len"]

            pearson_significant = pearson_bh["rejected"][i]
            pearson_q = pearson_bh["adjusted"][i]
            gc_ab_significant = granger_bh["rejected"][2 * i]
            gc_ab_q = granger_bh["adjusted"][2 * i]
            gc_ba_significant = granger_bh["rejected"][2 * i + 1]
            gc_ba_q = granger_bh["adjusted"][2 * i + 1]

            # Annotate the returned discovery record with the correction outcome.
            discoveries[i]["pearson_q_value"] = pearson_q
            discoveries[i]["pearson_significant_fdr"] = bool(pearson_significant)
            discoveries[i]["granger_ab_q_value"] = gc_ab_q
            discoveries[i]["granger_ba_q_value"] = gc_ba_q
            discoveries[i]["correction_method"] = "benjamini_hochberg"

            try:
                # ── GOVERNED GRAPH PROPOSAL EMISSION (§4.2, §5.2) ─────────────
                if self.producer:
                    label_a = "MacroFactor" if ticker_a.startswith("MACRO:") else "Company"
                    label_b = "MacroFactor" if ticker_b.startswith("MACRO:") else "Company"

                    # A. Statistical Correlation Edge
                    #
                    # Not published between a stock and a broad-market index (IONQ-SPY, MU-QQQ, ES=F-SPY at r of 0.7 to 0.98 on 12 Nov): that
                    # is the market factor, which says nothing about the company. Counted; the Granger lead-lag edge below is unaffected.
                    beta_link = is_market_beta_pair(ticker_a, ticker_b)
                    if beta_link and abs(r_pearson) >= thresholds["min_correlation_coef"] and pearson_significant:
                        dropped("correlation.statistical_discovery.market_beta_link", "correlation with a broad-market index is the market factor, not a link",
                                logger, detail=f"{ticker_a} {ticker_b}")
                    if abs(r_pearson) >= thresholds["min_correlation_coef"] and pearson_significant and not beta_link:
                        rel_type = "STATISTICALLY_CORRELATED_WITH"
                        published = await self._gate_edge(
                            EdgeSurvivalTracker.edge_id(ticker_a, ticker_b, "pearson"),
                            Topics.ONTOLOGY_PROPOSALS,
                            {
                                "entity_id": ticker_a,
                                "action": "LINK_ENTITY",
                                "data": {
                                    "target_id": ticker_b,
                                    "source_label": label_a,
                                    "target_label": label_b,
                                    "relation_type": rel_type,
                                    "weight": round(abs(r_pearson), 4),
                                    "confidence": round(max(0.5, 1.0 - p_pearson), 4),
                                    "properties": {
                                        "coefficient": round(r_pearson, 4),
                                        "p_value": round(p_pearson, 4),
                                        "q_value": pearson_q,
                                        "correction": "benjamini_hochberg",
                                        "method": "pearson",
                                        "window": f"{min_len}_bars",
                                        # Which curve regime this estimate
                                        # was learned under.
                                        "regime": learned_regime,
                                    }
                                }
                            },
                            key=ticker_a,
                        )
                        logger.info(f"📊 Statistical Correlation Link: {ticker_a} <-> {ticker_b} (r={r_pearson:.3f}, p={p_pearson:.4f})")

                        # Register for out-of-sample re-test. Survival rate is
                        # the only measure that distinguishes a discovery engine
                        # from a discovery generator, and it needs the statistic
                        # recorded at the moment the edge was believed.
                        await self.survival.register(EdgeRegistration(
                            edge_id=EdgeSurvivalTracker.edge_id(ticker_a, ticker_b, "pearson"),
                            source=ticker_a, target=ticker_b,
                            relation=rel_type, method="pearson",
                            coefficient=round(r_pearson, 4),
                            p_value=round(p_pearson, 6),
                            q_value=pearson_q,
                            window_bars=min_len,
                        ))
                        
                        # Cache active correlation IDs in Redis for event enrichment linking (§8.2)
                        if self.redis and published:
                            try:
                                corr_id = f"corr:stat:{ticker_a}:{ticker_b}"
                                await self.redis.raw.sadd(f"sentinel:correlation:active_ids:{ticker_a}", corr_id)
                                await self.redis.raw.sadd(f"sentinel:correlation:active_ids:{ticker_b}", corr_id)
                                await self.redis.raw.expire(f"sentinel:correlation:active_ids:{ticker_a}", 86400)
                                await self.redis.raw.expire(f"sentinel:correlation:active_ids:{ticker_b}", 86400)
                            except Exception as re:
                                logger.debug(f"Failed to cache correlation ID in Redis: {re}")

                    # B. Directional Granger Causality Edge (A -> B)
                    #
                    # Neither direction is published since 24 Dec 2026 (correlation_switches.PUBLISH_GRANGER). On pairs with no lead the
                    # test passed 19% when both follow one market and 42% to 61% when one trades thinly, against a nominal 5%.
                    if gc_ab.get("x_granger_causes_y") and gc_ab_significant and publish_granger and await self.flags.is_enabled("granger_causality", ticker=ticker_a):
                        f_stat = float(gc_ab.get("f_statistic", 0.0))
                        p_val = _granger_p(gc_ab)
                        lag = int(gc_ab.get("optimal_lag", 1))
                        published = await self._gate_edge(
                            EdgeSurvivalTracker.edge_id(ticker_a, ticker_b, "granger"),
                            Topics.ONTOLOGY_PROPOSALS,
                            {
                                "entity_id": ticker_a,
                                "action": "LINK_ENTITY",
                                "data": {
                                    "target_id": ticker_b,
                                    "source_label": label_a,
                                    "target_label": label_b,
                                    "relation_type": "GRANGER_CAUSES",
                                    "weight": min(1.0, round(f_stat / 10.0, 4)),
                                    "confidence": round(max(0.5, 1.0 - p_val), 4),
                                    "properties": {
                                        "lag": lag,
                                        "f_stat": round(f_stat, 4),
                                        "p_value": round(p_val, 4),
                                        "q_value": gc_ab_q,
                                        "correction": "benjamini_hochberg",
                                        "regime": learned_regime,
                                    }
                                }
                            },
                            key=ticker_a,
                        )
                        logger.info(f"🎯 Granger Causality Link: {ticker_a} -[GRANGER_CAUSES (lag={lag})]-> {ticker_b}")
                        await self.survival.register(EdgeRegistration(
                            edge_id=EdgeSurvivalTracker.edge_id(ticker_a, ticker_b, "granger"),
                            source=ticker_a, target=ticker_b,
                            relation="GRANGER_CAUSES", method="granger",
                            coefficient=round(f_stat, 4), p_value=round(p_val, 6),
                            q_value=gc_ab_q, window_bars=min_len,
                        ))
                        
                        if self.redis and published:
                            try:
                                granger_id = f"granger:{ticker_a}:{ticker_b}:lag{lag}"
                                await self.redis.raw.sadd(f"sentinel:correlation:active_ids:{ticker_a}", granger_id)
                                await self.redis.raw.sadd(f"sentinel:correlation:active_ids:{ticker_b}", granger_id)
                                await self.redis.raw.expire(f"sentinel:correlation:active_ids:{ticker_a}", 86400)
                                await self.redis.raw.expire(f"sentinel:correlation:active_ids:{ticker_b}", 86400)
                            except Exception as re:
                                logger.debug(f"Failed to cache Granger ID in Redis: {re}")

                    # C. Directional Granger Causality Edge (B -> A)
                    if gc_ba.get("x_granger_causes_y") and gc_ba_significant and publish_granger and await self.flags.is_enabled("granger_causality", ticker=ticker_b):
                        f_stat = float(gc_ba.get("f_statistic", 0.0))
                        p_val = _granger_p(gc_ba)
                        lag = int(gc_ba.get("optimal_lag", 1))
                        published = await self._gate_edge(
                            EdgeSurvivalTracker.edge_id(ticker_b, ticker_a, "granger"),
                            Topics.ONTOLOGY_PROPOSALS,
                            {
                                "entity_id": ticker_b,
                                "action": "LINK_ENTITY",
                                "data": {
                                    "target_id": ticker_a,
                                    "source_label": label_b,
                                    "target_label": label_a,
                                    "relation_type": "GRANGER_CAUSES",
                                    "weight": min(1.0, round(f_stat / 10.0, 4)),
                                    "confidence": round(max(0.5, 1.0 - p_val), 4),
                                    "properties": {
                                        "lag": lag,
                                        "f_stat": round(f_stat, 4),
                                        "p_value": round(p_val, 4),
                                        "q_value": gc_ba_q,
                                        "correction": "benjamini_hochberg",
                                        "regime": learned_regime,
                                    }
                                }
                            },
                            key=ticker_b,
                        )
                        logger.info(f"🎯 Granger Causality Link: {ticker_b} -[GRANGER_CAUSES (lag={lag})]-> {ticker_a}")
                        await self.survival.register(EdgeRegistration(
                            edge_id=EdgeSurvivalTracker.edge_id(ticker_b, ticker_a, "granger"),
                            source=ticker_b, target=ticker_a,
                            relation="GRANGER_CAUSES", method="granger",
                            coefficient=round(f_stat, 4), p_value=round(p_val, 6),
                            q_value=gc_ba_q, window_bars=min_len,
                        ))

                        if self.redis and published:
                            try:
                                granger_id = f"granger:{ticker_b}:{ticker_a}:lag{lag}"
                                await self.redis.raw.sadd(f"sentinel:correlation:active_ids:{ticker_a}", granger_id)
                                await self.redis.raw.sadd(f"sentinel:correlation:active_ids:{ticker_b}", granger_id)
                                await self.redis.raw.expire(f"sentinel:correlation:active_ids:{ticker_a}", 86400)
                                await self.redis.raw.expire(f"sentinel:correlation:active_ids:{ticker_b}", 86400)
                            except Exception as re:
                                logger.debug(f"Failed to cache Granger ID in Redis: {re}")

            except Exception as e:
                logger.debug(f"Pairwise statistical discovery error for {ticker_a}:{ticker_b}: {e}")

        return discoveries

    # ── 4b. PARTIAL-CORRELATION NETWORK, NET OF THE MARKET ───────────────────
    #
    # Pairwise Pearson on raw returns mostly rediscovers the market factor, and
    # the pairwise path pairs separately-fetched series by position. This
    # estimates direct links on aligned hourly returns, net of SPY, conditioned
    # on every other name and the sector ETFs (shared.utils.partial_correlation).

    PARTIAL_LOOKBACK_DAYS = 60
    PARTIAL_MAX_NAMES = 80
    SECTOR_ETFS = ("XLK", "XLF", "XLE", "XLV", "XLI", "XLY", "XLP", "XLU", "XLB", "XLRE", "XLC")

    async def discover_partial_network(self) -> Dict[str, Any]:
        if not self.db or not self.producer:
            return {"skipped": "no db or producer"}
        pairs = await self.build_candidate_pairs()
        names: List[str] = []
        for a, b in pairs:
            for t in (a, b):
                t = str(t).upper()
                if t.startswith("MACRO:") or t in names:
                    continue
                names.append(t)
        universe = ["SPY", *self.SECTOR_ETFS] + [n for n in names if n != "SPY" and n not in self.SECTOR_ETFS]
        universe = universe[: self.PARTIAL_MAX_NAMES]
        try:
            rows = await self.db.query(
                """
                SELECT ticker, time_bucket('1 hour', time) AS bucket_time,
                       last(close, time) AS close
                FROM tradfi_bars
                WHERE ticker = ANY($1::text[]) AND close IS NOT NULL AND close > 0
                  AND time > NOW() - ($2 || ' days')::INTERVAL
                GROUP BY 1, 2
                """,
                universe, str(self.PARTIAL_LOOKBACK_DAYS),
            )
        except Exception as e:
            swallowed("correlation.partial_network.query", e, logger)
            return {"skipped": "query failed"}

        closes: Dict[str, Dict[Any, float]] = {}
        for r in rows or []:
            try:
                t = str(r["ticker"]).upper()
                ts = r["bucket_time"]
                if isinstance(ts, str):
                    ts = datetime.fromisoformat(ts.replace("Z", "+00:00"))
                if instrument_closed_at(t, ts):
                    continue
                closes.setdefault(t, {})[ts] = float(r["close"])
            except (TypeError, ValueError, KeyError) as e:
                swallowed("correlation.partial_network.row", e, logger)

        thresholds = await self.get_calibrated_thresholds()
        alpha = float(thresholds.get("max_p_value", 0.05))
        edges, stats = await asyncio.to_thread(
            partial_network, closes, "SPY", alpha, 0.15, set(self.SECTOR_ETFS),
        )
        regime = await current_regime(self.redis)
        for e in edges:
            await self.producer.send(
                Topics.ONTOLOGY_PROPOSALS,
                {
                    "entity_id": e.a,
                    "action": "LINK_ENTITY",
                    "data": {
                        "target_id": e.b,
                        "source_label": "Company",
                        "target_label": "Company",
                        "relation_type": "STATISTICALLY_CORRELATED_WITH",
                        "weight": round(abs(e.partial), 4),
                        "confidence": round(max(0.5, 1.0 - e.q_value), 4),
                        "properties": {
                            "coefficient": e.partial,
                            "residual_correlation": e.raw,
                            "p_value": e.p_value,
                            "q_value": e.q_value,
                            "correction": "benjamini_hochberg",
                            "method": "partial_correlation_ledoit_wolf",
                            "net_of": "SPY",
                            "conditioned_on": e.n_conditioned,
                            "window": f"{e.n_obs}_1h_bars",
                            "regime": regime,
                        },
                    },
                },
                key=e.a,
            )
        logger.info(
            "Partial-correlation network: %s names, %s aligned hours, %s pairs tested, %s direct links",
            stats.get("names"), stats.get("observations"), stats.get("tested"), stats.get("edges"),
        )
        return {**stats, "top": [(e.a, e.b, e.partial) for e in edges[:10]]}

    # ── 5. INTRA-TRADFI SECTOR HAWKES CONTAGION (§4.3) ─────────────────────────


    async def _gate_edge(self, edge_id: str, topic: Any, proposal: Dict[str, Any], key: str) -> bool:
        """Publish a discovered edge to the graph only once it has replicated.

        Only 43 of 553 re-tested edges (8%) held on the next window and 264
        reversed sign, so publishing at discovery mostly published noise. A new
        edge's proposal is held with its registration and sent when its re-test
        survives (retest_due_edges); an edge that already replicated is
        refreshed at once. True when sent now."""
        if await self.survival.is_replicated(edge_id):
            await self.producer.send(topic, stamp_replication(proposal, int(time.time() * 1000)), key=key)
            return True
        await self.survival.hold(edge_id, proposal, key)
        return False

    async def retest_due_edges(self, limit: int = 50) -> Dict[str, Any]:
        """Re-measures discovered edges once their out-of-sample window elapses.

        Edges were registered for survival tracking at discovery and never
        looked at again: register() was called, evaluate() and due_for_retest()
        had no callers anywhere. The whole point of registering an edge is to
        find out later whether it held, so without this the survival machinery
        recorded candidates and produced no verdicts -- and a correlation
        discovered once stayed in the graph as though it were still true.

        Re-measurement uses the same price series and the same statistic as
        discovery, on fresh bars. An edge whose data has gone missing is left
        pending rather than failed: absence of evidence is not a dead edge.
        """
        try:
            due = await self.survival.due_for_retest(limit=limit)
        except Exception as e:
            logger.warning(f"Could not list edges due for retest: {e}")
            return {"retested": 0, "survived": 0, "failed": 0}

        retested = survived = failed = skipped = 0
        for reg in due:
            try:
                # Aligned on shared buckets as discovery reads them, and judged
                # on the statistic that found the edge: a Granger edge was being
                # re-tested as a Pearson correlation, a different claim.
                series_a, series_b = await self.fetch_aligned_pair(reg.source, reg.target)
                if len(series_a) < 30 or len(series_b) < 30:
                    skipped += 1
                    continue

                coefficient, p_value = retest_statistic(reg.method, series_a, series_b)
                if coefficient is None:
                    skipped += 1
                    continue

                verdict = await self.survival.evaluate(
                    edge_id=reg.edge_id,
                    coefficient=coefficient,
                    p_value=p_value,
                )
                if verdict is None:
                    skipped += 1
                    continue
                retested += 1
                held = await self.survival.release(reg.edge_id)
                if getattr(verdict, "survived", False):
                    survived += 1
                    if held and self.producer:
                        if reg.method == "pearson" and is_market_beta_pair(reg.source, reg.target):
                            # Held before the beta-link skip existed, or by a path that never checked: released at the hourly retest it
                            # published QQQ-VXX, SPY-TSLA and others (7 on 12 Nov). The Granger lead-lag edge is not affected.
                            dropped("correlation.statistical_discovery.market_beta_link", "held correlation with a broad-market index is the "
                                    "market factor, not a link", logger, detail=f"{reg.source} {reg.target} (released at retest)")
                        elif reg.method == "granger" and not correlation_switches.on(correlation_switches.PUBLISH_GRANGER):
                            dropped("correlation.statistical_discovery.granger_off", "held Granger link was not published: the re-test passes "
                                    "pairs with no lead", logger, detail=f"{reg.source} {reg.target}")
                        else:
                            await self.producer.send(Topics.ONTOLOGY_PROPOSALS, stamp_replication(held["proposal"], int(time.time() * 1000)), key=held.get("key"))
                else:
                    failed += 1
            except Exception as e:
                logger.debug(f"Retest failed for {reg.edge_id}: {e}")
                skipped += 1

        if retested:
            logger.info(
                "🔬 Edge survival: retested %s, survived %s, failed %s (%s skipped for want of data)",
                retested, survived, failed, skipped,
            )
        return {"retested": retested, "survived": survived, "failed": failed, "skipped": skipped}

    async def discover_sector_hawkes_contagion(self) -> Dict[str, Any]:
        """
        Gathers sector price movement / anomaly timestamps across the 11 GICS sectors,
        fits the IntraTradFiHawkesCorrelator, and writes HAWKES_EXCITES graph edges.
        """
        # Off since 24 Dec 2026: with bars 300 s apart and a decay fitted from 0.1 per second, a move one bar earlier has no weight, so
        # the fit found none of 12 planted leads. Its summary key expires, and its readers already accept that it is missing.
        if not correlation_switches.on(correlation_switches.PUBLISH_SECTOR_HAWKES):
            return {"fit_summary": {}, "significant_excitations": []}
        if not await self.flags.is_enabled("hawkes_contagion"):
            logger.info("Hawkes contagion discovery disabled via feature flag.")
            return {"fit_summary": {}, "significant_excitations": []}

        sector_event_streams: Dict[str, List[float]] = {s: [] for s in GICS_SECTORS}

        # Gather sector ETF price volatility timestamps
        for sector, etf in SECTOR_ETF_MAP.items():
            # At each bar's own time: counted back from now, a sector with a missing bar had its earlier moves placed too late.
            bars = [(t, close) for t, close in await self.fetch_timed_series(etf, limit=60) if t is not None]
            closes = [close for _, close in bars]
            if len(closes) >= 5:
                returns = np.diff(closes) / (np.array(closes[:-1]) + 1e-8)
                std_ret = np.std(returns) if len(returns) > 0 else 0.01
                # Mark high-volatility prints as point-process arrival events
                for idx, ret in enumerate(returns):
                    if abs(ret) >= 1.5 * max(1e-4, std_ret):
                        sector_event_streams[sector].append(bars[idx + 1][0].timestamp())

        # Ensure sorted timestamps and normalize relative to t0
        all_timestamps = [ts for s in sector_event_streams.values() for ts in s]
        if not all_timestamps:
            return {"fit_summary": {}, "significant_excitations": []}

        t0 = min(all_timestamps)
        duration = max(1.0, max(all_timestamps) - t0)
        normalized_streams = {
            s: sorted([ts - t0 for ts in timestamps])
            for s, timestamps in sector_event_streams.items()
        }

        # Fit IntraTradFiHawkesCorrelator
        try:
            # Off the event loop: the fit is CPU-bound and stalled the consumer while it ran.
            fit_result = await asyncio.to_thread(self.sector_hawkes.fit, normalized_streams, T=duration)
            thresholds = await self.get_calibrated_thresholds()
            min_ratio = thresholds["min_hawkes_branching_ratio"]

            # Discover significant cross-sector excitations
            significant_excitations = []
            for src_sector in GICS_SECTORS:
                for tgt_sector in GICS_SECTORS:
                    if src_sector == tgt_sector:
                        continue
                    ratio = self.sector_hawkes.get_branching_ratio(src_sector, tgt_sector)
                    if ratio >= min_ratio:
                        significant_excitations.append({
                            "source_sector": src_sector,
                            "target_sector": tgt_sector,
                            "branching_ratio": round(ratio, 4),
                        })

                        # Emit Governed HAWKES_EXCITES Proposal (§4.3)
                        if self.producer:
                            half_life = math.log(2.0) / max(1e-4, self.sector_hawkes.mle.beta)
                            await self.producer.send(
                                Topics.ONTOLOGY_PROPOSALS,
                                {
                                    "entity_id": src_sector.upper(),
                                    "action": "LINK_ENTITY",
                                    "data": {
                                        "target_id": tgt_sector.upper(),
                                        "source_label": "Sector",
                                        "target_label": "Sector",
                                        "relation_type": "HAWKES_EXCITES",
                                        "weight": round(min(1.0, ratio), 4),
                                        "confidence": round(min(1.0, ratio), 4),
                                        "properties": {
                                            "branching_ratio": round(ratio, 4),
                                            "half_life": round(half_life, 2),
                                            "scope": "sector_contagion",
                                        }
                                    }
                                },
                                key=src_sector.upper(),
                            )
                            logger.info(f"⚡ Intra-TradFi Hawkes Contagion: ({src_sector}) -[HAWKES_EXCITES (η={ratio:.2f})]-> ({tgt_sector})")

            return {
                "fit_summary": fit_result,
                "significant_excitations": significant_excitations,
                "excitation_summary": self.sector_hawkes.generate_sector_excitation_summary(),
            }
        except Exception as e:
            logger.warning(f"Sector Hawkes fitting failed: {e}")
            return {}

    # ── 6. THRESHOLD CALIBRATION EXECUTION (§4.4) ──────────────────────────────

    async def run_threshold_calibration(self) -> Dict[str, Any]:
        """Runs the ThresholdCalibrationHarness and updates Redis significance configuration."""
        try:
            return await self.calibrator.calibrate_optimal_thresholds()
        except Exception as e:
            logger.error(f"Threshold calibration execution error: {e}")
            return {}
