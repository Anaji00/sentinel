"""
services/agents/grader.py

Grades trade ideas and signal-board snapshots once their horizon has closed,
against daily closes, net of SPY (shared/utils/track_record.py). Idempotent:
a row is graded once, when the close it needs exists.
"""
from __future__ import annotations

import asyncio
import json
import logging
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple

from services.agents import rule_trial_job, trial_job
from shared.utils import forecast_skill as fs
from shared.utils import paper_ledger as pl
from shared.utils import producer_grades as pg
from shared.utils import score_calibration as scal
from shared.utils import switches
from shared.utils.signal_store import PRODUCER_GRADES_KEY
from shared.utils import track_record as tr
from shared.utils.quiet_failures import swallowed

logger = logging.getLogger("agent.grader")

INTERVAL_SEC = 30 * 60
FIRST_RUN_DELAY_SEC = 120
HORIZON_DAYS = {"daily": 1, "weekly": 5, "monthly": 21}

_RECS_SQL = """
    SELECT day, horizon, ticker, direction, entry_price, spy_entry_price FROM recommendation_log
    WHERE graded_at IS NULL AND entry_price > 0 AND day < CURRENT_DATE
"""
_MATRIX_SQL = """
    SELECT day, ticker, net, price, spy_price, graded_1d_at, graded_5d_at FROM signal_matrix_log
    WHERE (graded_1d_at IS NULL OR graded_5d_at IS NULL) AND price > 0 AND day < CURRENT_DATE
"""
_CLOSES_SQL = """
    SELECT ticker, day, close FROM daily_bars
    WHERE ticker = ANY($1::text[]) AND day >= $2::date ORDER BY ticker, day
"""
_GRADE_REC_SQL = """
    UPDATE recommendation_log SET graded_at = NOW(), exit_day = $5::date, exit_price = $6, ret = $7,
        spy_ret = $8, excess = $9, signed_excess = $10, hit = $11
    WHERE day = $1::date AND horizon = $2 AND ticker = $3 AND direction = $4
"""
# Paper ledger (shared/utils/paper_ledger.py).
# The ledger trades ideas from the first one the current screen passed: the
# 05:00 UTC batch on 8 Oct predates it (leveraged ETFs and sub-$10 names).
LEDGER_START = "2026-10-08 06:00+00"
_IDEAS_SQL = f"""
    SELECT day, horizon, ticker, direction, created_at, model, stop_price FROM recommendation_log
    WHERE day >= CURRENT_DATE - 30 AND entry_price > 0 AND created_at >= '{LEDGER_START}'::timestamptz
    ORDER BY created_at
"""
_LIVE_TRADES_SQL = """
    SELECT idea_day, horizon, ticker, direction, idea_at, stop_price, notional_usd, status, exit_day
    FROM paper_trades WHERE idea_day >= CURRENT_DATE - 60
"""
_NEW_TRADE_SQL = """
    INSERT INTO paper_trades (idea_day, horizon, ticker, direction, idea_at, model, stop_price, notional_usd)
    VALUES ($1::date, $2, $3, $4, $5, $6, $7, $8) ON CONFLICT DO NOTHING
"""
_BARS_SQL = """
    SELECT ticker, day, open, high, low, close, volume FROM daily_bars
    WHERE ticker = ANY($1::text[]) AND day >= $2::date ORDER BY ticker, day
"""
_FILL_SQL = """
    UPDATE paper_trades SET status = $5, entry_day = $6::date, entry_price = $7, spy_entry = $8, cost_bps = $9,
        adv_usd = $10, exit_day = $11::date, exit_price = $12, spy_exit = $13, exit_reason = $14,
        gross_excess = $15, net_excess = $16, pnl_usd = $17, scale = $18, pnl_scaled_usd = $19
    WHERE idea_day = $1::date AND horizon = $2 AND ticker = $3 AND direction = $4
"""
_GRADE_1D_SQL = "UPDATE signal_matrix_log SET excess_1d = $3, graded_1d_at = NOW() WHERE day = $1::date AND ticker = $2"
_GRADE_5D_SQL = "UPDATE signal_matrix_log SET excess_5d = $3, graded_5d_at = NOW() WHERE day = $1::date AND ticker = $2"


def _ts(x: Any) -> Any:
    """shared.db hands timestamps back as ISO text; asyncpg wants datetimes back."""
    return datetime.fromisoformat(x.replace("Z", "+00:00")) if isinstance(x, str) else x


def _prior_close(days: List[date], closes: List[float], d: date) -> Optional[float]:
    """The last close strictly before d: the market's level when an idea dated d was given."""
    import bisect
    i = bisect.bisect_left(days, d) - 1
    return closes[i] if i >= 0 else None


# Producer grading (shared/utils/producer_grades.py): daily, over 90 days.
_OPTION_IDEAS_SQL = """
    SELECT day, horizon, ticker, direction, option_idea FROM recommendation_log
    WHERE option_idea IS NOT NULL AND option_graded_at IS NULL
      AND (option_idea->>'expiry')::date < CURRENT_DATE
"""
# The stock's close on expiry day, or the last before it (a holiday).
_CLOSE_ON_SQL = """
    SELECT close FROM daily_bars WHERE ticker = $1 AND day <= $2::date AND day > $2::date - 7
    ORDER BY day DESC LIMIT 1
"""
_GRADE_OPTION_SQL = """
    UPDATE recommendation_log SET option_pnl = $5, option_return_on_risk = $6, option_graded_at = NOW()
    WHERE day = $1 AND horizon = $2 AND ticker = $3 AND direction = $4
"""
# The daily producer, excess and beta passes count as work: without them a day that graded only agent calls logged nothing, so a working pass looked stuck (G1, 27 Nov).
_LOGGED_COUNTS = ("ideas", "snapshots", "paper_opened", "paper_filled", "paper_closed", "producer_groups", "excess_graded", "beta_graded", "after_call_graded", "call_horizons_graded",
                  "calibrated_producers")


def worth_logging(out: Dict[str, Any]) -> bool:
    return any(out.get(k) for k in _LOGGED_COUNTS)


PRODUCER_WINDOW_DAYS = 90
PRODUCER_INTERVAL_SEC = 24 * 3600
CALIBRATION_WINDOW_DAYS = 45
SPY_SCALE_LOOKBACK_DAYS = 400      # calendar days before the earliest idea
# Each stock event's score against its stock's next session: the absolute move
# over its own mean absolute move of the 20 sessions before (1.0 = ordinary).
# Each event's next session comes from the price table's index, once per ticker and day, and the averages are built only for those
# tickers. It searched an unindexed list of every price once per event and ran past the 60-second limit (29 Nov 2026).
_CALIBRATION_SQL = f"""
    WITH ev AS (
        SELECT type, source, anomaly_score AS s, upper(financial_data->>'ticker') AS t,
               (occurred_at AT TIME ZONE 'America/New_York')::date AS d
        FROM events
        WHERE occurred_at > NOW() - INTERVAL '{CALIBRATION_WINDOW_DAYS} days'
          AND type IN ('equity_block', 'market_anomaly', 'options_flow', 'insider_trade', 'price_anomaly',
                       'filing', 'earnings_report')
          AND financial_data ? 'ticker' AND anomaly_score IS NOT NULL
    ),
    days AS (SELECT DISTINCT t, d FROM ev),
    nxt AS MATERIALIZED (
        SELECT days.t, days.d, n.day AS next_day FROM days CROSS JOIN LATERAL (
            SELECT day FROM daily_bars WHERE ticker = days.t AND day > days.d AND close > 0 ORDER BY day LIMIT 1) n
    ),
    b0 AS (
        SELECT ticker, day, abs(ln(close / lag(close) OVER (PARTITION BY ticker ORDER BY day))) AS ar
        FROM daily_bars WHERE day > CURRENT_DATE - {CALIBRATION_WINDOW_DAYS + 45} AND close > 0
          AND ticker IN (SELECT t FROM days)
    ),
    b AS (
        SELECT ticker, day, ar,
               avg(ar) OVER (PARTITION BY ticker ORDER BY day ROWS BETWEEN 21 PRECEDING AND 2 PRECEDING) AS base
        FROM b0
    )
    SELECT ev.type, ev.source, ev.s, b.ar / b.base AS ratio
    FROM ev
    JOIN nxt ON nxt.t = ev.t AND nxt.d = ev.d
    JOIN b ON b.ticker = nxt.t AND b.day = nxt.next_day
    WHERE b.base > 0
"""
# With CALIBRATE_RAW_SCORES: the detectors' score before the calibration's own cap, so a capped producer can earn its way back.
_RAW_SCORE_SQL = r"""CASE WHEN (anomaly_breakdown->>'composite_score') ~ '^-?[0-9]+(\.[0-9]+)?([eE][+-]?[0-9]+)?$'
                    THEN (anomaly_breakdown->>'composite_score')::double precision ELSE anomaly_score END AS s"""
_TICKER_RE = "^[A-Z]{1,5}([.][A-Z])?$"
_CORR_SQL = f"""
    SELECT rule_name, primary_entity_id AS ticker, min(detected_at) AS at FROM correlations
    WHERE detected_at > NOW() - INTERVAL '{PRODUCER_WINDOW_DAYS} days' AND primary_entity_id ~ '{_TICKER_RE}'
      AND rule_id IS DISTINCT FROM 'USER_SCENARIO_REQUEST'
    GROUP BY 1, 2, date(detected_at)
"""


def calibration_sql() -> str:
    """The calibration query, on the raw score when CALIBRATE_RAW_SCORES is on."""
    return _CALIBRATION_SQL.replace("anomaly_score AS s", _RAW_SCORE_SQL, 1) if switches.set_on(switches.CALIBRATE_RAW_SCORES) else _CALIBRATION_SQL


def corr_sql() -> str:
    """The alerts to grade, each under the name its rule is graded by."""
    return _CORR_SQL.replace("SELECT rule_name,", f"SELECT {pg.graded_name_sql()} AS rule_name,", 1)


# The naive baseline: a stock with a headline that day and no alert naming it,
# first headline of the day. Drawn from the stocks alerts name, so each alert
# can be set against its own stock's headline days (paired_lift_table); a
# random 3,000 across all stocks left most alert stocks with none.
_HEADLINE_ONLY_SQL = f"""
    SELECT ticker, at FROM (
        SELECT u.sym AS ticker, min(n.created_at) AS at
        FROM stock_news n CROSS JOIN LATERAL unnest(n.symbols) AS u(sym)
        WHERE n.created_at > NOW() - INTERVAL '{PRODUCER_WINDOW_DAYS} days' AND cardinality(n.symbols) <= 2
          AND u.sym ~ '{_TICKER_RE}'
          AND u.sym IN (SELECT DISTINCT primary_entity_id FROM correlations
                        WHERE detected_at > NOW() - INTERVAL '{PRODUCER_WINDOW_DAYS} days')
          AND NOT EXISTS (SELECT 1 FROM correlations c WHERE c.primary_entity_id = u.sym
                          AND date(c.detected_at) = date(n.created_at))
        GROUP BY u.sym, date(n.created_at)
    ) x ORDER BY random() LIMIT 20000
"""
# Scenarios carry no entity of their own; the correlation that produced one does.
_SCEN_SQL = f"""
    SELECT s.status, c.primary_entity_id AS ticker, s.created_at AS at, coalesce(s.initial_state->>'origin', '') AS origin
    FROM scenarios s JOIN correlations c ON c.correlation_id::text = s.correlation_id::text
    WHERE s.created_at > NOW() - INTERVAL '{PRODUCER_WINDOW_DAYS} days' AND c.primary_entity_id ~ '{_TICKER_RE}'
"""
_CALLS_SQL = f"""
    SELECT agent_name, ticker, direction, horizon_hours, occurred_at AS at FROM agent_predictions
    WHERE occurred_at > NOW() - INTERVAL '{PRODUCER_WINDOW_DAYS} days' AND ticker IS NOT NULL
      AND direction IN ('long', 'short', 'up', 'down', 'bullish', 'bearish')
"""
_CLAIMS_SQL = f"""
    SELECT coalesce(agent_name, 'unnamed') AS agent_name, predicted_target, occurred_at, outcome_correct FROM agent_predictions
    WHERE occurred_at > NOW() - INTERVAL '{PRODUCER_WINDOW_DAYS} days' AND ticker IS NULL
      AND resolved_at IS NOT NULL AND predicted_target IS NOT NULL AND predicted_target NOT IN ('', 'unknown')
    LIMIT 2000
"""
_PLACEBO_SQL = """
    SELECT 1 FROM events WHERE occurred_at > $2 AND occurred_at <= $2 + INTERVAL '24 hours'
      AND (upper(primary_entity_id) = upper($1) OR upper(primary_entity_name) = upper($1)) LIMIT 1
"""
_UP = {"long", "up", "bullish"}
# Resolved directional calls, for each agent's skill against chance (forecast_skill).
_RESOLVED_CALLS_SQL = f"""
    SELECT agent_name, direction, outcome_correct, confidence FROM agent_predictions
    WHERE resolved_at IS NOT NULL AND occurred_at > NOW() - INTERVAL '{PRODUCER_WINDOW_DAYS} days'
      AND outcome_correct IS NOT NULL AND lower(direction) IN ('long', 'up', 'bullish', 'short', 'down', 'bearish')
"""
HEADLINE_DAYS = "(headline days, no alert)"     # the reference row in family_follow_*


class Grader:
    def __init__(self, db: Any, redis: Any = None, store_rule_results: bool = True):
        self.db = db
        self.raw = getattr(redis, "raw", redis)
        self.store_rule_results = store_rule_results       # False: judge model-written rules without recording it (scripts/rule_judging_positions.py)
        self._producers_at = 0.0
        self._excess_at = 0.0
        self._cal_at = 0.0

    async def run(self) -> None:
        await asyncio.sleep(FIRST_RUN_DELAY_SEC)
        while True:
            try:
                out = await self.run_once()
                if worth_logging(out):
                    logger.info("Graded: %s", out)
            except Exception as exc:
                logger.error("Grading failed: %s", exc, exc_info=True)
            await asyncio.sleep(INTERVAL_SEC)

    async def _closes(self, tickers: List[str], since: date) -> Dict[str, Tuple[List[date], List[float]]]:
        out: Dict[str, Tuple[List[date], List[float]]] = defaultdict(lambda: ([], []))
        for r in await self.db.query(_CLOSES_SQL, sorted(set(tickers) | {"SPY"}), since) or []:
            d, c = out[str(r["ticker"]).upper()]
            d.append(r["day"])
            c.append(float(r["close"]))
        return out

    async def run_once(self) -> Dict[str, int]:
        out = await self._grade()
        try:
            out["options"] = await self._grade_options()
        except Exception as exc:
            logger.error("Option grading failed: %s", exc, exc_info=True)
        try:
            out.update(await self.ledger())
        except Exception as exc:
            logger.error("Paper ledger failed: %s", exc, exc_info=True)
        import time as _t
        if self.raw is not None:
            if _t.time() - self._producers_at > PRODUCER_INTERVAL_SEC:
                try:
                    grades = await self.producers()
                    await self.raw.set(PRODUCER_GRADES_KEY, json.dumps(grades, default=str))
                    self._producers_at = _t.time()
                    out["producer_groups"] = len(grades.get("correlations", []))
                except Exception as exc:
                    logger.error("Producer grading failed: %s", exc, exc_info=True)
                else:
                    try:
                        out["trials_decided"] = await trial_job.store_results(self.db, grades["trial_readings"], datetime.now(timezone.utc))
                    except Exception as exc:
                        swallowed("agents.grader.trial_results", exc, logger)
            if _t.time() - self._excess_at > PRODUCER_INTERVAL_SEC:
                try:
                    from services.agents.excess_grading import grade_after_call_pending, grade_beta_pending, grade_pending
                    out["excess_graded"] = (await grade_pending(self.db)).get("graded", 0)
                    out["beta_graded"] = (await grade_beta_pending(self.db)).get("graded", 0)
                    out["after_call_graded"] = (await grade_after_call_pending(self.db)).get("graded", 0)
                    from services.agents.call_horizons_job import grade_horizons_pending
                    out["call_horizons_graded"] = (await grade_horizons_pending(self.db)).get("graded", 0)
                    self._excess_at = _t.time()
                except Exception as exc:
                    logger.error("Excess-return grading failed: %s", exc, exc_info=True)
            if _t.time() - self._cal_at > PRODUCER_INTERVAL_SEC:
                try:
                    models = await self.anomaly_calibration()
                    await self.raw.set(scal.ANOMALY_CALIBRATION_KEY, json.dumps(models, default=str))
                    self._cal_at = _t.time()
                    out["calibrated_producers"] = len(models.get("producers", {}))
                except Exception as exc:
                    # Counted, with the type named: the 60 s database timeout has an empty message and left only "failed:" in the log.
                    swallowed("agents.grader.anomaly_calibration", exc, logger)
                    logger.error("Anomaly calibration failed: %s: %s", type(exc).__name__, exc, exc_info=True)
        return out

    async def _bars(self, tickers: List[str], since: date) -> Dict[str, Tuple[List[date], List[float], List[float]]]:
        out: Dict[str, Tuple[List[date], List[float], List[float]]] = defaultdict(lambda: ([], [], []))
        for b in await self.db.query(_BARS_SQL, sorted(set(tickers) | {"SPY"}), since) or []:
            d, o, c = out[str(b["ticker"]).upper()]
            d.append(b["day"])
            o.append(float(b["open"] or b["close"]))
            c.append(float(b["close"]))
        return out

    async def anomaly_calibration(self) -> Dict[str, Any]:
        """Each stock producer's anomaly score fitted to its next-session moves
        (shared/utils/score_calibration.py)."""
        samples: Dict[str, List[Tuple[float, float]]] = defaultdict(list)
        for r in await self.db.query(calibration_sql()) or []:
            samples[scal.producer_key(str(r["type"]), str(r["source"]))].append((float(r["s"]), float(r["ratio"])))
        producers = {k: m for k, v in samples.items() if (m := scal.fit(v)) is not None}
        return {"generated_at": datetime.now(timezone.utc).isoformat(), "window_days": CALIBRATION_WINDOW_DAYS,
                "big_move": scal.BIG_MOVE, "producers": producers}

    async def producers(self) -> Dict[str, Any]:
        """Correlation rules, scenarios and agent calls graded against prices."""
        corr = await self.db.query(corr_sql()) or []
        scen = await self.db.query(_SCEN_SQL) or []
        calls = await self.db.query(_CALLS_SQL) or []
        news_only = await self.db.query(_HEADLINE_ONLY_SQL) or []
        try:
            on_trial = await trial_job.price_alerts(self.db, _TICKER_RE)
        except Exception as exc:                 # the trials wait a day; the grades do not
            swallowed("agents.grader.trial_alerts", exc, logger)
            on_trial = []
        tickers = [str(r["ticker"]).upper() for r in list(corr) + list(scen) + list(calls) + list(news_only) + list(on_trial)]
        since = date.today() - timedelta(days=PRODUCER_WINDOW_DAYS + 120)
        # Model-written rules judged once (RULES_JUDGED_ONCE): their alerts can be older than the window.
        written = await rule_trial_job.load(self.db, self.raw, _TICKER_RE, self.store_rule_results) if switches.set_on(switches.RULES_JUDGED_ONCE) else None
        if written and written.alerts:
            tickers += [str(r["ticker"]).upper() for r in written.alerts]
            since = min(since, min(_ts(r["at"]) for r in written.alerts).date() - timedelta(days=120))
        bars = await self._bars(tickers, since)
        sd, so, sc = bars.get("SPY", ([], [], []))
        spy = {d: (o, c) for d, o, c in zip(sd, so, sc)}

        def ratio(ticker: str, at: Any, k: int):
            d, o, c = bars.get(ticker.upper(), ([], [], []))
            return pg.move_ratio(d, o, c, spy, at, k) if d else None

        spy_close = {d: c for d, (_, c) in spy.items()}

        def prior(ticker: str, at: Any) -> Optional[float]:
            d, _, c = bars.get(ticker.upper(), ([], [], []))
            return pg.prior_move(d, c, spy_close, _ts(at)) if d else None

        out: Dict[str, Any] = {"generated_at": date.today().isoformat(), "window_days": PRODUCER_WINDOW_DAYS}
        headline_days: Dict[int, List[Tuple[str, Optional[float]]]] = {}
        for k in (1, 5):
            rows = [(str(r["rule_name"]), (ratio(r["ticker"], r["at"], k) or (None,))[0]) for r in corr]
            out[f"correlations_{k}d"] = pg.ratio_table(rows)
            out[f"correlation_families_{k}d"] = pg.ratio_table([(pg.rule_family(g), x) for g, x in rows])
            # Shadow (15 Dec 2026): the same families with one unit per stock and day and a t over days. Nothing reads its
            # verdicts yet; the flips are listed first.
            out[f"correlation_families_by_day_{k}d"] = pg.clustered_ratio_table(
                [(pg.rule_family(str(r["rule_name"])), str(r["ticker"]), str(r["at"])[:10],
                  (ratio(r["ticker"], r["at"], k) or (None,))[0]) for r in corr])
            out[f"by_day_flips_{k}d"] = pg.verdict_flips(out[f"correlation_families_{k}d"], out[f"correlation_families_by_day_{k}d"])
            rows = [(str(r["status"]), (ratio(r["ticker"], r["at"], k) or (None,))[0]) for r in scen if not r.get("origin")]
            out[f"scenarios_{k}d"] = pg.ratio_table(rows, min_n=5)
            # Scenarios written from several alerts are graded apart, by the source that wrote them.
            rows = [(str(r["origin"]), (ratio(r["ticker"], r["at"], k) or (None,))[0]) for r in scen if r.get("origin")]
            out[f"wider_scenarios_{k}d"] = pg.ratio_table(rows, min_n=5)
            base = headline_days[k] = [(str(r["ticker"]).upper(), (ratio(r["ticker"], r["at"], k) or (None,))[0]) for r in news_only]
            fam = [(pg.rule_family(str(r["rule_name"])), str(r["ticker"]).upper(),
                    (ratio(r["ticker"], r["at"], k) or (None,))[0]) for r in corr]
            out[f"family_lift_{k}d"] = pg.paired_lift_table(fam, base)
            # Direction, beside size: did the stock continue the session the
            # alert arrived on? Headline days are the reference row, since
            # small stocks reverse a day's move whether or not anything fired.
            follow = [(pg.rule_family(str(r["rule_name"])), prior(r["ticker"], r["at"]),
                       (ratio(r["ticker"], r["at"], k) or (None, None))[1]) for r in corr]
            follow += [(HEADLINE_DAYS, prior(r["ticker"], r["at"]),
                        (ratio(r["ticker"], r["at"], k) or (None, None))[1]) for r in news_only]
            out[f"family_follow_{k}d"] = pg.follow_table(follow)
        days: Dict[str, set] = defaultdict(set)
        for r in corr:
            days[pg.rule_family(str(r["rule_name"]))].add(str(r["at"])[:10])
        out["family_days"] = {g: len(v) for g, v in days.items()}
        # Rules on trial, each from its own start (shared/utils/trial_register.py). Read by the scorecard page and by nothing that trades.
        out["trial_readings"] = await trial_job.readings(
            self.db, on_trial, [(str(r["ticker"]).upper(), (ratio(r["ticker"], r["at"], 1) or (None,))[0]) for r in news_only],
            lambda t, at: (ratio(t, at, 1) or (None,))[0], datetime.now(timezone.utc))
        for k in (1, 5):
            out[f"family_weights_{k}d"] = pg.shrunk_weights(out[f"family_lift_{k}d"], out["family_days"])
        if written is not None:
            out = await rule_trial_job.judge(self.db, self.raw, out, written, corr, headline_days,
                                             lambda t, at, k: (ratio(t, at, k) or (None,))[0], sd, self.store_rule_results)
        out["correlations"] = out["correlations_5d"]
        signed: Dict[str, List[float]] = defaultdict(list)
        for r in calls:
            k = max(1, round(float(r["horizon_hours"] or 24) / 24 * 5 / 7)) if float(r["horizon_hours"] or 24) > 24 else 1
            got = ratio(r["ticker"], r["at"], k)
            if got:
                sign = 1 if str(r["direction"]).lower() in _UP else -1
                signed[str(r["agent_name"])].append(sign * got[1])
        out["agent_calls"] = {a: tr.summarize(v) for a, v in signed.items()}
        # Each agent's hit rate beside the hits its own mix of calls would score
        # by chance in the same outcomes (Heidke), and its stated probability
        # against the base rate (Brier skill).
        resolved: Dict[str, List[fs.Call]] = defaultdict(list)
        for r in await self.db.query(_RESOLVED_CALLS_SQL) or []:
            up = str(r["direction"]).lower() in _UP
            right = bool(r["outcome_correct"])
            conf = float(r["confidence"]) if r["confidence"] is not None else None
            resolved[str(r["agent_name"])].append((up, up == right, conf))
        out["agent_skill"] = {a: fs.skill(v) for a, v in resolved.items()}
        claims: Dict[str, Tuple[List[bool], List[bool]]] = defaultdict(lambda: ([], []))
        for r in await self.db.query(_CLAIMS_SQL) or []:
            hits, placebo = claims[str(r["agent_name"])]
            hits.append(bool(r["outcome_correct"]))
            # The placebo is the day before the claim: an entity already active
            # appears again whether or not anyone predicted it.
            prior = await self.db.query(_PLACEBO_SQL, str(r["predicted_target"]), _ts(r["occurred_at"]) - timedelta(days=1))
            placebo.append(bool(prior))
        out["entity_claims"] = {a: pg.placebo_rate(h, p) for a, (h, p) in claims.items()}
        return out

    async def ledger(self) -> Dict[str, int]:
        """Open paper trades for new ideas, then fill, stop or close every live one."""
        live = await self.db.query(_LIVE_TRADES_SQL) or []
        held = {(r["ticker"], int(r["direction"]), r["horizon"]) for r in live if r["status"] in ("pending", "open")}
        known = {(r["idea_day"], r["horizon"], r["ticker"], int(r["direction"])) for r in live}
        opened = 0
        for r in await self.db.query(_IDEAS_SQL) or []:
            key = (r["ticker"], int(r["direction"]), r["horizon"])
            if key in held or (r["day"], r["horizon"], r["ticker"], int(r["direction"])) in known:
                continue
            await self.db.execute(_NEW_TRADE_SQL, r["day"], r["horizon"], r["ticker"], int(r["direction"]),
                                  _ts(r["created_at"]), r["model"], r["stop_price"], pl.NOTIONAL_USD)
            held.add(key)
            opened += 1
        todo = [r for r in await self.db.query(_LIVE_TRADES_SQL) or [] if r["status"] in ("pending", "open")]
        if not todo:
            return {"paper_opened": opened, "paper_filled": 0, "paper_closed": 0}
        since = min(r["idea_day"] for r in todo) - timedelta(days=45)
        bars: Dict[str, List[pl.Bar]] = defaultdict(list)
        # SPY needs a year of sessions before each entry for the size scaling (paper_ledger.vol_scale, 252 of them and 41 at least).
        # With the stocks' 45 days it had about 31, so the scale was 1 on every trade (29 Nov 2026).
        names = sorted({str(r["ticker"]).upper() for r in todo} - {"SPY"})
        wanted = list(await self.db.query(_BARS_SQL, names, since) or [])
        wanted += list(await self.db.query(_BARS_SQL, ["SPY"], since - timedelta(days=SPY_SCALE_LOOKBACK_DAYS)) or [])
        for b in wanted:
            bars[str(b["ticker"]).upper()].append(pl.Bar(b["day"], float(b["open"] or b["close"]), float(b["high"] or b["close"]),
                                                          float(b["low"] or b["close"]), float(b["close"]), float(b["volume"] or 0)))
        spy = {b.day: b for b in bars.get("SPY", [])}
        filled = closed = 0
        for r in todo:
            f = pl.simulate(bars.get(str(r["ticker"]).upper(), []), spy, r["idea_at"], int(r["direction"]),
                            r["horizon"], r["stop_price"], float(r["notional_usd"]))
            if f is None:
                continue
            status = "closed" if f.exit_day else "open"
            await self.db.execute(_FILL_SQL, r["idea_day"], r["horizon"], r["ticker"], int(r["direction"]), status,
                                  f.entry_day, f.entry_price, f.spy_entry, f.cost_bps, f.adv_usd, f.exit_day,
                                  f.exit_price, f.spy_exit, f.exit_reason, f.gross_excess, f.net_excess, f.pnl_usd,
                                  f.scale, f.pnl_scaled_usd)
            filled += r["status"] == "pending"
            closed += status == "closed"
        return {"paper_opened": opened, "paper_filled": filled, "paper_closed": closed}

    async def _grade_options(self) -> int:
        """Option ideas whose expiry has passed, settled on the stock's close
        that day (shared/utils/option_ev.settle)."""
        from shared.utils import option_ev as oe

        rows = await self.db.query(_OPTION_IDEAS_SQL) or []
        graded = 0
        for r in rows:
            idea = r["option_idea"]
            idea = json.loads(idea) if isinstance(idea, str) else idea
            try:
                expiry = date.fromisoformat(str(idea.get("expiry"))[:10])
            except (TypeError, ValueError):
                continue
            close = await self.db.query_one(_CLOSE_ON_SQL, str(r["ticker"]).upper(), expiry)
            if not close:
                continue
            got = oe.settle(idea, float(close["close"]))
            if got is None:
                continue
            await self.db.execute(_GRADE_OPTION_SQL, r["day"], r["horizon"], r["ticker"], r["direction"],
                                  got["pnl"], got["return_on_risk"])
            graded += 1
        return graded

    async def _grade(self) -> Dict[str, int]:
        recs = await self.db.query(_RECS_SQL) or []
        snaps = await self.db.query(_MATRIX_SQL) or []
        if not recs and not snaps:
            return {"ideas": 0, "snapshots": 0}
        since = min([r["day"] for r in recs] + [r["day"] for r in snaps]) - timedelta(days=7)
        closes = await self._closes([r["ticker"] for r in recs] + [r["ticker"] for r in snaps], since)
        spy_days, spy_closes = closes.get("SPY", ([], []))
        graded_recs = graded_snaps = 0
        for r in recs:
            days, cl = closes.get(str(r["ticker"]).upper(), ([], []))
            fwd = tr.forward_close(days, cl, r["day"], HORIZON_DAYS.get(r["horizon"], 5))
            if not fwd:
                continue
            spy_fwd = tr.forward_close(spy_days, spy_closes, r["day"], HORIZON_DAYS.get(r["horizon"], 5))
            spy_in = r["spy_entry_price"] or _prior_close(spy_days, spy_closes, r["day"])
            if spy_in is None or spy_fwd is None:
                continue
            g = tr.grade(int(r["direction"]), float(r["entry_price"]), fwd[1], spy_in, spy_fwd[1])
            if g["excess"] is None:
                continue
            await self.db.execute(_GRADE_REC_SQL, r["day"], r["horizon"], r["ticker"], r["direction"], fwd[0], fwd[1],
                                  g["ret"], g["spy_ret"], g["excess"], g["signed_excess"],
                                  None if g["hit"] is None else bool(g["hit"]))
            graded_recs += 1
        for r in snaps:
            days, cl = closes.get(str(r["ticker"]).upper(), ([], []))
            spy_in = r["spy_price"] or _prior_close(spy_days, spy_closes, r["day"])
            if spy_in is None:
                continue
            for k, done, sql in ((1, r["graded_1d_at"], _GRADE_1D_SQL), (5, r["graded_5d_at"], _GRADE_5D_SQL)):
                if done:
                    continue
                fwd = tr.forward_close(days, cl, r["day"], k)
                spy_fwd = tr.forward_close(spy_days, spy_closes, r["day"], k)
                if not fwd or spy_fwd is None:
                    continue
                g = tr.grade(1, float(r["price"]), fwd[1], spy_in, spy_fwd[1])
                if g["excess"] is None:
                    continue
                await self.db.execute(sql, r["day"], r["ticker"], g["excess"])
                graded_snaps += 1
        return {"ideas": graded_recs, "snapshots": graded_snaps}


__all__ = ["Grader", "HORIZON_DAYS"]
