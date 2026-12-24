"""
services/reasoning/calibration_harness.py

Threshold Calibration & Backtest Harness.
Consumes empirical scenario_tracker outcome data and historical signal accuracy
to optimize system-wide thresholds (z_score_threshold, SIMILARITY_THRESHOLD, VIX bounds)
using precision/recall optimization instead of static heuristics.
"""

import json
import logging
import math
import uuid
from typing import Any, Dict, List, Optional, Tuple
from datetime import datetime, timedelta, timezone

from shared.utils import calibration_guard, scenario_labels
from shared.utils.quiet_failures import swallowed

logger = logging.getLogger("reasoning.calibration")


class ThresholdCalibrationHarness:
    """
    Backtests and calibrates Sentinel detection & similarity thresholds
    against empirical pattern outcome history.
    """

    def __init__(self, db_client=None, redis_client=None):
        self.db = db_client
        self.redis = redis_client
        # Set when the last fetch failed, so the run reports fetch_failed
        # rather than "no history" while graded scenarios exist.
        self.fetch_failed = False

    async def fetch_historical_outcomes(self) -> List[Dict[str, Any]]:
        """Fetches confirmed and denied pattern outcome records from database or Redis."""
        outcomes = []
        self.fetch_failed = False
        if not scenario_labels.teach():
            return outcomes
        if self.redis:
            try:
                raw_outcomes = await self.redis.raw.lrange("sentinel:calibration:outcomes_history", 0, 500)
                for item in raw_outcomes:
                    outcomes.append(json.loads(item if isinstance(item, str) else item.decode("utf-8")))
            except Exception as e:
                logger.debug(f"Redis calibration fetch fallback: {e}")

        if not outcomes and self.db:
            try:
                # `payload` is not a column on scenarios and never has been, so
                # this query raised every time it ran -- 96 times in one day,
                # four to nine an hour, all day. The handler logs and returns an
                # empty list, so evaluate_threshold_combination scored (0, 0, 0)
                # and no threshold was ever calibrated from an outcome.
                #
                # 212 confirmed scenarios were sitting in the table while this
                # ran. The anomaly score it wants is reachable: a scenario comes
                # from a correlation, and that correlation names the event that
                # triggered it.
                #
                # The join to events had no time bound, so it searched every
                # chunk of the hypertable and was cancelled at the pool's 60 s
                # limit on every run (7 of 7 on 16 Dec), and the planner's
                # choice flipped with small edits to the query. The trigger
                # events are now looked up by id inside a fixed window around
                # the correlations, which takes under a second.
                query = """
                    SELECT s.scenario_id,
                           s.status,
                           s.confidence_overall,
                           c.trigger_event_id,
                           c.detected_at,
                           -- Recorded when the scenario was generated, from the
                           -- correlation's own evidence, and never touched by
                           -- the tracker that later confirms or denies it. That
                           -- independence is the whole point: grading the
                           -- confidence against a label derived from the
                           -- confidence measures nothing.
                           c.confidence_score AS similarity
                    FROM (SELECT s.scenario_id, s.status, s.confidence_overall, s.correlation_id, s.created_at
                          FROM scenarios s
                          WHERE LOWER(s.status) IN ('confirmed', 'denied') AND coalesce(s.initial_state->>'origin', '') = ''
                          ORDER BY s.created_at DESC
                          LIMIT 500) s
                    LEFT JOIN correlations c ON s.correlation_id = c.correlation_id
                    ORDER BY s.created_at DESC
                """
                rows = await self.db.query(query)
                anomaly_by_event = await self._trigger_anomalies(rows)
                for r in rows:
                    anomaly = anomaly_by_event.get(str(r.get("trigger_event_id")))
                    similarity = r.get("similarity")
                    outcomes.append({
                        "scenario_id": str(r["scenario_id"]),
                        "status": r["status"],
                        "confidence": float(r.get("confidence_overall") or 50),
                        # None when the correlation carried no confidence score.
                        # Left as None rather than defaulted: a scenario that
                        # cannot inform the grid should be skipped, not counted
                        # against a stand-in value.
                        "similarity": float(similarity) if similarity is not None else None,
                        "payload": {"anomaly_score": float(anomaly) if anomaly is not None else 0.5},
                    })
            except Exception as e:
                self.fetch_failed = True
                outcomes = []
                swallowed("reasoning.calibration.fetch", e, logger, detail=type(e).__name__)

        return outcomes

    async def _trigger_anomalies(self, rows: List[Dict[str, Any]]) -> Dict[str, float]:
        """Anomaly score of each trigger event, looked up by id in a bounded window."""
        ids: List[uuid.UUID] = []
        times: List[datetime] = []
        for r in rows:
            raw = r.get("trigger_event_id")
            if raw is None:
                continue
            try:
                ids.append(raw if isinstance(raw, uuid.UUID) else uuid.UUID(str(raw)))
            except ValueError:
                continue
            if isinstance(r.get("detected_at"), datetime):
                times.append(r["detected_at"])
        if not ids or not times:
            return {}
        # The longest trigger-to-detection lag in 500 outcomes was 66 minutes.
        lo = min(times) - timedelta(days=7)
        hi = max(times) + timedelta(hours=1)
        found = await self.db.query(
            "SELECT event_id, anomaly_score FROM events "
            "WHERE event_id = ANY($1::uuid[]) AND occurred_at >= $2 AND occurred_at <= $3",
            ids, lo, hi,
        )
        return {
            str(f["event_id"]): float(f["anomaly_score"])
            for f in found if f.get("anomaly_score") is not None
        }

    def _grid_best(self, outcomes: List[Dict[str, Any]]) -> Tuple[float, Optional[Tuple[float, float]], int]:
        """Best F1, its (z, similarity) cell (None if nothing scored) and the scored-cell count."""
        best_f1, best_cell, scored = -1.0, None, 0
        for z in self.Z_GRID:
            for sim in self.SIM_GRID:
                f1 = self.evaluate_threshold_combination(outcomes, z, sim)[2]
                if f1 > 0.0:
                    scored += 1
                    if f1 > best_f1:
                        best_f1, best_cell = f1, (z, sim)
        return max(best_f1, 0.0), best_cell, scored

    Z_GRID = [1.0, 1.25, 1.5, 1.75, 2.0]
    SIM_GRID = [0.65, 0.70, 0.72, 0.75, 0.80]

    def evaluate_threshold_combination(
        self,
        outcomes: List[Dict[str, Any]],
        z_score_thresh: float,
        sim_thresh: float,
    ) -> Tuple[float, float, float]:
        """
        Evaluates precision, recall, and F1-score for a specific threshold pair.
        """
        if not outcomes:
            return 0.0, 0.0, 0.0

        tp, fp, fn = 0, 0, 0
        for item in outcomes:
            status = item.get("status")
            anomaly = item.get("payload", {}).get("anomaly_score", 0.5)
            similarity = item.get("similarity")

            # The trigger must not be the label wearing a different name.
            #
            # This read `conf = confidence_overall / 100` and tested
            # `conf >= sim_thresh` against a label of `status == 'CONFIRMED'` --
            # and the tracker sets status='confirmed' precisely when
            # confidence_overall >= CONFIRM_THRESHOLD, which is 65, which is the
            # lowest value in sim_grid. So the signal was a subset of the label,
            # cut from the same variable at the same point.
            #
            # Computing the full 5x5 matrix over the 500 scenarios the harness
            # fetches gave false positives = 0 in all 25 cells: precision 1.0
            # everywhere by construction, F1 maximised by recall alone, and the
            # search therefore returned the loosest cell every time on any data.
            # The value live in Redis was z=1.0, sim=0.65, best_f1 0.9724 -- the
            # first cell of the grid -- and it had loosened
            # min_correlation_coef from 0.65 to 0.59 in the discovery engine.
            #
            # Similarity is the independent quantity the threshold is actually
            # about: how alike the matched pattern was, recorded at generation
            # time and not derived from the confidence the tracker later scores.
            # Where it is absent the scenario cannot inform this grid and is
            # skipped rather than counted with a stand-in.
            if similarity is None:
                continue
            triggered = (anomaly >= (z_score_thresh / 3.0)) and (float(similarity) >= sim_thresh)
            # Case-insensitive: the column stores "confirmed", not "CONFIRMED",
            # so this comparison was false for every confirmed outcome and the
            # harness would have scored precision at zero even with data.
            is_positive = str(status or "").strip().upper() == "CONFIRMED"

            if triggered and is_positive:
                tp += 1
            elif triggered and not is_positive:
                fp += 1
            elif not triggered and is_positive:
                fn += 1

        precision = tp / max(1, tp + fp)
        recall = tp / max(1, tp + fn)
        f1 = (2 * precision * recall) / max(1e-5, precision + recall)

        return precision, recall, f1

    async def calibrate_optimal_thresholds(self) -> Dict[str, Any]:
        """
        Grid-searches optimal thresholds and saves recommendations to Redis.
        """
        default_config = {
            "z_score_threshold": 1.5,
            "similarity_threshold": 0.72,
            "vix_bounds": {"calm": 15.0, "elevated": 25.0, "extreme": 35.0},
            "min_correlation_coef": 0.65,
            "max_p_value": 0.05,
            "min_granger_f_stat": 3.84,
            "min_hawkes_branching_ratio": 0.25,
            "min_cointegration_p_value": 0.05,
            "calibrated_at": datetime.now(timezone.utc).isoformat(),
            "sample_count": 0,
        }

        outcomes = await self.fetch_historical_outcomes()
        if not outcomes:
            if not scenario_labels.teach():
                default_config["calibration_status"] = "labels_frozen"
                logger.info("Threshold calibration keeps the defaults: %s.", scenario_labels.WHY)
            elif self.fetch_failed:
                default_config["calibration_status"] = "fetch_failed"
                logger.info("Threshold calibration could not fetch outcomes; keeping default thresholds.")
            else:
                logger.info("No empirical outcome history available for calibration. Returning default thresholds.")
            if self.redis:
                try:
                    await self.redis.raw.set("sentinel:calibration:correlation_thresholds", json.dumps(default_config), ex=86400 * 7)
                except Exception as e:
                    logger.warning(f"Failed to persist default thresholds to Redis: {e}")
            return default_config

        best_f1, best_cell, scored_cells = self._grid_best(outcomes)
        best_z, best_sim = best_cell if best_cell else (1.5, 0.72)

        # A grid where nothing scored is not a calibration.
        #
        # With best_f1 starting at -1.0, the first cell evaluated wins whenever
        # every cell returns 0.0 -- so an unscoreable corpus produced a
        # confident-looking recommendation that was really just the top-left of
        # the grid. Falling back to the defaults says what happened instead.
        if scored_cells == 0:
            logger.info(
                "Threshold calibration found no separating cell across %d outcomes; "
                "keeping defaults rather than returning the first grid point.",
                len(outcomes),
            )
            default_config["sample_count"] = len(outcomes)
            default_config["calibration_status"] = "no_separating_threshold"
            if self.redis:
                try:
                    await self.redis.raw.set(
                        "sentinel:calibration:correlation_thresholds",
                        json.dumps(default_config), ex=86400 * 7,
                    )
                except Exception as e:
                    logger.warning("Failed to persist default thresholds to Redis: %s", e)
            return default_config

        # Pre-registered guard (reports/Threshold calibration pre-registration
        # - 16 Dec.md): the grid must beat calling everything confirmed, and
        # both halves of the outcomes (newest first) must choose the same cell.
        # On 16 Dec the best cell scored 0.231 against 0.285 and would have
        # loosened min_correlation_coef from 0.65 to 0.59 on no evidence.
        baseline_f1 = calibration_guard.always_yes_f1(outcomes)
        half = len(outcomes) // 2
        cell_newest = self._grid_best(outcomes[:half])[1]
        cell_oldest = self._grid_best(outcomes[half:])[1]
        status = calibration_guard.verdict(best_f1, baseline_f1, cell_newest, cell_oldest)
        if status != "measured":
            logger.info(
                "Threshold calibration kept defaults (%s): best F1 %.3f at %s, baseline %.3f, halves %s / %s, %d outcomes.",
                status, best_f1, best_cell, baseline_f1, cell_newest, cell_oldest, len(outcomes),
            )
            default_config.update({
                "sample_count": len(outcomes),
                "calibration_status": status,
                "best_f1_score": round(best_f1, 4),
                "baseline_f1_score": round(baseline_f1, 4),
            })
            if self.redis:
                try:
                    await self.redis.raw.set(
                        "sentinel:calibration:correlation_thresholds",
                        json.dumps(default_config), ex=86400 * 7,
                    )
                except Exception as e:
                    logger.warning("Failed to persist default thresholds to Redis: %s", e)
            return default_config

        calibrated = {
            "z_score_threshold": round(best_z, 2),
            "similarity_threshold": round(best_sim, 2),
            "vix_bounds": {"calm": 15.0, "elevated": 25.0, "extreme": 35.0},
            "min_correlation_coef": round(max(0.55, min(0.85, best_sim * 0.90)), 2),
            "max_p_value": 0.05,
            "min_granger_f_stat": 3.84,
            "min_hawkes_branching_ratio": 0.25,
            "min_cointegration_p_value": 0.05,
            "best_f1_score": round(best_f1, 4),
            "baseline_f1_score": round(baseline_f1, 4),
            "sample_count": len(outcomes),
            "scored_cells": scored_cells,
            "calibration_status": "measured",
            "calibrated_at": datetime.now(timezone.utc).isoformat(),
        }

        if self.redis:
            try:
                await self.redis.raw.set("sentinel:calibration:correlation_thresholds", json.dumps(calibrated), ex=86400 * 7)
            except Exception as e:
                logger.warning(f"Failed to persist calibrated thresholds to Redis: {e}")

        logger.info(f"🎯 Threshold calibration complete | Z-Threshold: {best_z} | Sim-Threshold: {best_sim} | Min-Corr: {calibrated['min_correlation_coef']} | F1: {best_f1:.3f}")
        return calibrated


# How much a refuted hypothesis costs the scenario's overall confidence.
#
# At 0.8, deny evidence against every hypothesis takes a leading posterior of
# 45 down to 9, which is below the tracker's DENY_THRESHOLD of 25 and so
# reaches the denied state that 672 scenarios had never once reached. Deny
# evidence against only the front-runner costs proportionally less, because
# less of what was believed has been contradicted.
DENY_MASS_WEIGHT = 0.8

# Total refutation still leaves a floor rather than zero: the signals are
# matched heuristically, and a confidence of exactly 0 asserts a certainty the
# matching cannot support.
MIN_EVIDENTIAL_SUPPORT = 0.05


class DynamicBayesianCalibrator:
    """
    Real-time dynamic scenario probability recalibration using Bayes' Theorem:
        P(S_i | E_obs) = (P(E_obs | S_i) * P(S_i)) / Sum_j (P(E_obs | S_j) * P(S_j))
    """

    @staticmethod
    def recalibrate_hypotheses(
        hypotheses: List[Dict[str, Any]],
        watch_hits_by_index: Dict[int, List[str]],
        deny_hits_by_index: Dict[int, List[str]],
    ) -> Tuple[List[Dict[str, Any]], int, str]:
        """
        Recalibrates hypothesis probabilities P(S_i) and overall scenario confidence
        based on observed watch/deny signal hits.
        """
        if not hypotheses:
            return hypotheses, 50, "No hypotheses to recalibrate"

        n = len(hypotheses)
        default_p = 100.0 / n
        priors = []
        for h in hypotheses:
            raw_p = h.get("probability") if isinstance(h, dict) else None
            try:
                pf = float(raw_p) if raw_p is not None else default_p
            except (TypeError, ValueError):
                pf = default_p
            if not math.isfinite(pf):
                pf = default_p
            priors.append(max(1.0, pf))
        prior_sum = sum(priors) or float(n)
        priors = [p / prior_sum for p in priors]

        likelihoods = [1.0] * n
        notes = []

        for idx in range(n):
            w_hits = watch_hits_by_index.get(idx, [])
            d_hits = deny_hits_by_index.get(idx, [])

            if w_hits:
                w_factor = min(0.85 + 0.05 * (len(w_hits) - 1), 0.95)
                likelihoods[idx] *= w_factor
                for j in range(n):
                    if j != idx:
                        likelihoods[j] *= (1.0 - w_factor)
                notes.append(f"H{idx+1} watch hit (+Bayes): {w_hits[:2]}")

            if d_hits:
                d_factor = max(0.10 - 0.02 * (len(d_hits) - 1), 0.02)
                likelihoods[idx] *= d_factor
                for j in range(n):
                    if j != idx:
                        likelihoods[j] *= 0.45
                notes.append(f"H{idx+1} deny hit (-Bayes): {d_hits[:2]}")

        numerators = [likelihoods[i] * priors[i] for i in range(n)]
        marginal_likelihood = sum(numerators)

        if marginal_likelihood <= 0:
            posteriors = priors
        else:
            posteriors = [num / marginal_likelihood for num in numerators]

        # Largest-remainder apportionment, so the residual is not a thumb on
        # the scale for whichever hypothesis happens to be listed first.
        #
        # `pcts[0] += diff` dumped the whole rounding residual on index 0, which
        # is by convention the leading hypothesis -- nudging the published
        # probability of the front-runner up by as much as two points, in the
        # same direction, in every scenario where rounding did not land exactly.
        # Three hypotheses near parity round to 33/33/33 and H1 became 34.
        scaled = [p * 100.0 for p in posteriors]
        pcts = [int(math.floor(v)) for v in scaled]
        residual = 100 - sum(pcts)
        if residual > 0 and pcts:
            # Hand the spare points to the largest fractional parts, which is
            # the standard apportionment rule and is order-independent.
            order = sorted(range(len(scaled)), key=lambda i: scaled[i] - math.floor(scaled[i]), reverse=True)
            for i in order[:residual]:
                pcts[i] += 1
        elif residual < 0 and pcts:
            order = sorted(range(len(scaled)), key=lambda i: scaled[i] - math.floor(scaled[i]))
            for i in order[:-residual]:
                pcts[i] -= 1

        updated_hypotheses = []
        for i, h in enumerate(hypotheses):
            h_copy = dict(h)
            h_copy["probability"] = max(0, min(100, pcts[i]))
            updated_hypotheses.append(h_copy)

        leading_posterior = max(posteriors) if posteriors else 0.5

        # Confidence in the scenario, not just in its front-runner.
        #
        # overall_confidence was max(posteriors) alone. Posteriors are
        # normalised to sum to 1, so that number measures how far the leading
        # hypothesis is ahead of its rivals -- a purely relative quantity. It
        # cannot fall below 1/n: 33 for three hypotheses, 50 for two.
        #
        # CONFIRM_THRESHOLD (65) and DENY_THRESHOLD (25) in the tracker read it
        # as an absolute claim about whether the scenario is true. Against a
        # floor of 33 the deny branch is unreachable, and the database agreed:
        # 213 scenarios confirmed and 0 denied out of 672, with the observed
        # minimum confidence sitting at 35.
        #
        # Worse than unreachable, it was inverted. Deny hits on every hypothesis
        # left confidence at exactly 45 no matter how many fired, because
        # normalisation divides the shared penalty straight back out. Refuting
        # the whole scenario changed nothing at all.
        #
        # So the refuted share of prior belief is carried separately here. It is
        # the mass that was believed before this evidence and has since been
        # contradicted; normalisation cannot cancel it because it is measured
        # before the division. A scenario with no deny hits is untouched, which
        # leaves every existing confirmation exactly where it was.
        refuted_mass = sum(
            priors[i] for i in range(n) if deny_hits_by_index.get(i)
        )
        support = max(
            MIN_EVIDENTIAL_SUPPORT, 1.0 - DENY_MASS_WEIGHT * refuted_mass
        )
        overall_confidence = int(round(leading_posterior * support * 100))
        if refuted_mass > 0:
            notes.append(
                f"scenario support {support:.2f} "
                f"({refuted_mass:.0%} of prior belief refuted)"
            )

        audit_str = "; ".join(notes) if notes else "Bayesian baseline intact"
        return updated_hypotheses, overall_confidence, audit_str

