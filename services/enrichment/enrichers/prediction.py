"""
services/enrichment/enrichers/prediction.py

ENTERPRISE PREDICTION MARKET ENRICHER & VOLATILITY SCORER
=========================================================
Enriches PolyMarket & Kalshi prediction events.
Dynamically tracks probability shifts (Delta P) and YES/NO bid sizes.
Delegates statistical Z-score and RRCF anomaly scoring to AnomalyScorer.
"""

import json
import logging
import math
import time
from datetime import datetime, timezone
from typing import Optional

from shared.models import NormalizedEvent, EventType, Entity, EntityType, PredictionMarketData

from shared.utils import bet_orders, bet_words, switches
from shared.utils.quiet_failures import swallowed, dropped
# One owner for what belongs on the watch list. This module held a second,
# looser filter over the same Redis set the collector prunes.
from shared.utils.prediction_markets import slug_is_relevant
from shared.utils.prediction_exposure import commodity_tags
from shared.utils.discovery import company_names
from shared.utils.entity_resolution import load_aliases
from shared.utils.event_links import kalshi_url, polymarket_url
from shared.utils.market_entities import entities_in, name_index


def _probability_or_default(value, default: float = 0.5) -> float:
    """A market probability, preserving a genuine 0.0.

    `float(x or 0.5)` cannot tell "the market says no" from "the field was
    absent", and the first is the interesting one.
    """
    if value is None:
        return default
    try:
        number = float(value)
    except (TypeError, ValueError):
        return default
    return min(1.0, max(0.0, number))

logger = logging.getLogger("enrichment.prediction")

# Exact vocabulary for a two-sided market. "outcome 0"/"outcome 1" are kept only
# because events collected before the collector read the right field carry those
# placeholders; new events carry the real names.
# Kalshi's economic markets trade tens to thousands of dollars a print. Scored
# against Polymarket-sized flow, the forest called a $34 change a whale bid at
# 0.89 (8 Oct 2026). A label and a high score need real money or a real move in
# the odds; below both, the event is an odds update.
KALSHI_MIN_NOTIONAL_USD = 5_000.0
KALSHI_MIN_PROB_SHIFT = 0.03
KALSHI_QUIET_SCORE_CAP = 0.3


def kalshi_floor(notional_usd: float, delta_p: float, score: float, z_vol: float, z_prob: float):
    """(score, z_vol, z_prob), quieted when neither the money nor the odds moved enough."""
    if notional_usd < KALSHI_MIN_NOTIONAL_USD:
        z_vol = 0.0
    if abs(delta_p) < KALSHI_MIN_PROB_SHIFT:
        z_prob = 0.0
    if notional_usd < KALSHI_MIN_NOTIONAL_USD and abs(delta_p) < KALSHI_MIN_PROB_SHIFT:
        score = min(score, bet_words.SMALL_BET_SCORE if switches.set_on(switches.BIG_BETS_NEED_MONEY) else KALSHI_QUIET_SCORE_CAP)
    return score, z_vol, z_prob


_YES_TOKENS = frozenset({"yes", "y", "true", "1", "outcome 0"})
_NO_TOKENS = frozenset({"no", "n", "false", "0", "outcome 1"})


def _dollars(value) -> float:
    """A payload's dollar figure; 0 when it is absent or unreadable."""
    try:
        number = float(value or 0.0)
    except (TypeError, ValueError):
        return 0.0
    return number if math.isfinite(number) else 0.0


def _is_binary_outcome_set(outcome_names: list) -> bool:
    """True only when the market has exactly two sides that mean yes and no."""
    if not outcome_names or len(outcome_names) != 2:
        return False
    lowered = {str(n).strip().lower() for n in outcome_names}
    return bool(lowered & _YES_TOKENS) and bool(lowered & _NO_TOKENS)


# How long the company name table read for market questions is kept.
NAMES_TTL_SEC = 3600


class PredictionEnricher:
    def __init__(self, scorer, redis_client, graph_writer):
        self.scorer = scorer
        self.redis = redis_client
        self.graph = graph_writer
        self._names: dict = {}
        self._names_at = -NAMES_TTL_SEC

    async def enrich(self, raw) -> Optional[NormalizedEvent]:
        p = raw.raw_payload
        source = raw.source

        if source == "polymarket":
            return await self._enrich_polymarket(raw, p)
        elif source == "kalshi":
            return await self._enrich_kalshi(raw, p)

        dropped("enrichment.prediction.unrouted_source", f"no branch for source={source!r}", logger)
        return None

    async def _about(self, question: str, slug: str) -> list:
        """Companies, countries and commodities the market's question names; the name table is read once an hour."""
        now = time.monotonic()
        if now - self._names_at > NAMES_TTL_SEC:
            self._names_at = now
            aliases = await load_aliases(self.redis.raw)
            self._names = name_index(company_names(aliases, set(aliases.values())))
        return entities_in(question, slug, self._names)

    async def _flow(self, key: str, raw, usd: float, odds: float) -> Optional[bet_orders.Flow]:
        """Adds this event to its market's last 24 hours and returns them, or None when Redis does not answer: the headline then gives the event alone."""
        at = raw.occurred_at or datetime.now(timezone.utc)
        try:
            await self.redis.raw.hset(key, str(raw.event_id), bet_orders.flow_entry(at, usd, odds))
            await self.redis.raw.expire(key, bet_orders.FLOW_HOURS * 3600)
            flow, stale = bet_orders.flow_of(await self.redis.raw.hgetall(key) or {}, at)
            if stale:
                await self.redis.raw.hdel(key, *stale)
            return flow
        except Exception as exc:
            swallowed("enrichment.prediction.flow", exc, logger)
            return None

    async def _enrich_polymarket(self, raw, p) -> Optional[NormalizedEvent]:
        label = p.get("asset_label", "UNKNOWN | UNKNOWN | UNKNOWN")
        parts = label.split(" | ")
        raw_slug = parts[0] if len(parts) > 0 else label
        question = parts[1] if len(parts) > 1 and parts[1] != "UNKNOWN QUESTION" else p.get("question", "UNKNOWN QUESTION")
        outcome = parts[2] if len(parts) > 2 else p.get("outcome_name", "UNKNOWN OUTCOME")
        
        if raw_slug.lower() in ("tradfi", "prediction_market", "prediction", "unknown"):
            slug = p.get("ticker") or p.get("market_id") or (question[:30].replace(" ", "-") if question != "UNKNOWN QUESTION" else "PREDICTION-CONTRACT")
        else:
            slug = raw_slug

        notional = float(p.get("notional_usd", 0))
        shares = float(p.get("size_shares", 0))
        price = float(p.get("price", 0))
        total_vol = float(p.get("total_volume", 0) or notional)
        asset_id = p.get("asset_id", slug)

        joined_on = switches.set_on(switches.BIG_BETS_JOINED)
        joined = int(p.get("joined_trades") or 0)       # an order made of trades that were each sent as well
        if joined and not joined_on:
            dropped("enrichment.prediction.joined_order_off", "BIG_BETS_JOINED is off", logger)
            return None

        # Gatekeeper: Ignore zero/noise updates (<$5 total volume or trade size)
        if total_vol <= 0 and notional <= 0 and shares <= 0:
            return None

        yes_prob = p.get("yes_probability")
        no_prob = p.get("no_probability")
        outcome_names = p.get("outcome_names") or []
        outcome_prices = p.get("outcome_prices") or None
        is_binary = p.get("is_binary")
        if is_binary is None:
            is_binary = _is_binary_outcome_set(outcome_names)

        # A leg of a multi-choice field is still a yes/no bet, and its own
        # yes/no stays correct. What changes is which distribution is worth
        # publishing: "Newsom 15 / Kelly 9 / Cuban 4" is the question a reader
        # is actually asking, and the leg's own {Yes, No} is not.
        choice_name = p.get("choice_name") or ""
        choice_prices = p.get("choice_prices") or None
        choice_space = p.get("choice_space") or []
        is_multi_choice = bool(p.get("is_multi_choice")) and len(choice_space) >= 2
        event_slug = p.get("event_slug") or ""
        if is_multi_choice and choice_prices:
            outcome_prices = choice_prices
        
        # Track previous probabilities in Redis to compute dynamic delta_p
        delta_p = 0.0
        try:
            # Per outcome. Keyed by market alone, a Yes trade at 0.80 after a No trade at 0.20 read as a 0.60 swing (until 29 Nov 2026).
            prev_price_key = f"sentinel:prediction:last_price:{slug}:{asset_id}"
            if not joined:          # an order's average price is no newer than its own last trade
                prev_price_raw = await self.redis.raw.get(prev_price_key)
                if prev_price_raw:
                    delta_p = price - float(prev_price_raw)
                await self.redis.raw.set(prev_price_key, str(price), ex=86400)
            distribution_key = event_slug if (is_multi_choice and event_slug) else slug
            if outcome_prices:
                # The whole field's current odds, so a categorical prediction can
                # later be resolved against what the market settled on. Without
                # this the resolver has only a single leg's price and no way to
                # tell which outcome led.
                await self.redis.raw.set(
                    f"sentinel:prediction:outcomes:{distribution_key}",
                    json.dumps(outcome_prices),
                    ex=7 * 86400,
                )
        except Exception as _exc:
            swallowed("enrichment.enrichers.prediction._enrich_polymarket", _exc, logger)

        # Identify YES vs NO side bid/trade value.
        #
        # Matched exactly, not by substring: `"no" in outcome` reads "None of the
        # above", "Another candidate", "Nominee TBD" and "November winner" as NO
        # bets, and those are ordinary outcome names in a multi-candidate field.
        clean_outcome = outcome.strip().lower()
        if not is_binary and outcome_names:
            # A buy of a named outcome is conviction in that outcome, the same
            # relation a YES token has to its question. There is no second side
            # to attribute the complement to, so none is invented.
            yes_val = notional
            no_val = 0.0
        elif clean_outcome in _YES_TOKENS:
            yes_val = notional
            no_val = 0.0
        elif clean_outcome in _NO_TOKENS:
            no_val = notional
            yes_val = 0.0
        else:
            # `is not None` rather than `or`: 0.0 is a probability the market
            # actually quoted, and `or` would discard it as though it were absent.
            # A traded price of 0 is read as one only with the switch; before, it fell back to 0.5.
            priced = price is not None if switches.set_on(switches.ENRICHMENT_SCORE_FIXES) else bool(price)
            y = float(yes_prob) if yes_prob is not None else (float(price) if priced else 0.5)
            n = float(no_prob) if no_prob is not None else (1.0 - float(price) if priced else 0.5)
            yes_val = notional * y
            no_val = notional * n

        # Dynamic anomaly scoring via central AnomalyScorer (RRCF + Z-scores)
        anomaly_res = await self.scorer.score_prediction_anomaly(
            asset_id=asset_id,
            notional=notional,
            delta_p=delta_p,
            yes_val=yes_val,
            no_val=no_val
        )
        
        anomaly_score = anomaly_res.get("score", 0.0)
        z_vol = anomaly_res.get("z_score_volume", 0.0)
        z_prob = anomaly_res.get("z_score_prob", 0.0)
        need_money = switches.set_on(switches.BIG_BETS_NEED_MONEY)
        if joined_on and not joined:
            anomaly_score, z_vol, z_prob = bet_orders.single_trade(
                slug, question, p.get("resolution_date"), raw.occurred_at or datetime.now(timezone.utc), delta_p,
                max(total_vol, _dollars(p.get("market_volume_usd"))), anomaly_score, z_prob)
        elif need_money and not joined:
            # Not total_vol: for Polymarket that is this trade's own dollars. It is stored so, and filling it would let these markets into the theme
            # watch and the scenario prompts.
            traded = max(total_vol, _dollars(p.get("market_volume_usd")))
            anomaly_score, z_vol, z_prob = bet_words.quieted(notional, delta_p, traded, anomaly_score, z_vol, z_prob)
        sizeable = not joined_on and (not need_money or notional >= bet_words.BIG_BET_USD)

        # Record Hawkes cross-domain excitation event
        self.scorer.record_hawkes_event("prediction")

        # Classify tags and headlines purely based on dynamic Z-score and RRCF significance
        tags = ["prediction_market", slug.lower(), *commodity_tags(question)]
        if joined_on and not joined and anomaly_score <= bet_words.SMALL_BET_SCORE:
            tags.append(bet_orders.QUIET_TAG)
        display_contract = question if question != "UNKNOWN QUESTION" else slug.upper()

        # For a leg of a field, name the field and the choice. "Will Newsom win
        # the nomination? YES @ 15%" reads as a coin flip; "2028 Dem nomination
        # — Newsom @ 15% (2nd of 12)" is the same fact as an analyst would say it.
        rank_note = ""
        if is_multi_choice:
            event_title = p.get("event_title") or ""
            if event_title:
                display_contract = event_title
            if choice_name:
                ranked = sorted((choice_prices or {}).items(), key=lambda kv: kv[1], reverse=True)
                position = next(
                    (i + 1 for i, (n, _) in enumerate(ranked) if n == choice_name), None
                )
                if position:
                    rank_note = f" [{choice_name}: {position} of {len(ranked)}]"
                else:
                    rank_note = f" [{choice_name}]"

        # Without the switch a NO on one choice of a group reads as the odds of that choice.
        backed, shift, at_odds = choice_name or outcome, delta_p, f"{(price*100):.0f}%"
        side = bet_words.taker_side(p.get("side"))
        sold = False
        if switches.set_on(switches.BET_HEADLINES_NAME_SIDE):
            sold = side == "SELL"
            backed, shift, at_odds = bet_words.bet_on(choice_name, outcome), bet_words.choice_shift(choice_name, outcome, delta_p), bet_words.odds(price)

        if joined:
            tags.extend(["large_bid", "whale_bet", "volume_spike", bet_orders.FLOW_TAG])
            flow = await self._flow(bet_orders.flow_key("polymarket", slug, asset_id, side or ""), raw, notional, price)
            headline = bet_orders.order_headline(outcome.upper(), f"\"{display_contract}\"{rank_note}", side, notional, joined, price, flow)
        elif sizeable and (z_vol >= 2.5 or (notional > 0 and anomaly_score >= 0.75)):
            tags.extend(["large_bid", "whale_bet", "volume_spike"])
            if not is_binary and outcome_names:
                side_str = outcome.upper()
            else:
                side_str = "YES" if yes_val > no_val else ("NO" if no_val > yes_val else outcome.upper())
            headline = f"🐋 Big {'sale of' if sold else 'bet on'} {side_str} for \"{display_contract}\"{rank_note}: ${notional:,.0f} at {at_odds} odds (Polymarket)"
        elif z_prob >= 2.5 or (abs(delta_p) > 0 and anomaly_score >= 0.65):
            tags.extend(["odd_shift", "probability_spike"])
            headline = (f"🎯 Odds of {choice_name or outcome} {'jumped' if shift > 0 else 'fell'} "
                        f"{abs(delta_p) * 100:.1f} points: \"{display_contract}\"{rank_note} (Polymarket)")
        elif sizeable and anomaly_score >= 0.50:
            tags.append("volume_spike")
            headline = f"🎯 Busy betting on \"{display_contract}\"{rank_note}: ${notional:,.0f} {'from selling' if sold else 'on'} {backed} (Polymarket)"
        else:
            tags.append("odds_update")
            headline = f"🎯 Betting odds: \"{display_contract}\"{rank_note}, {backed} at {at_odds} (Polymarket)"

        # Only a slug worth polling again goes back into the watch set.
        #
        # This added every slug it enriched, unconditionally -- so the
        # collector's relevance filter was defeated from a different service.
        # The collector kept 11 of 100 on each sweep and this put the other 89
        # straight back, which is how a watch list of 609 came to be 82%
        # off-domain. A filter enforced in one service and not the other is not
        # enforced.
        # The collector's own predicate, not a second one.
        #
        # The repair above stopped this adding everything and replaced it with a
        # reject-known-bad rule, while the collector prunes with a
        # require-positive-match rule -- so a slug that passes one and fails the
        # other is added on every enriched event and removed on every sweep,
        # indefinitely. Measured on both: `will-wti-dip-to-90-in-september-2026`
        # was kept here and pruned there. The collector prunes with
        # `is_relevant_market({"slug": x})`, so calling exactly that makes the
        # two agree by construction rather than by two people agreeing.
        if slug_is_relevant(slug):
            try:
                await self.redis.raw.sadd("sentinel:polymarket:watched_slugs", slug)
            except Exception as _exc:
                swallowed("enrichment.enrichers.prediction._enrich_polymarket", _exc, logger)

        entity_name = display_contract if display_contract != "UNKNOWN QUESTION" else slug
        entity = Entity(id=slug, type=EntityType.PREDICTION_MARKET, name=entity_name)

        return NormalizedEvent(
            event_id=raw.event_id, trace_id=raw.trace_id,
            type=EventType.PREDICTION_MARKET_TRADE,
            occurred_at=raw.occurred_at or datetime.now(timezone.utc),
            source=raw.source,
            primary_entity=entity,
            named_entities=await self._about(question, slug),
            prediction_market_data=PredictionMarketData(
                market_id=slug,
                ticker=slug.upper(),
                question=question,
                outcome=outcome,
                notional_usd=notional,
                shares_traded=shares,
                price_usd=price,
                total_volume=total_vol,
                yes_probability=yes_prob,
                no_probability=no_prob,
                outcome_prices=outcome_prices,
                category=p.get("category") or "Macro & Geopolitics",
                resolution_date=p.get("resolution_date"),
                taker_side=side,
                joined_trades=joined or None,
            ),
            url=polymarket_url(slug),
            headline=headline,
            tags=tags,
            anomaly_score=anomaly_score,
        )

    async def _enrich_kalshi(self, raw, p) -> Optional[NormalizedEvent]:
        ticker = p.get("ticker", "UNKNOWN")
        title = p.get("title", "Unknown Market")
        price = float(p.get("yes_bid") or p.get("no_bid") or p.get("price") or 0.0)
        current_vol = float(p.get("total_volume", 0))

        # Gatekeeper: Ignore dead Kalshi markets with zero volume
        if current_vol <= 0 and float(p.get("yes_bid") or 0) <= 0 and float(p.get("no_bid") or 0) <= 0:
            return None

        yes_bid = float(p.get("yes_bid") or 0.0)
        no_bid = float(p.get("no_bid") or 0.0)
        # 0.0 is the most informative thing a market can say.
        #
        # `or 0.5` fired on it, converting "this will not happen" into maximum
        # uncertainty -- and `delta_p = yes_prob - last_prob` feeds the
        # probability-shift z-score, so a genuine collapse to zero registered as
        # a move toward the middle. Both legs defaulted independently, so when
        # the whole field was absent the pair read 0.5/0.5, summed to 1.0, and
        # was internally consistent: nothing downstream could have checked it.
        yes_prob = _probability_or_default(p.get("yes_probability"))
        no_prob = _probability_or_default(p.get("no_probability"))

        # Stateful volume & probability delta calculation using Redis
        delta_vol = 0.0
        delta_p = 0.0
        try:
            vol_key = f"sentinel:kalshi:vol:{ticker}"
            prob_key = f"sentinel:kalshi:prob:{ticker}"

            last_vol_str = await self.redis.raw.get(vol_key)
            last_prob_str = await self.redis.raw.get(prob_key)

            if last_vol_str:
                delta_vol = max(0.0, current_vol - float(last_vol_str))
            else:
                delta_vol = current_vol

            if last_prob_str:
                delta_p = yes_prob - float(last_prob_str)

            await self.redis.raw.set(vol_key, str(current_vol), ex=86400)
            await self.redis.raw.set(prob_key, str(yes_prob), ex=86400)
            # A market seen for the first time only sets the baseline. Read as
            # a delta, its lifetime volume headlined every new or returning
            # market as a whale bid.
            if not last_vol_str:
                return None
        except Exception as exc:
            # Without the last reading there is no change to measure, and the lifetime total is not one.
            swallowed("enrichment.prediction.kalshi_state", exc, logger)
            return None

        # New money only: lifetime volume on an unchanged market is not a bid.
        notional_usd = delta_vol * price
        yes_val = yes_bid * delta_vol
        no_val = no_bid * delta_vol

        # Dynamic anomaly scoring via central AnomalyScorer
        anomaly_res = await self.scorer.score_prediction_anomaly(
            asset_id=ticker,
            notional=notional_usd,
            delta_p=delta_p,
            yes_val=yes_val,
            no_val=no_val
        )

        anomaly_score = anomaly_res.get("score", 0.0)
        z_vol = anomaly_res.get("z_score_volume", 0.0)
        z_prob = anomaly_res.get("z_score_prob", 0.0)
        anomaly_score, z_vol, z_prob = kalshi_floor(notional_usd, delta_p, anomaly_score, z_vol, z_prob)
        joined_on, flow = switches.set_on(switches.BIG_BETS_JOINED), None
        large = z_vol >= 2.5 or (notional_usd > 0 and anomaly_score >= 0.75)
        if joined_on:
            large = notional_usd >= KALSHI_MIN_NOTIONAL_USD and bet_orders.is_open(yes_prob)
            if not large and abs(delta_p) < KALSHI_MIN_PROB_SHIFT:
                anomaly_score, z_vol, z_prob = min(anomaly_score, bet_words.SMALL_BET_SCORE), 0.0, 0.0
            if notional_usd > 0:
                flow = await self._flow(bet_orders.flow_key("kalshi", ticker), raw, notional_usd, yes_prob)

        # Record Hawkes cross-domain excitation event
        self.scorer.record_hawkes_event("prediction")

        # Classify tags and headlines dynamically
        tags = ["kalshi_prediction", ticker.lower(), *commodity_tags(title)]
        if joined_on and not large and anomaly_score <= bet_words.SMALL_BET_SCORE:
            tags.append(bet_orders.QUIET_TAG)

        if large:
            tags.extend(["volume_spike", "whale_bet"])
            # No side: this feed gives a running total and two prices, not who bought which. It named the higher-priced side.
            headline = f"🐋 Large new volume on {ticker}: ${notional_usd:,.0f} (Kalshi)"
            if joined_on:
                tags.append(bet_orders.FLOW_TAG)
                headline = bet_orders.volume_headline(title, notional_usd, flow)
        elif z_prob >= 2.5 or (abs(delta_p) > 0 and anomaly_score >= 0.65):
            tags.extend(["odd_shift", "probability_spike"])
            headline = (f"🎯 Odds {'jumped' if delta_p > 0 else 'fell'} {abs(delta_p) * 100:.1f} points: "
                        f"{title or ticker} (Kalshi)")
        elif anomaly_score >= 0.50 and not joined_on:
            tags.append("volume_spike")
            headline = f"🎯 Busy betting on {title or ticker}: ${notional_usd:,.0f} (Kalshi)"
        else:
            tags.append("odds_update")
            headline = f"🎯 Betting odds: {title or ticker} (Kalshi)"

        entity = Entity(id=ticker, type=EntityType.PREDICTION_MARKET, name=ticker)

        try:
            await self.redis.raw.sadd("sentinel:kalshi:watched_tickers", ticker)
        except Exception as _exc:
            swallowed("enrichment.enrichers.prediction._enrich_kalshi", _exc, logger)

        return NormalizedEvent(
            event_id=raw.event_id, trace_id=raw.trace_id,
            type=EventType.PREDICTION_MARKET_TRADE,
            occurred_at=raw.occurred_at or datetime.now(timezone.utc),
            source=raw.source,
            primary_entity=entity,
            named_entities=await self._about(title, ticker),
            prediction_market_data=PredictionMarketData(
                market_id=ticker,
                ticker=ticker,
                question=title,
                outcome="Volume Spike" if (large if joined_on else z_vol >= 2.5 or anomaly_score >= 0.70) else "Market Odds",
                shares_traded=delta_vol,
                notional_usd=notional_usd,
                price_usd=price,
                total_volume=current_vol,
                yes_bid=p.get("yes_bid"),
                no_bid=p.get("no_bid"),
                yes_probability=yes_prob,
                no_probability=no_prob,
                category=p.get("category") or "Macro & Fed Rates",
                resolution_date=p.get("resolution_date")
            ),
            url=kalshi_url(ticker),
            headline=headline,
            tags=tags,
            anomaly_score=anomaly_score,
        )