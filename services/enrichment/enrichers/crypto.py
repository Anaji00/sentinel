"""
services/enrichment/enrichers/crypto.py

This module is responsible for taking raw, unstructured crypto data (like blockchain 
transfers or exchange liquidations) and transforming it into a standardized 
`NormalizedEvent` that the rest of the Sentinel system can process and analyze.
"""

import json
import logging
import os
from datetime import datetime, timezone
from typing import Optional
from shared.models import NormalizedEvent, EventType, Entity, EntityType, CryptoData, MarketMicrostructure
from shared.models.events import ScoreAdjustment
from shared.kafka import Topics
from shared.utils.source_scorecard import baseline_reliability
from shared.utils import quant_calc
import asyncio
import math
from shared.utils.metrics import MetricsCollector
from shared.utils.quote_cache import QUOTE_CACHE_TTL_SEC, quote_key
from shared.utils.tasks import safe_create_task
from shared.utils import crypto_topics, wallet_flows
from shared.utils.osint_bridges import crypto_exposure_tags
from shared.utils.counterparty import (
    choose_primary, is_infrastructure, is_null_address, note_counterparty,
)
from services.enrichment.anomaly_scorer import breakdown_from_score, lift_and_record, lift_score, record_cap
from services.enrichment.item_failures import gather_items
from shared.utils.materiality import apply_materiality, move_materiality
from shared.utils.streaming_detectors import FALLBACK_MAX_SCORE

from shared.utils.quiet_failures import swallowed, dropped
# One definition, shared with the tradfi candle path: the two were
# stamping the same kind of event by different rules.
from shared.utils.candles import candle_observation_ts, window_words
from shared.utils.event_identity import derive_event_id
from shared.utils.feature_flags import FeatureFlagManager
logger = logging.getLogger("enrichment.crypto")


# Snapshots required before an open-interest z-score is trusted. Below this the
# EMA variance describes almost nothing and the z describes the denominator.
OI_MIN_OBSERVATIONS = 10

# A standard deviation is never taken as less than this share of the mean.
# Open interest is heteroscedastic across symbols -- millions of contracts on
# BTC perps, thousands on a minor pair -- so an absolute floor cannot serve both.
OI_MIN_CV_FLOOR = 0.05

# Divisor inside tanh. Chosen so the curve tracks the previous linear ramp over
# the range that ramp was sensible on, and keeps ordering past it. Bounded by
# the same FALLBACK_MAX_SCORE the streaming detectors use, so no path in this
# system publishes certainty: tanh rounds to 1.0000 past about z=40, and the
# most extreme thing seen so far is still only that.
OI_ANOMALY_SCALE = 4.6

# What actually counts as a whale on-chain movement, in USD.
WHALE_NOTIONAL_USD = 1_000_000.0

# Where the log scale starts. Below this a transfer is ordinary retail traffic.
_NOTIONAL_FLOOR_USD = 10_000.0

# Below this, a movement is not an alert whoever sent it.
#
# A watched counterparty made a transfer an alert at any size, so the stream
# carried "🚨 Watched Wallet Transfer: $0 USDC" and "$5 USDC" beside "$291.3K
# DAI" -- all three at the same score, under the same siren. Dust, gas top-ups
# and zero-value contract calls are the bulk of what a watched address emits.
#
# The provenance is still recorded: these keep the suspect tag and stay
# queryable. What they lose is the claim on a reader's attention, and the
# inference slot that claim was buying.
#
# Deliberately the same threshold the log scale already uses rather than a
# second number to tune: _NOTIONAL_FLOOR_USD is where this module declares that
# size stops carrying information, and an event whose size says nothing should
# not be an alert on provenance alone. Below it, scores were uniform anyway --
# every transfer in the band arrived at 0.45 whether it was $0 or $9,999.
_ALERT_FLOOR_USD = _NOTIONAL_FLOOR_USD

# How hard a watched counterparty lifts the size signal.
#
# This was `max(anomaly, 0.45)`, which did not lift the signal but replaced it:
# _notional_score only exceeds 0.45 above $1M, so every suspect transfer from
# $0 to $1M -- effectively all of them -- collapsed onto exactly 0.45 and then
# onto 0.53 after boosts. 39,262 transfers in six hours shared one score, and
# the anomaly score's correlation with trade size was -0.002.
#
# A lift keeps the ordering: a larger transfer from a watched wallet still
# outranks a smaller one from the same wallet.
_SUSPECT_LIFT_WEIGHT = 0.45

# Where it saturates. A move this large is as anomalous as the scale reports.
_NOTIONAL_CEILING_USD = 100_000_000.0


def _implied_price(notional_usd: float, token_amount: float) -> float:
    """What one token was worth in this transfer.

    Derived rather than assumed. The previous constant 1.0 was a convenience
    that happened to hold for USDT, USDC and DAI and failed silently on
    everything else.
    """
    try:
        n = float(notional_usd)
        t = float(token_amount)
        if math.isfinite(n) and math.isfinite(t) and t > 0:
            res = round(n / t, 8)
            return res if math.isfinite(res) else 0.0
    except (TypeError, ValueError, ZeroDivisionError) as _exc:
        swallowed("enrichment.enrichers.crypto._implied_price", _exc, logger)
    return 0.0


def _notional_score(notional: float) -> float:
    """Anomaly contribution of a transfer's size, on a log scale.

    Transfer sizes span nine orders of magnitude, and the previous linear map
    (`notional / 50_000_000 * 0.5`) gave a $5M movement a score of 0.05 -- below
    the noise floor of every other domain -- while reserving anything
    meaningful for $50M and up. Log scaling puts $10k at 0, $1M at about 0.5 and
    $100M at 1.0, so the ranking between two whale transfers is informative
    rather than uniformly maximal.
    """
    try:
        value = float(notional)
    except (TypeError, ValueError):
        return 0.0
    if not math.isfinite(value) or value <= _NOTIONAL_FLOOR_USD:
        return 0.0
    if value >= _NOTIONAL_CEILING_USD:
        # Bounded below certainty, like every other detector here.
        #
        # A $106.61M USDC transfer scored exactly 1.000 live on 4 September.
        # Every other path in this platform was capped at FALLBACK_MAX_SCORE
        # during this audit -- the streaming detectors, the open-interest ramp,
        # the dark-vessel score, the sanctions floor -- on the argument that the
        # largest thing seen so far is still only that. Nine figures is not the
        # largest transfer that will ever cross this chain.
        return FALLBACK_MAX_SCORE
    span = math.log10(_NOTIONAL_CEILING_USD) - math.log10(_NOTIONAL_FLOOR_USD)
    return round((math.log10(value) - math.log10(_NOTIONAL_FLOOR_USD)) / span, 4)


def _money(usd: float) -> str:
    """Formats an amount at a unit that shows it.

    Every headline read "$0.0M" because `notional/1e6` was used for all sizes,
    so a $50 transfer and a $500,000 one were displayed identically -- which is
    also why a stream of genuinely distinct transfers looked like the same event
    repeated.
    """
    try:
        value = float(usd)
    except (TypeError, ValueError):
        return "$0"
    if not math.isfinite(value):
        return "$0"
    if abs(value) >= 1e9:
        return f"${value / 1e9:.2f}B"
    if abs(value) >= 1e6:
        return f"${value / 1e6:.2f}M"
    if abs(value) >= 1e3:
        return f"${value / 1e3:.1f}K"
    return f"${value:,.0f}"

# Rolling trade buffer size for microstructure calculations (configurable)
MICRO_BUFFER_SIZE = int(os.getenv("CRYPTO_MICRO_BUFFER_SIZE", "100"))



# Wallet-to-wallet edges in the knowledge graph. Off by default.
#
# Measured on 3 October: 270,387 Wallet nodes were 85% of the graph, for a
# crypto scope narrowed to BTC and ETH on an equities platform, and no wallet
# connected to anything that trades. The transfer events themselves still flow
# and still feed the on-chain cluster rules, which read event windows rather
# than the graph. Set WALLET_GRAPH=1 to resume writing the edges.
WALLET_GRAPH_ENABLED = os.getenv("WALLET_GRAPH", "0") == "1"

# Coins that are themselves dollar tokens: their names contain "USD" and must not be cut.
_DOLLAR_TOKENS = frozenset({"USDC", "USDT", "BUSD", "TUSD", "FDUSD", "PYUSD", "GUSD", "USDP", "DAI", "USDE"})


def coin_base(asset: str) -> str:
    """The coin in a pair name ("BTCUSDT" is BTC). Only a quote currency at the end is removed: removing "USD" anywhere turned BUSD
    into "B", and that price was then cached under the stock with that symbol."""
    name = str(asset or "").upper().replace("-", "")
    if name in _DOLLAR_TOKENS:
        return name
    for suffix in ("USDT", "USDC", "USD"):
        if name.endswith(suffix) and len(name) > len(suffix):
            return name[: -len(suffix)]
    return name


class CryptoEnricher:
    """
    Standardizes cryptocurrency events. It uses a routing mechanism to handle 
    different types of crypto data sources (e.g., on-chain RPCs vs. CEX WebSockets).
    """
    def __init__(self, scorer, redis_client, graph_writer):
        self.scorer = scorer
        self.redis = redis_client
        self.graph = graph_writer
        # The `crypto_liquidations` kill switch is offered on the operator's
        # flag panel with a description -- "High-frequency perpetual contract
        # liquidation cascade detection" -- and nothing in the tree ever asked
        # whether it was enabled. Tripping it changed nothing.
        self.flags = FeatureFlagManager(redis_client)


    async def enrich(self, raw) -> Optional[NormalizedEvent]:
        res = await self.enrich_batch([raw])
        return res[0] if res else None

    async def enrich_batch(self, events: list) -> list:
        if not events: return []
        
        spot_trades = []
        other_tasks = []
        
        for raw in events:
            p, source = raw.raw_payload, raw.source
            trade_type = p.get("trade_type", "")
            # Any chain, not one chain.
            #
            # The collector watches three -- RPC_FALLBACKS holds ethereum,
            # arbitrum and base -- and stamps `source=f"{chain}_rpc"`. This
            # matched the literal "ethereum_rpc", so two of the three had every
            # whale transfer discarded on arrival. Measured live by the
            # unrouted-source counter: **8,081 dropped in 28 minutes**, against
            # 8,320 ethereum transfers stored in two hours and zero from the
            # other two chains, at a $250,000 whale threshold.
            #
            # Third instance of this defect in this audit. Equity bars were
            # thrown away for as long as only `finnhub_equities` was routed, and
            # the OKX funding poller's output vanished because the branch named
            # a venue rather than the thing it was matching. Matching the shape
            # is what stops a fourth chain repeating it: the enricher reads
            # wallets, asset and notional and is chain-agnostic already.
            if source.endswith("_rpc"):
                other_tasks.append((raw, self._enrich_whale_transfer(raw, p)))
            # On trade_type, like funding below. Binance answers 451 from this
            # host, so the venue-pinned branch had no producer; OKX does.
            elif trade_type == "LIQUIDATION":
                other_tasks.append((raw, self._enrich_liquidation(raw, p)))
            # Matched on trade_type, not venue. Funding is funding whoever
            # reports it, and pinning these to "binance_futures" meant the OKX
            # poller -- added because Binance answers 451 from this host -- had
            # its events silently dropped here after being collected correctly.
            elif trade_type == "CRYPTO_PERP_FUNDING":
                other_tasks.append((raw, self._enrich_funding_rate(raw, p)))
            elif trade_type == "OPEN_INTEREST":
                other_tasks.append((raw, self._enrich_open_interest(raw, p)))
            # Cross-venue divergence, which nothing claimed.
            #
            # The collector polls Binance and Bybit funding and mark prices,
            # computes the funding spread in basis points and the price basis,
            # thresholds them, attaches its own `divergence_score` and logs
            # "Cross-Venue Divergence Detected" at INFO. A complete detector,
            # whose every output reached the unrouted counter and stopped --
            # so the log said it was working and the platform never saw one.
            elif trade_type == "CROSS_EXCHANGE_FUNDING_DIVERGENCE":
                other_tasks.append((raw, self._enrich_funding_divergence(raw, p)))
            elif source == "coinbase_spot":
                spot_trades.append((raw, p))
            elif source == "coinbase_candles":
                other_tasks.append((raw, self._enrich_candle(raw, p)))
            else:
                # The loop had no else, so an event matching no branch was
                # neither enriched nor recorded -- it just left the iteration.
                dropped(
                    "enrichment.crypto.unrouted_source",
                    f"no branch for source={source!r} trade_type={trade_type!r}",
                    logger,
                )
            
        results = await gather_items(other_tasks)
        
        normalized_events = []
        for res in results:
            if isinstance(res, NormalizedEvent):
                normalized_events.append(res)
            elif isinstance(res, list):
                normalized_events.extend(res)
            elif isinstance(res, Exception):
                logger.error(f"Error enriching crypto batch item: {res}")
                normalized_events.append(res)
                
        if spot_trades:
            batched_results = await self._enrich_spot_trade_batch(spot_trades)
            normalized_events.extend(batched_results)
            
        return normalized_events
        
    # How long a proposed edge stays suppressed, and how much the weight has to
    # move before it is worth saying again.
    #
    # Six hours is long enough to collapse a trading burst between two addresses
    # and short enough that a relationship re-established the next day is
    # re-asserted rather than assumed. The delta is deliberately generous: this
    # gate exists to drop the proposals that carry no information, not to
    # second-guess the scorer.
    EDGE_PROPOSAL_TTL_SEC = 21_600
    EDGE_WEIGHT_DELTA = 0.15

    NODE_MERGE_TTL_SEC = 86_400

    async def _node_merge_is_due(self, entity_id: str) -> bool:
        """True at most once a day per entity. Fails open, like the edge gate."""
        if not self.redis:
            return True
        key = f"sentinel:ontology:node:{entity_id}"
        try:
            raw = getattr(self.redis, "raw", self.redis)
            # SET NX is the whole check: it succeeds only when the key is absent.
            return bool(await raw.set(key, "1", ex=self.NODE_MERGE_TTL_SEC, nx=True))
        except Exception as exc:
            swallowed("enrichment.enrichers.crypto._node_merge_is_due", exc, logger)
            return True

    async def _edge_is_worth_proposing(self, source: str, target: str, weight: float) -> bool:
        """True when this edge is new, or its weight has risen materially.

        Fails open. A Redis that cannot answer must not silence a graph
        proposal: losing an edge is worse than proposing it twice, which is the
        same reasoning the dead-letter retry counter uses two files over.
        """
        if not self.redis:
            return True
        key = f"sentinel:ontology:edge:{source}:{target}"
        try:
            raw = getattr(self.redis, "raw", self.redis)
            previous = await raw.get(key)
            if previous is not None:
                try:
                    if float(weight) <= float(previous) + self.EDGE_WEIGHT_DELTA:
                        return False
                except (TypeError, ValueError) as exc:
                    # An unreadable stored weight means the gate cannot compare,
                    # so it proposes and overwrites. Reported rather than passed
                    # over: a key that stops parsing is the gate quietly turning
                    # itself off, which is the shape of defect this whole audit
                    # is about.
                    swallowed("enrichment.enrichers.crypto._edge_weight_parse", exc, logger)
            await raw.set(key, str(float(weight)), ex=self.EDGE_PROPOSAL_TTL_SEC)
            return True
        except Exception as exc:
            swallowed("enrichment.enrichers.crypto._edge_is_worth_proposing", exc, logger)
            return True

    async def _enrich_spot_trade_batch(self, spot_trades: list) -> list:
        parsed_events = []
        trades_for_scoring = []
        for raw, p in spot_trades:
            asset = p.get("asset", "UNKNOWN").upper()
            side = p.get("side", "UNKNOWN").upper()
            try:
                price = float(p.get("price", 0))
                qty = float(p.get("size_tokens", 0))
                notional = float(p.get("notional_usd", 0))
            except (ValueError, TypeError) as e:
                logger.error(f"Failed to parse price/qty for spot trade: {e}")
                continue
            parsed_events.append((raw, p, asset, side, price, qty, notional))
            trades_for_scoring.append((asset, notional, qty))
            
            # Cache latest quote for live stream APIs
            try:
                if self.redis and hasattr(self.redis, "raw") and price > 0:
                    clean_asset = coin_base(asset)
                    pipe = self.redis.raw.pipeline()
                    pipe.set(quote_key(clean_asset), str(price), ex=QUOTE_CACHE_TTL_SEC)
                    pipe.set(quote_key(f"{clean_asset}USD"), str(price), ex=QUOTE_CACHE_TTL_SEC)
                    pipe.set(quote_key(f"{clean_asset}USDT"), str(price), ex=QUOTE_CACHE_TTL_SEC)
                    safe_create_task(pipe.execute(), name=f"quote-cache-{clean_asset}")
            except Exception as e:
                # Quote cache write. Non-fatal for this event, but a persistent
                # failure means every downstream consumer reads stale prices,
                # so it is counted rather than discarded.
                MetricsCollector.increment("enrichment_quote_cache_errors_total")
                logger.warning("Quote cache write failed for %s: %s", asset, e)
            
        if not parsed_events: return []
        
        scores = await self.scorer.score_crypto_trade_batch(trades_for_scoring)
        
        # Batch watchlist and frequency checks concurrently
        check_tasks = []
        for raw, p, asset, side, price, qty, notional in parsed_events:
            check_tasks.append(asyncio.gather(
                self.scorer.check_watchlist(asset, "wallets"),
                self.scorer.check_watchlist(asset, "equities"),
                self.scorer.track_frequency(asset, "crypto_spot")
            ))
        check_results = await asyncio.gather(*check_tasks)
        
        results = []
        for i, (raw, p, asset, side, price, qty, notional) in enumerate(parsed_events):
            # score_crypto_trade_batch now yields the scorer's full result
            # rather than a bare float, so the breakdown below has coverage and
            # significance to carry.
            score_dict = scores[i] if isinstance(scores[i], dict) else {"score": scores[i]}
            anomaly = score_dict.get("score", 0.0)
            is_watched_wallets, is_watched_equities, f_boost = check_results[i]
            is_watched = is_watched_wallets or is_watched_equities
            w_boost = 0.15 if is_watched else 0.0
            # Headroom lift, not addition. `min(1.0, a + b)` has no notion of
            # how much room is left, so any boosted event above ~0.85 lands on
            # the ceiling and stops being distinguishable from one at 0.99.
            #
            # Weighted by whether the trade was big enough to have earned its
            # rank. The percentile ranks within this detector's own history and
            # cannot say whether the size is worth anyone's attention; the
            # reference for a crypto trade is the whale threshold this module
            # already uses. Applied before the boosts, so a watched asset lifts
            # from a truthful base rather than from a ceiling.
            anomaly = apply_materiality(anomaly, notional, "crypto_trade")
            anomaly = lift_score(anomaly, w_boost)
            anomaly = lift_score(anomaly, f_boost, w_boost)
            _spent = w_boost + f_boost

            # Hawkes cross-domain excitation: tradfi/prediction events boost crypto intensity
            hawkes_ratio = self.scorer.get_hawkes_intensity("crypto")
            if hawkes_ratio > 1.5:
                hawkes_boost = min(0.15, (hawkes_ratio - 1.0) * 0.05)
                # Threaded through the budget like the two lifts above it. This
                # passed no `spent`, so the one path that stacks three boosts
                # handed the third a fresh full MAX_TOTAL_LIFT_SHARE after the
                # first two had already drawn on it.
                anomaly = lift_score(anomaly, hawkes_boost, _spent)
            
            # Record anomalous events in Hawkes tracker for reciprocal cross-excitation
            if anomaly >= 0.5:
                self.scorer.record_hawkes_event("crypto")
            
            from shared.utils.candles import get_domain_tag
            domain_tag = get_domain_tag("crypto", asset)
            logger.info(f"🧠 ML INFERENCE [{domain_tag}] | {asset} | Score: {anomaly:.3f} | Size: ${notional/1e6:.2f}M")
            if anomaly < 0.6: continue
            
            tags = ["crypto", "spot_trade", asset.lower(), side.lower()]
            entity = Entity(id=asset, type=EntityType.INSTRUMENT, name=asset)
            headline = f"🐋 Unusually large {asset} {side.lower()}: ${notional/1e6:.2f}M at ${price:,.2f}"

            await self.graph.producer.send(Topics.ONTOLOGY_PROPOSALS, {
                "entity_id": asset,
                "action": "MERGE_ONTOLOGY_NODE",
                "data": {"label": "CryptoAsset", "primary_domain": "financial", "confidence": anomaly}
            }, key=asset)

            # Phase 3: Compute microstructure from rolling trade buffer
            micro = await self._compute_crypto_microstructure(asset, price, qty, side)

            results.append(NormalizedEvent(
                event_id=raw.event_id, trace_id=raw.trace_id,
                type=EventType.CRYPTO_TRADE,
                occurred_at=raw.occurred_at or datetime.now(timezone.utc),
                source=raw.source,
                source_reliability=baseline_reliability(raw.source),
                primary_entity=entity,
                crypto_data=CryptoData(
                    pair=asset,
                    trade_type="LARGE_SPOT",
                    side=side,
                    price=price,
                    size_tokens=qty,
                    market_microstructure=micro,
                ),
                headline=headline,
                tags=tags,
                anomaly_score=round(anomaly, 3),
                # The largest single gap in explainability coverage: 57,234 of
                # these an hour, none carrying a breakdown, against 198 equity
                # events that did.
                anomaly_breakdown=breakdown_from_score(score_dict, "crypto"),
                market_microstructure=micro,
            ))
            
        return results

    # ── Phase 3: Crypto Microstructure from Rolling Trade Buffer ───────────────

    async def _compute_crypto_microstructure(
        self, asset: str, price: float, qty: float, side: str
    ) -> Optional[MarketMicrostructure]:
        """
        Maintains a rolling trade buffer in Redis (sentinel:microstructure:crypto:{asset})
        and computes OFI, Kyle's lambda, and Amihud illiquidity from real trade sequences.
        Mirrors the tradfi enricher pattern.
        """
        redis_key = f"sentinel:microstructure:crypto:{asset}"
        try:
            # Push this trade into the rolling buffer
            trade_record = json.dumps({
                "p": price, "q": qty, "s": side,
                "ts": datetime.now(timezone.utc).isoformat(),
            })
            pipe = self.redis.raw.pipeline()
            pipe.lpush(redis_key, trade_record)
            pipe.ltrim(redis_key, 0, MICRO_BUFFER_SIZE - 1)
            pipe.expire(redis_key, 3600)
            await pipe.execute()

            # Fetch the buffer for computation
            raw_buffer = await self.redis.raw.lrange(redis_key, 0, MICRO_BUFFER_SIZE - 1)
            if not raw_buffer or len(raw_buffer) < 5:
                return None

            prices = []
            volumes = []
            buy_vol = 0.0
            sell_vol = 0.0
            notionals = []

            for entry in raw_buffer:
                try:
                    t = json.loads(entry)
                    p = float(t["p"])
                    q = float(t["q"])
                    s = t.get("s", "").upper()
                    prices.append(p)
                    volumes.append(q)
                    notionals.append(p * q)
                    if s == "BUY":
                        buy_vol += q
                    elif s == "SELL":
                        sell_vol += q
                except (json.JSONDecodeError, KeyError, ValueError):
                    continue

            if len(prices) < 5:
                return None

            ofi = quant_calc.order_flow_imbalance(buy_vol, sell_vol)

            # Kyle's λ: ΔP vs signed volume (guarded by n≥10 price changes)
            price_changes = [prices[i] - prices[i + 1] for i in range(len(prices) - 1)]
            # Build signed volumes from buffer side info
            signed_volumes_computed = []
            for i in range(len(prices) - 1):
                try:
                    t = json.loads(raw_buffer[i])
                    s = t.get("s", "").upper()
                    sv = volumes[i] if s == "BUY" else (-volumes[i] if s == "SELL" else 0.0)
                    signed_volumes_computed.append(sv)
                except (json.JSONDecodeError, KeyError, ValueError):
                    signed_volumes_computed.append(0.0)

            # None, not 0.0: kyle_lambda itself now distinguishes 'could not measure'
            # from 'measured no impact', and this guard must not undo it.
            k_lambda = quant_calc.kyle_lambda(price_changes, signed_volumes_computed) if len(price_changes) >= 10 else None
            # Amihud pairs |return| with the notional traded over the same step,
            # so the two lists are built together: dividing by prices[i + 1] was
            # unguarded, and the collectors write 0.0 for a trade that arrived
            # without a price, so a single bad tick made the estimate infinite.
            # Filtering only `returns` would desynchronise it from the notionals
            # and amihud_illiquidity would quietly answer 0.0 on the length
            # mismatch, which loses the measurement instead of fixing it.
            returns, valid_notionals = [], []
            for i in range(len(prices) - 1):
                base = prices[i + 1]
                notional = notionals[i] if i < len(notionals) else 0.0
                if base and notional > 0:
                    returns.append(abs(prices[i] / base - 1))
                    valid_notionals.append(notional)
            ami = quant_calc.amihud_illiquidity(
                returns, valid_notionals
            ) if len(returns) >= 4 else 0.0
            v = quant_calc.vwap(prices, volumes) if volumes else price

            return MarketMicrostructure(
                order_flow_imbalance=ofi,
                kyle_lambda=k_lambda,
                amihud_illiquidity=ami,
                vwap=v,
            )
        except Exception as e:
            logger.debug(f"Crypto microstructure computation failed for {asset}: {e}")
            return None

    # ── Phase 2: Funding Rate Anomaly Enrichment ──────────────────────────────

    async def _enrich_funding_rate(self, raw, p) -> Optional[NormalizedEvent]:
        """
        Enriches extreme funding rate events from the !markPrice@arr@1s stream.
        Uses the same self-calibrating RRCF/EMA gate as all other domains.
        """
        asset = p.get("asset", "UNKNOWN").upper()
        funding_rate = p.get("funding_rate", 0.0)
        mark_price = p.get("mark_price", 0.0)
        index_price = p.get("index_price", 0.0)
        basis_bps = p.get("basis_bps", 0.0)

        if mark_price <= 0 or index_price <= 0:
            return None

        # Score through RRCF — features: [funding_rate_abs_bps, basis_bps_abs, mark/index ratio, 0, 0]
        features = [
            abs(funding_rate) * 10000.0,  # Scale to basis points for RRCF sensitivity
            abs(basis_bps),
            mark_price / max(index_price, 1.0),
            0.0,
            0.0,
        ]
        # Scored as funding, not as a trade. This passed "crypto_trade", so a
        # funding observation -- basis points and a mark/index ratio -- was
        # ranked against a history of normalised trade z-scores an order of
        # magnitude smaller, and came back near the top whatever the rate was.
        score_result = await self.scorer.score_event("crypto_perp_funding", asset, features)
        anomaly = score_result["score"]

        # Watchlist boost
        is_watched = await self.scorer.check_watchlist(asset, "equities")
        if is_watched:
            anomaly = lift_score(anomaly, 0.15)

        # Prefer the value the collector already put on the event. The Redis
        # lookup below reads a key written only by the Binance OI poller, which
        # cannot run from this host (HTTP 451) -- so open_interest arrived null
        # even when the event carried it, as OKX's events do.
        oi_value = None
        payload_oi = p.get("open_interest")
        if payload_oi is not None:
            try:
                oi_value = float(payload_oi)
            except (TypeError, ValueError):
                oi_value = None
        try:
            if oi_value is None:
                raw_oi = await self.redis.raw.get(f"sentinel:crypto:oi:{asset}")
                if raw_oi:
                    oi_value = float(raw_oi)
        except Exception as _exc:
            swallowed("enrichment.enrichers.crypto._enrich_funding_rate", _exc, logger)

        direction = "positive" if funding_rate > 0 else "negative"
        annualized_carry = abs(funding_rate) * 3 * 365 * 100  # 8h periods * 365 days * 100%
        headline = (
            f"Funding rate extreme ({direction}) | {asset} | "
            f"Rate: {funding_rate:.6f} ({annualized_carry:.1f}% annualized) | "
            f"Basis: {basis_bps:.2f}bps"
        )

        tags = ["crypto", "funding_rate", asset.lower(), direction] + crypto_exposure_tags(asset)
        entity = Entity(id=asset, type=EntityType.INSTRUMENT, name=asset)

        await self.graph.producer.send(Topics.ONTOLOGY_PROPOSALS, {
            "entity_id": asset,
            "action": "MERGE_ONTOLOGY_NODE",
            "data": {"label": "CryptoAsset", "primary_domain": "financial", "confidence": anomaly}
        }, key=asset)

        return NormalizedEvent(
            event_id=raw.event_id, trace_id=raw.trace_id,
            type=EventType.CRYPTO_PERP_FUNDING,
            occurred_at=raw.occurred_at or datetime.now(timezone.utc),
            source=raw.source,
            source_reliability=baseline_reliability(raw.source),
            primary_entity=entity,
            crypto_data=CryptoData(
                # The instrument, not the asset. Entity stays the asset (BTC),
                # which is what an analyst reasons about and what everything
                # groups by; pair says which contract produced the number, so
                # BTC-USDT-SWAP and BTC-USDC-SWAP stay distinguishable without
                # fragmenting BTC into several "entities" -- which is what the
                # Binance rows did, leaving BTCUSDT, BTCUSDC and BTCUSD_PERP as
                # three separate subjects in the graph.
                pair=(p.get("pair") or asset),
                trade_type="CRYPTO_PERP_FUNDING",
                side=direction.upper(),
                price=mark_price,
                size_tokens=0.0,
                funding_rate=funding_rate,
                mark_price=mark_price,
                index_price=index_price,
                basis_bps=round(basis_bps, 4),
                open_interest=oi_value,
            ),
            headline=headline,
            tags=tags,
            anomaly_score=round(anomaly, 3),
        )

    # ── Phase 2: Open Interest Enrichment ─────────────────────────────────────

    # Funding spread at which the venues genuinely disagree, in basis points.
    #
    # The collector already thresholds at 3 bps before publishing, so anything
    # arriving here is a divergence by its own definition. This is the second
    # question -- how far past that line it is. 25 bps is a dislocation large
    # enough that the basis trade is the story.
    DIVERGENCE_FLOOR_BPS = 3.0
    DIVERGENCE_CEILING_BPS = 25.0

    async def _enrich_funding_divergence(self, raw, p):
        """Two venues disagreeing about the cost of the same perpetual.

        Funding is the price of holding a perp, and it converges across venues
        because arbitrage makes it. A persistent spread means the arbitrage is
        not happening, which is a statement about the venues -- inventory,
        withdrawal friction, someone unable to move collateral -- rather than
        about the asset. It leads venue stress and it leads liquidation
        cascades, and it is the one crypto signal that needs two exchanges to
        see at all.

        Scored from the spread rather than from the collector's own
        `divergence_score`, which is `0.40 + bps/20` -- a formula that starts at
        0.40 for a reading exactly on the publishing threshold and reaches 1.0
        at 12 bps. Carried through as a field so the two can be compared, but
        not used as the score: a detector grading its own output is the shape
        this audit has spent the most time removing.
        """
        asset = str(p.get("asset") or "").upper()
        if not asset:
            return None

        try:
            spread_bps = float(p.get("funding_spread_bps") or 0.0)
        except (TypeError, ValueError):
            return None

        span = self.DIVERGENCE_CEILING_BPS - self.DIVERGENCE_FLOOR_BPS
        anomaly = max(0.0, min(1.0, (spread_bps - self.DIVERGENCE_FLOOR_BPS) / span))

        # A message that does not name its venues is the Binance and Bybit pair.
        venue_a, venue_b = str(p.get("venue_a") or "Binance")[:20], str(p.get("venue_b") or "Bybit")[:20]
        rate_a = float(p.get("funding_rate_a", p.get("binance_funding_rate")) or 0)
        rate_b = float(p.get("funding_rate_b", p.get("bybit_funding_rate")) or 0)
        basis_pct = p.get("price_spread_pct")
        return NormalizedEvent(
            event_id=raw.event_id,
            trace_id=raw.trace_id,
            type=EventType.CRYPTO_PERP_FUNDING,
            occurred_at=raw.occurred_at or datetime.now(timezone.utc),
            source=raw.source,
            source_reliability=baseline_reliability(raw.source),
            primary_entity=Entity(id=asset, type=EntityType.INSTRUMENT, name=asset),
            headline=(
                f"{asset}: traders on two exchanges are paying different rates to hold bets "
                f"({spread_bps / 100:.3f}% apart) "
                f"({venue_a} {rate_a * 100:.4f}% vs "
                f"{venue_b} {rate_b * 100:.4f}%)"
            ),
            summary=(
                f"Cross-venue funding divergence on {asset}. Spread "
                f"{spread_bps:.2f} bps; mark-price basis {basis_pct}%. Funding "
                f"converges across venues when arbitrage is working, so a "
                f"persistent spread describes the venues rather than the asset."
            ),
            anomaly_score=anomaly,
            tags=["crypto", "funding_rate", "cross_venue_divergence", asset.lower()],
            named_entities=[asset],
        )

    async def _enrich_open_interest(self, raw, p) -> Optional[NormalizedEvent]:
        """
        Enriches open interest snapshots. Detects OI surges via dynamic z-score
        (EMA mean/variance in Redis) — no hardcoded thresholds.
        """
        asset = p.get("asset", "UNKNOWN").upper()
        oi_value = float(p.get("open_interest", 0))
        symbol = p.get("symbol", asset)

        if oi_value <= 0:
            return None

        # Dynamic z-score for OI surge detection
        oi_z = 0.0
        try:
            ema_alpha = float(os.getenv("OI_EMA_ALPHA", "0.05"))
            ema_key = f"sentinel:crypto:oi_ema:{symbol}"
            var_key = f"sentinel:crypto:oi_var:{symbol}"
            n_key = f"sentinel:crypto:oi_n:{symbol}"
            raw_mean = await self.redis.raw.get(ema_key)
            raw_var = await self.redis.raw.get(var_key)
            ema_mean = float(raw_mean) if raw_mean else oi_value
            ema_var = float(raw_var) if raw_var else 1.0
            # How many snapshots this baseline is built from. Without it the
            # second observation for a symbol is measured against a variance
            # seeded from one, and 1e-5 is not a floor -- open interest is
            # quoted in millions of contracts, so a standard deviation of
            # 0.00001 turns any ordinary drift into a z in the thousands. This
            # is what put 163 market_anomaly events at exactly 1.000.
            try:
                oi_n = int(await self.redis.raw.get(n_key) or 0)
            except (TypeError, ValueError):
                oi_n = 0
            # The floor scales with the quantity being measured, as it must for
            # a series whose absolute size varies by orders of magnitude across
            # symbols.
            std = max(ema_var ** 0.5, abs(ema_mean) * OI_MIN_CV_FLOOR, 1e-5)
            oi_z = (oi_value - ema_mean) / std if oi_n >= OI_MIN_OBSERVATIONS else 0.0
            # Update EMA
            new_mean = ema_alpha * oi_value + (1 - ema_alpha) * ema_mean
            new_var = ema_alpha * (oi_value - ema_mean) ** 2 + (1 - ema_alpha) * ema_var
            pipe = self.redis.raw.pipeline()
            pipe.set(ema_key, str(new_mean), ex=604800)
            pipe.set(var_key, str(new_var), ex=604800)
            # Counted with the same expiry as the moments it describes, so the
            # baseline and its observation count cannot disagree.
            pipe.incr(n_key)
            pipe.expire(n_key, 604800)
            await pipe.execute()
        except Exception as e:
            # EMA baseline write. Losing this silently means the open-interest
            # z-score is computed against a baseline that stopped updating --
            # the detector keeps reporting, on stale statistics.
            MetricsCollector.increment("enrichment_oi_baseline_errors_total")
            logger.warning("Open-interest baseline update failed: %s", e)

        # Only emit as anomaly if OI z-score is significant
        oi_z_threshold = float(os.getenv("OI_ZSCORE_TRIGGER", "2.0"))
        if abs(oi_z) < oi_z_threshold:
            return None

        # Fetch latest price for context
        latest_price = 0.0
        try:
            funding_raw = await self.redis.raw.get(f"sentinel:crypto:funding:{symbol}")
            if funding_raw:
                fd = json.loads(funding_raw)
                latest_price = float(fd.get("mark_price", 0))
        except Exception as _exc:
            swallowed("enrichment.enrichers.crypto._enrich_open_interest", _exc, logger)

        # A saturating ramp, not a cliff.
        #
        # This was `min(1.0, abs(oi_z) / 5.0)`, which returns exactly 1.0 for
        # every |z| at or above 5 -- so a z of 5.1 and a z of 900 were published
        # as the same number, and the top of the scale held no information at
        # all. tanh keeps the same shape where the observations live (z=2 reads
        # 0.40, z=5 reads 0.80, matching the old ramp closely) and stays ordered
        # above it: z=10 reads 0.96, z=20 reads 0.999. Never exactly 1.0,
        # because there is always something worse.
        anomaly = min(FALLBACK_MAX_SCORE, math.tanh(abs(oi_z) / OI_ANOMALY_SCALE))
        direction = "surging" if oi_z > 0 else "collapsing"
        headline = (
            f"Open interest {direction} | {asset} | "
            f"OI: {oi_value:,.0f} | Z-Score: {oi_z:.2f}"
        )

        tags = ["crypto", "open_interest", asset.lower(), direction] + crypto_exposure_tags(asset)
        entity = Entity(id=asset, type=EntityType.INSTRUMENT, name=asset)

        return NormalizedEvent(
            event_id=raw.event_id, trace_id=raw.trace_id,
            type=EventType.MARKET_ANOMALY,
            occurred_at=raw.occurred_at or datetime.now(timezone.utc),
            source=raw.source,
            source_reliability=baseline_reliability(raw.source),
            primary_entity=entity,
            crypto_data=CryptoData(
                pair=asset,
                trade_type="OPEN_INTEREST",
                side="MARKET",
                price=latest_price,
                size_tokens=0.0,
                open_interest=oi_value,
            ),
            headline=headline,
            tags=tags,
            anomaly_score=round(anomaly, 3),
        )

    # ── Existing enrichment methods ───────────────────────────────────────────

    async def _enrich_candle(self, raw, p) -> list:
        asset = p.get("asset", "UNKNOWN").upper()
        open_p = float(p.get("open", 0))
        high_p = float(p.get("high", 0))
        low_p = float(p.get("low", 0))
        close_p = float(p.get("close", 0))
        volume = float(p.get("volume", 0))
        
        if open_p == 0 or close_p == 0:
            return []
            
        ts = raw.occurred_at or datetime.now(timezone.utc)
        
        from shared.utils.candles import evaluate_multi_timeframe
        
        anomalous_frames = await evaluate_multi_timeframe(
            self.redis, self.scorer, domain="crypto", asset=asset, 
            ts=ts, open_p=open_p, high_p=high_p, low_p=low_p, close_p=close_p, volume=volume
        )
        
        events = []
        for tf, block, features, anomaly, gate_significant, frame_coverage in anomalous_frames:
            price_change_pct = features[0]
            volatility_pct = features[1]
            notional = features[2]
            
            # Watchlist & Frequency boost
            is_watched = await self.scorer.check_watchlist(asset, "wallets") or await self.scorer.check_watchlist(asset, "equities")
            w_boost = 0.15 if is_watched else 0.0
            f_boost = await self.scorer.track_frequency(asset, f"crypto_candle_{tf}m")
            # Weighted by whether the bar was big enough to have earned its rank.
            #
            # The percentile is right that a 0.27% move was the most extreme
            # thing this detector lately saw, and wrong that this means 0.991.
            # Live on 4 September: 237 of 241 market_anomaly events were crypto
            # candles at the detector's ceiling for sub-1% moves on $100-200k of
            # volume.
            anomaly = apply_materiality(anomaly, notional, "crypto_candle")
            # And by how far the price actually travelled.
            #
            # Size alone left BTCUSDT 60-min bars moving 0.47% at 0.832: bitcoin's
            # hourly volume is always material, so the size term never bit, and
            # nothing looked at the 0.47%. A percentile cannot, because every
            # neighbour it ranks against is equally small.
            anomaly = round(anomaly * move_materiality(price_change_pct * 100.0, tf), 4)
            # Headroom lift, not addition. `min(1.0, a + b)` has no notion of
            # how much room is left, so any boosted event above ~0.85 lands on
            # the ceiling and stops being distinguishable from one at 0.99.
            anomaly = lift_score(anomaly, w_boost)
            anomaly = lift_score(anomaly, f_boost, w_boost)
            
            tags = ["crypto", "market_structure", f"volatile_{tf}m_candle", asset.lower()] + crypto_exposure_tags(asset)
            # A clear rip or crash is marked, scored high enough for the rules, and said beside the indexes.
            beside = ""
            if abs(price_change_pct) * 100.0 >= crypto_topics.SHARP_MOVE_PCT:
                tags += [crypto_topics.SHARP_TAG, f"exposes:{coin_base(asset)}"]
                anomaly = max(anomaly, 0.7)
                try:
                    line = await self.redis.raw.get(crypto_topics.CONTEXT_KEY)
                    beside = ". " + (line.decode() if isinstance(line, bytes) else line) if line else ""
                except Exception as err:
                    swallowed("enrichment.crypto.market_context", err, logger)

            # The asset node, once a day, not once a bar.
            #
            # This fired on every candle for every timeframe, so BCHUSDT was
            # proposed twenty times and AVAXUSDT nineteen in a 732-message
            # sample -- re-merging a node whose label and domain never change.
            # After the wallet-edge gate this was the entire remaining 12% of
            # re-assertion on the topic.
            #
            # A day rather than six hours: an asset classification does not
            # move, and the merge is idempotent, so the only thing frequency
            # buys is Neo4j write load.
            if await self._node_merge_is_due(asset):
                await self.graph.producer.send(Topics.ONTOLOGY_PROPOSALS, {
                    "entity_id": asset,
                    "action": "MERGE_ONTOLOGY_NODE",
                    "data": {"label": "CryptoAsset", "primary_domain": "financial", "confidence": anomaly}
                }, key=asset)
            
            entity = Entity(id=asset, type=EntityType.INSTRUMENT, name=asset)
            rose = block["close"] >= block["open"]
            headline = (
                f"{'🟢' if rose else '🔴'} {asset} {'rose' if rose else 'fell'} {abs(price_change_pct) * 100:.2f}% "
                f"in {window_words(tf)} on ${notional/1e6:.1f}M of trading "
                f"(it swung {volatility_pct*100:.2f}% from low to high)"
            ) + beside
    
            events.append(NormalizedEvent(
                # One id per bar, not one per batch.
                #
                # This inherited `raw.event_id` inside a loop that emits one
                # event per OHLCV bar, so six XRPUSDT observations at six
                # different times carried one identity. Live over seven days:
                # 20,302 coinbase_candles rows under 12,246 ids. Derived rather
                # than random, so reprocessing the same bar yields the same id.
                event_id=derive_event_id(raw.event_id, asset, tf, candle_observation_ts(block, tf)),
                trace_id=raw.trace_id,
                type=EventType.MARKET_ANOMALY,
                # The bar's close, not its open.
                #
                # This carried start_ts, so a 240-minute bar was four hours old
                # the instant it closed and a 30-minute bar half an hour. Live
                # on 4 September that produced a median apparent "ingest lag" of
                # 1,146s and a p95 of 3,100s for market_anomaly, with 63% of
                # candle events already more than fifteen minutes old at
                # collection -- while publication was in fact steady at 9-18 a
                # minute. Every freshness and staleness decision in the platform
                # reads this field, so the number it carries has to be when the
                # observation became available, not when the window it describes
                # began. The window itself is still recoverable: the timeframe
                # is on the event and in its tags.
                occurred_at=candle_observation_ts(block, tf),
                source=raw.source,
                source_reliability=baseline_reliability(raw.source),
                primary_entity=entity,
                crypto_data=CryptoData(
                    pair=asset, 
                    trade_type=f"OHLCV_{tf}M_BAR",
                    side="MARKET",
                    price=block["close"],
                    size_tokens=block["volume"],
                    open_price=block["open"],
                    high_price=block["high"],
                    low_price=block["low"],
                    close_price=block["close"],
                    # Computed at the top of this loop and printed into the
                    # headline; carried now so a rule can select on it.
                    change_pct_bar=round(price_change_pct * 100.0, 4),
                ),
                headline=headline,
                tags=tags,
                anomaly_score=anomaly,
            ))
            
        return events

    def _enrich_flow(self, raw, p) -> Optional[NormalizedEvent]:
        """An exchange flow or a sanctioned wallet's transfer. Its subject is the coin, not an address, so the rules can join it."""
        flow = str(p.get("flow"))
        notional, amount = float(p.get("notional_usd") or 0.0), float(p.get("amount") or 0.0)
        coin = coin_base(str(p.get("asset") or "BTC"))
        size = _notional_score(notional)
        anomaly = max(0.8 if flow == wallet_flows.SANCTIONED else 0.5, size)
        tags = ["crypto", coin.lower(), "whale_transfer", flow, f"exposes:{coin}"] + crypto_exposure_tags(coin)
        return NormalizedEvent(
            event_id=raw.event_id, trace_id=raw.trace_id, type=EventType.CRYPTO_TRANSFER,
            occurred_at=raw.occurred_at or datetime.now(timezone.utc), source=raw.source,
            source_reliability=baseline_reliability(raw.source),
            primary_entity=Entity(id=coin, type=EntityType.INSTRUMENT, name=coin),
            crypto_data=CryptoData(pair=coin, trade_type="WHALE_TRANSFER", side="TRANSFER",
                                   price=_implied_price(notional, amount), size_tokens=amount, notional_usd=notional),
            headline=wallet_flows.headline(flow, str(p.get("flow_party") or "an exchange"), notional, coin),
            tags=tags, anomaly_score=round(anomaly, 3),
        )

    async def _enrich_whale_transfer(self, raw, p) -> Optional[NormalizedEvent]:
        """Processes large on-chain token/coin movements (whale transfers)."""
        if p.get("flow"):
            return self._enrich_flow(raw, p)
        wallet = p.get("receiver_wallet", "UNKNOWN")
        sender = p.get("sender_wallet", "UNKNOWN")
        asset = p.get("asset", "UNKNOWN").upper()
        is_suspect = p.get("is_suspect_wallet", False)

        try:
            notional = float(p.get("notional_usd", 0))
        except (ValueError, TypeError):
            notional = 0.0

        # The token count, as distinct from what it was worth.
        try:
            token_amount = float(p.get("amount") or 0.0)
        except (ValueError, TypeError):
            token_amount = 0.0

        # Size and provenance are separate signals and are no longer conflated.
        #
        # `notional < 1_000_000 and not is_suspect` meant a transfer from a
        # watched wallet skipped the size test entirely, so a 50 USDC movement
        # was published as "SUSPECT Whale Transfer" at CRITICAL. Because
        # notional/50_000_000 is ~0 at that size, every such event scored
        # 0 + 0.4 + boosts = exactly 0.75 regardless of amount -- 51,771 crypto
        # transfers in 24 hours, indistinguishable from one another and from a
        # genuine nine-figure move.
        is_whale = notional >= WHALE_NOTIONAL_USD

        # Provenance is interesting; provenance at dust size is not. A watched
        # wallet paying gas is not an event, and treating it as one is what put
        # a siren on a $0 transfer.
        is_alertable = notional >= _ALERT_FLOOR_USD

        # Log-scaled, because transfer sizes span nine orders of magnitude.
        # Linear scaling gave a $5M move a score of 0.05 -- less than the noise
        # floor -- while only a $50M+ move registered at all.
        size_score = _notional_score(notional)

        # Initialised before the branch, not inside it.
        #
        # The event is built after both arms, so a trail defined only in the
        # promoted arm is a NameError on the baseline path -- which is most
        # transfers. The baseline arm has a derivation of its own worth showing
        # anyway: a size score and the ceiling that holds it down.
        trail = [ScoreAdjustment(reason="notional_size_score", delta=round(float(size_score), 6))]

        if not is_whale and not (is_suspect and is_alertable):
            anomaly = round(record_cap(size_score, 0.35, "unpromoted_transfer_ceiling", trail), 4)
            tags = ["crypto", "transfer", "baseline_data"]
            # The provenance still travels with the event even when it is not
            # promoted; a reader filtering for watched wallets still finds it.
            #
            # Named distinctly from the promoted case. Carrying "baseline_data"
            # and "suspect_wallet" in the same tag list -- which 248 of 248
            # sampled transfers did -- reads as the pipeline asserting that the
            # event is routine and that its counterparty is suspect at the same
            # time, and gives a reader no way to tell a dust movement from a
            # promoted one by its tags.
            if is_suspect:
                tags.append("suspect_wallet_below_threshold")
            headline = f"Transfer: {_money(notional)} {asset}"
        else:
            anomaly = size_score
            suspect_spent = 0.0
            if is_suspect:
                # A watched counterparty is a reason to look, not a verdict, and
                # it lifts the size signal rather than overwriting it. `max()`
                # here flattened every transfer under $1M onto the same number.
                anomaly = lift_and_record(
                    anomaly, _SUSPECT_LIFT_WEIGHT, 0.0, "suspect_counterparty", trail
                )
                suspect_spent = _SUSPECT_LIFT_WEIGHT

            is_w_sender = await self.scorer.check_watchlist(sender, "wallets") if sender != "UNKNOWN" else False
            is_w_receiver = await self.scorer.check_watchlist(wallet, "wallets") if wallet != "UNKNOWN" else False
            w_boost = 0.15 if (is_w_sender or is_w_receiver) else 0.0
            f_boost = await self.scorer.track_frequency(wallet, "crypto_transfer")
            anomaly = lift_and_record(anomaly, w_boost, suspect_spent, "watchlisted_wallet", trail)
            anomaly = round(
                lift_and_record(
                    anomaly, f_boost, suspect_spent + w_boost, "transfer_frequency", trail
                ),
                4,
            )

            # The lifts must not carry it past the ceiling the size score
            # already respects.
            #
            # _notional_score is bounded by FALLBACK_MAX_SCORE, deliberately, so
            # that a nine-figure transfer is not called certain. Three lifts
            # then stack on top of it -- suspect counterparty, watchlist,
            # frequency -- and a $354.65M WBTC movement from a watched wallet
            # came back at exactly 1.000. Measured over 24 hours: 33 transfers
            # at 1.000 and 124 above the cap, every one of them a large transfer
            # tagged suspect_wallet, which is to say the ceiling held for the
            # evidence and was lost to the corroboration.
            anomaly = round(record_cap(anomaly, FALLBACK_MAX_SCORE, "notional_score_ceiling", trail), 4)

            tags = ["crypto", asset.lower()]
            tags.append("whale_transfer" if is_whale else "watched_wallet_transfer")
            if is_suspect:
                tags.append("suspect_wallet")

            # The label states which signal fired. Calling a $50 movement a
            # whale transfer is simply untrue, and it trained the reader to
            # ignore the word.
            kind = "Whale Transfer" if is_whale else "Watched Wallet Transfer"
            headline = f"{'🚨 ' if is_suspect else ''}{kind}: {_money(notional)} {asset}"

            # Watch the counterparty, never the venue.
            #
            # This previously added any address receiving over $5M, which an
            # exchange hot wallet clears every few minutes. Once watched, every
            # later transfer to it was an alert -- so the system promoted the
            # addresses it should ignore and then alerted on the traffic it had
            # promoted them for. 19,251 events in a day came from one such loop.
            if notional > 5_000_000 and not await is_infrastructure(self.redis, wallet):
                try:
                    await self.redis.raw.sadd("sentinel:watched:wallets", wallet)
                except Exception as e:
                    logger.error(f"Redis connection failed while saving wallet {wallet[:6]}: {e}")

            if sender != "UNKNOWN" and wallet != "UNKNOWN":
                # New edges, and edges whose weight has moved. Not every transfer.
                #
                # This proposed the sender->receiver link on every transfer, so a
                # pair that trades repeatedly re-asserted an edge the graph
                # already held. Measured on 800 consecutive proposals: 510
                # distinct edges, 36.3% re-assertion, one wallet pair proposed
                # thirty-nine times -- and the ontology topics were moving faster
                # than the enriched events feeding them (780/min and 247/min
                # against 281/min), for 430,527 relationships in total.
                #
                # Suppressing outright would lose the signal: `weight` is this
                # transfer's anomaly, so a large movement on a known edge is
                # exactly what should still be reported. So the rule is the edge
                # being new, or the weight having risen materially since the last
                # time it was proposed -- which keeps the informative
                # re-assertions and drops the ones that say nothing.
                if WALLET_GRAPH_ENABLED and await self._edge_is_worth_proposing(sender, wallet, anomaly):
                    await self.graph.producer.send(Topics.ONTOLOGY_PROPOSALS, {
                        "entity_id": sender,
                        "action": "LINK_ENTITY",
                        # The relationship this actually is. Recorded as RELATED_TO,
                        # this was three quarters of every edge in the graph and
                        # said only that two addresses had something to do with
                        # each other.
                        # Both ends are wallets, and only one said so.
                        #
                        # `target_label` was set and `source_label` was not, so
                        # the receiver became a `:Wallet` and the sender fell
                        # back to `:Entity` -- on an edge whose two endpoints
                        # are, by construction, both Ethereum addresses. Half of
                        # every transfer was rebuilding the untyped mass that
                        # 255,677 nodes were just relabelled out of, at 1,455
                        # fallbacks and climbing.
                        "data": {
                            "target_id": wallet,
                            "source_label": "Wallet",
                            "target_label": "Wallet",
                            "relation_type": "TRANSACTED_WITH",
                            "weight": anomaly,
                        }
                    }, key=sender)

        # Which side of this transfer is an actor?
        #
        # The receiver was used unconditionally, which made the busiest
        # addresses on the chain the busiest entities in the system: the top ten
        # addresses carried 40.4% of all transfers in a day, led by an exchange
        # hot wallet with 19,251. "Somebody deposited to Binance" names no one.
        await note_counterparty(self.redis, wallet, sender)
        await note_counterparty(self.redis, sender, wallet)
        primary_wallet, both_infra = await choose_primary(self.redis, sender, wallet)
        if both_infra:
            tags.append("infrastructure_flow")
        if is_null_address(wallet) or is_null_address(sender):
            # A transfer to the zero address is a burn and one from it is a
            # mint. Both are supply mechanics rather than anybody's decision.
            tags.append("token_supply_event")

        entity = Entity(
            id=primary_wallet, type=EntityType.WALLET, name=f"Wallet_{primary_wallet[:6]}"
        )

        return NormalizedEvent(
            event_id=raw.event_id, trace_id=raw.trace_id,
            type=getattr(EventType, "CRYPTO_TRANSFER", EventType.CRYPTO_TRANSFER), 
            occurred_at=raw.occurred_at or datetime.now(timezone.utc),
            source=raw.source,
            source_reliability=baseline_reliability(raw.source),
            primary_entity=entity,
            crypto_data=CryptoData(
                pair=asset,
                # The label the payload carries has to agree with the one the
                # headline carries. Every transfer was written as
                # WHALE_TRANSFER -- 6,960 in an hour, from a size of 0.00 to
                # 356,965,122 -- so anything filtering on it received the dust
                # as well, which is the whole population.
                trade_type="WHALE_TRANSFER" if is_whale else "TRANSFER",
                side="TRANSFER",
                # Real values, all of which the collector was already sending
                # and this enricher was throwing away.
                #
                # size_tokens held the USD notional, and price was pinned to 1.0
                # to make that arithmetic self-consistent. It is defensible for
                # a stablecoin and wrong for anything else: WBTC came through at
                # price 1.0000 on 180 events, understating the position by five
                # orders of magnitude, and a reader taking "size_tokens" to mean
                # tokens was misled on every asset.
                price=_implied_price(notional, token_amount),
                size_tokens=token_amount if token_amount else notional,
                notional_usd=notional,
            ),
            headline=headline,
            tags=tags,
            anomaly_score=round(anomaly, 3),
            # The five steps that produced that number. This path had no
            # breakdown to carry -- it runs no detector, so there is no coverage
            # or sub-score -- but it has a derivation, and the derivation is
            # what /explain exists to show.
            score_adjustments=trail,
        )

    async def _enrich_liquidation(self, raw, p) -> Optional[NormalizedEvent]:
        # Honour the switch that claims to govern this path.
        if not await self.flags.is_enabled("crypto_liquidations"):
            return None
        """Processes forced closures of leveraged positions on centralized exchanges."""
        asset = p.get("asset", "UNKNOWN")
        side = p.get("side", "UNKNOWN")
        
        try:
            notional = float(p.get("notional_usd", 0))
            price = float(p.get("price", 0))
            qty = float(p.get("size_tokens", 0))
        except (ValueError, TypeError):
            return None

        is_baseline = notional < 500_000
        multiple = p.get("baseline_multiple")

        if multiple is not None:
            # A five-minute burst already judged against its own asset and
            # side (shared/utils/liquidations.py). Scored on that, not on a
            # dollar scale written for Binance-wide single orders, under which
            # a $3M OKX burst at six times normal scored 0.12.
            from shared.utils.liquidations import burst_score
            anomaly = burst_score(float(multiple))
            tags = ["crypto", "liquidation", "liquidation_burst", asset.lower(), side.lower()] + crypto_exposure_tags(asset)
            headline = (
                f"Liquidation burst ({side}): ${notional/1e6:.2f}M {asset} in "
                f"{p.get('window_minutes', 5)}m, {float(multiple):.1f}x normal"
            )
            self.scorer.record_hawkes_event("crypto")
        elif is_baseline:
            anomaly = 0.1
            tags = ["crypto", "liquidation", "baseline_data"]
            headline = f"Forced sale of {asset} bets: ${notional:,.2f}"
        else:
            anomaly = min(1.0, notional / 10_000_000 * 0.4)
            tags = ["crypto", "liquidation", asset.lower(), side.lower()] + crypto_exposure_tags(asset)
            headline = f"Forced sale of {asset} bets ({side.lower()}): ${notional/1e6:.1f}M"
            
            # Liquidation events are the strongest Hawkes excitation source:
            # crypto liquidation cascades → tradfi anomaly intensity spikes
            self.scorer.record_hawkes_event("crypto")

        await self.graph.producer.send(Topics.ONTOLOGY_PROPOSALS, {
            "entity_id": asset,
            "action": "MERGE_ONTOLOGY_NODE",
            "data": {"label": "CryptoAsset", "primary_domain": "financial", "confidence": anomaly}
        }, key=asset)
        
        # Attach latest funding rate and OI context to liquidation events
        funding_rate = None
        basis_bps = None
        oi_value = None
        try:
            asset_upper = asset.upper()
            # Try common Binance symbol formats dynamically
            for sym_candidate in [asset_upper, asset_upper.replace("USDT", "") + "USDT"]:
                funding_raw = await self.redis.raw.get(f"sentinel:crypto:funding:{sym_candidate}")
                if funding_raw:
                    fd = json.loads(funding_raw)
                    funding_rate = fd.get("funding_rate")
                    basis_bps = fd.get("basis_bps")
                    break
            for sym_candidate in [asset_upper, asset_upper.replace("USDT", "") + "USDT"]:
                oi_raw = await self.redis.raw.get(f"sentinel:crypto:oi:{sym_candidate}")
                if oi_raw:
                    oi_value = float(oi_raw)
                    break
        except Exception as _exc:
            swallowed("enrichment.enrichers.crypto._enrich_liquidation", _exc, logger)

        entity = Entity(id=asset, type=EntityType.INSTRUMENT, name=asset)

        return NormalizedEvent(
            event_id=raw.event_id, trace_id=raw.trace_id,
            type=getattr(EventType, "CRYPTO_LIQUIDATION", EventType.CRYPTO_LIQUIDATION),
            occurred_at=raw.occurred_at or datetime.now(timezone.utc),
            source=raw.source,
            source_reliability=baseline_reliability(raw.source),
            primary_entity=entity,
            crypto_data=CryptoData(
                pair=asset,
                trade_type="LIQUIDATION",
                side=side,
                price=price,
                size_tokens=qty,
                funding_rate=funding_rate,
                basis_bps=basis_bps,
                open_interest=oi_value,
            ),
            headline=headline,
            tags=tags,
            anomaly_score=round(anomaly, 3),
        )