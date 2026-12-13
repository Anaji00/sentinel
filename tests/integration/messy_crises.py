"""Crises as they arrive: late, repeated, named loosely, and out of order.

`scripts/replay_crisis.py` hands tidy inputs to single functions. These run the shipped correlation rules, evaluating on every
event as it lands (as the live service does), so a finding here means an alert would really have been raised.

Each `Beat.minutes_before` is when the thing happened; the list order is when the platform heard about it.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import List, Sequence

from shared.models.events import EntityType
from shared.utils import cross_asset
from shared.utils.headline_mapping import map_headline, mapping_tags
from shared.utils.osint_bridges import text_exposure_tags
from shared.utils.prediction_exposure import commodity_tags
from tests.integration.market_scenarios import Beat, InMemoryRedis, RecordingDB, _as_row, _event, install_shipped_rules

HOUR, DAY = 60.0, 24 * 60.0


@dataclass
class Crisis:
    name: str
    mess: str                       # what is untidy about how it arrives
    beats: Sequence[Beat]           # in arrival order
    quiet: bool = False             # True: nothing here should be said


def _b(kind: str, entity: str, ago: float, anomaly: float, headline: str = "", **kw) -> Beat:
    return Beat(kind, entity, ago, anomaly, headline=headline or f"{entity} {kind}", **kw)


# These build what the live pipeline sends: tags come from the same functions the enrichers call, so a story the real code
# cannot place is not placed here either.
def _news(subject: str, ago: float, anomaly: float, headline: str) -> Beat:
    tags = mapping_tags(map_headline(headline)) + text_exposure_tags(headline)
    return _b("headline", subject, ago, anomaly, headline, entity_type=EntityType.UNKNOWN, tags=tags)


def _fund(fund: str, ago: float, move: float) -> Beat:
    symbol, headline, tags = cross_asset.describe(fund, move)
    limit = cross_asset.threshold(fund, None if fund in cross_asset.COUNTRY_FUNDS else 0.016)
    return _b("market_anomaly", symbol, ago, cross_asset.anomaly_score(move, min(limit, abs(move))), headline,
              entity_type=EntityType.INSTRUMENT, move_pct=move, tags=tags, source=cross_asset.SOURCE)


def _dark(mmsi: str, ago: float, headline: str) -> Beat:
    return _b("vessel_dark", mmsi, ago, 0.7, headline, entity_type=EntityType.VESSEL, region="Iranian Territorial",
              tags=["maritime", "dark_vessel", "iranian_territorial", "exposes:CL=F", "exposes:BZ=F"])


def _sale(ticker: str, ago: float, headline: str, *extra: str) -> Beat:
    return _b("insider_trade", ticker, ago, 0.57, headline, source="sec_form4",
              tags=["tradfi", "insider_trade", "open_market_sale", *extra])


def _odds(slug: str, ago: float, question: str) -> Beat:
    return _b("prediction_market_trade", slug, ago, 0.8, question, entity_type=EntityType.PREDICTION_MARKET,
              tags=["prediction_market", "odd_shift", "probability_spike", *commodity_tags(question)])


CRISES: List[Crisis] = [
    Crisis("bank run", "the news lands after the price, and twice", [
        _b("options_flow", "ZNB", 1.5 * DAY, 0.62, "ZNB puts 14x average", source="alpaca_options"),
        _b("market_anomaly", "ZNB", 3 * HOUR, 0.84, "ZNB -31% premarket", move_pct=-31, source="alpaca"),
        _b("headline", "ZNB", 2 * HOUR, 0.71, "Zenith Bank faces deposit outflows, sources say", source="rss"),
        _b("headline", "ZNB", 100, 0.66, "Zenith Bank faces deposit outflows - report", source="gdelt"),
    ]),
    Crisis("drug rejection", "the filing arrives last", [
        _b("options_flow", "BIOQ", 1.5 * DAY, 0.64, "BIOQ puts ahead of decision date", source="alpaca_options"),
        _b("market_anomaly", "BIOQ", 5 * HOUR, 0.88, "BIOQ -58%", move_pct=-58, source="alpaca"),
        _b("headline", "BIOQ", 4 * HOUR, 0.72, "FDA declines to approve BIOQ therapy"),
        _b("filing", "BIOQ", 1 * HOUR, 0.55, "BIOQ 8-K: complete response letter", source="sec_edgar"),
    ]),
    Crisis("short-seller report", "lower-case ticker from one feed", [
        _b("headline", "acme", 6 * HOUR, 0.74, "Short seller alleges fabricated revenue at Acme"),
        _b("options_flow", "ACME", 5 * HOUR, 0.66, source="alpaca_options"),
        _b("market_anomaly", "ACME", 4 * HOUR, 0.86, "ACME -27%", move_pct=-27),
    ]),
    Crisis("accounting restatement", "filing and move hours apart, no news at all", [
        _b("filing", "RSTA", 20 * HOUR, 0.67, "RSTA 8-K item 4.02 non-reliance", source="sec_edgar"),
        _b("market_anomaly", "RSTA", 2 * HOUR, 0.79, "RSTA -19%", move_pct=-19),
    ]),
    Crisis("payments company breach", "the breach is a cyber record under the company's name", [
        _b("breach_detected", "PAYX", 9 * HOUR, 0.72, "Ransomware group lists PayX data", entity_name="PayX Holdings"),
        _b("headline", "PAYX", 7 * HOUR, 0.6, "PayX confirms security incident"),
        _b("market_anomaly", "PAYX", 5 * HOUR, 0.76, "PAYX -11%", move_pct=-11),
    ]),
    Crisis("airline grounding", "regulator first, then price; no ticker on the first report", [
        _b("headline", "SKYA", 8 * HOUR, 0.7, "FAA grounds fleet of SKYA after incident", named_entities=["SKYA", "FAA"]),
        _b("market_anomaly", "SKYA", 6 * HOUR, 0.8, "SKYA -13%", move_pct=-13),
    ]),
    Crisis("chip export ban", "one policy headline, several names moving", [
        _b("headline", "NVDA", 5 * HOUR, 0.82, "US bans advanced AI chip exports, NVDA and AMD affected",
           named_entities=["NVDA", "AMD", "BIS"]),
        _b("market_anomaly", "NVDA", 4 * HOUR, 0.79, "NVDA -8%", move_pct=-8),
        _b("market_anomaly", "AMD", 4 * HOUR, 0.77, "AMD -9%", move_pct=-9),
        _b("options_flow", "NVDA", 3 * HOUR, 0.6),
    ]),
    Crisis("pipeline explosion", "the fire is reported before the price moves", [
        _news("Druzhba pipeline", 4 * HOUR, 0.78, "Explosion reported on Druzhba pipeline"),
        _fund("USO", 3 * HOUR, 6.0),
    ]),
    Crisis("tanker strike in Hormuz", "two hulls go dark, then oil, then headlines", [
        _dark("636012345", 10 * HOUR, "Tanker dark in Hormuz"),
        _dark("538004321", 8 * HOUR, "Second tanker dark in Hormuz"),
        _fund("BNO", 5 * HOUR, 5.0),
    ]),
    Crisis("airspace closure before a strike", "several aircraft divert, nothing printed yet", [
        _b("flight_anomaly", "ae01ce", 40, 0.66, "Transport diverting", entity_type=EntityType.AIRCRAFT, region="Persian Gulf"),
        _b("flight_anomaly", "ae04d7", 25, 0.64, "Tanker aircraft orbiting", entity_type=EntityType.AIRCRAFT, region="Persian Gulf"),
        _b("flight_anomaly", "ae11f2", 5, 0.69, "Surveillance aircraft on station", entity_type=EntityType.AIRCRAFT, region="Persian Gulf"),
    ]),
    Crisis("stablecoin depeg", "exchange reserves and price from different feeds", [
        _b("crypto_transfer", "USDX", 6 * HOUR, 0.8, "USDX reserves fall", entity_type=EntityType.INSTRUMENT),
        _b("market_anomaly", "USDX", 4 * HOUR, 0.85, "USDX trades at 0.91", entity_type=EntityType.INSTRUMENT, move_pct=-9.0),
        _b("headline", "USDX", 3 * HOUR, 0.7, "USDX loses its peg"),
    ]),
    Crisis("supplier fire", "the customer moves a day later", [
        _b("headline", "SUPP", 20 * HOUR, 0.75, "Fire halts SUPP main plant"),
        _b("market_anomaly", "SUPP", 18 * HOUR, 0.82, "SUPP -16%", move_pct=-16),
    ]),
    Crisis("insiders sell, then the gap", "Form 4s filed late and out of order", [
        _b("market_anomaly", "LATE", 2 * HOUR, 0.83, "LATE -22% on guidance", move_pct=-22),
        _sale("LATE", 5 * DAY, "LATE CEO sale, filed late"),
        _sale("LATE", 6 * DAY, "LATE CFO sale, filed late"),
        _b("options_flow", "LATE", 3 * DAY, 0.63, "LATE puts"),
    ]),
    Crisis("war odds jump", "the market moves before any headline", [
        _odds("will-israel-strike-iran-by-friday", 6 * HOUR, "Will Israel strike Iran by Friday?"),
        _fund("USO", 4 * HOUR, 4.0),
    ]),
    Crisis("sovereign default", "the story names a country, the price is its fund", [
        _news("Argentina", 7 * HOUR, 0.82, "Argentina halts debt payments"),
        _fund("ARGT", 5 * HOUR, -12.0),
    ]),
    Crisis("noise: unrelated busy names", "two loud things with nothing in common", [
        _b("headline", "AAAA", 5 * HOUR, 0.8, "AAAA wins award"),
        _b("market_anomaly", "BBBB", 4 * HOUR, 0.82, "BBBB +9%", move_pct=9),
        _b("options_flow", "CCCC", 3 * HOUR, 0.6),
    ], quiet=True),
    Crisis("noise: one story copied", "the same quiet headline from five feeds", [
        _b("headline", "COPY", h * HOUR, 0.22, "COPY names new director", source=s)
        for h, s in ((5, "rss"), (4.5, "gdelt"), (4, "benzinga"), (3.5, "seekingalpha"), (3, "yahoo"))
    ], quiet=True),
]


async def replay(crisis: Crisis) -> dict:
    """Every event in arrival order; returns {rule_id: how many times it fired}."""
    from services.correlation.event_store import EventStore
    from services.correlation.main import evaluate_dynamic_rules

    install_shipped_rules()
    now = datetime.now(timezone.utc)
    store = EventStore(redis_client=InMemoryRedis(), db_client=RecordingDB([]))
    fired: dict = {}
    for beat in crisis.beats:
        event = _event(beat, now - timedelta(minutes=10))
        for cluster in await evaluate_dynamic_rules(event, store):
            fired[cluster.rule_id] = fired.get(cluster.rule_id, 0) + 1
        store._db.rows.append(_as_row(event))
        await store.add_event(event)
    return fired
