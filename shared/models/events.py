from __future__ import annotations
import re
import uuid
from datetime import datetime, timezone
from enum import Enum
from typing import Optional, List, Dict, Any, Literal
from pydantic import BaseModel, Field, field_validator, model_validator
import json


# What a graph edge is worth when nothing rated it.
#
# One concept had four values: GraphTriple.confidence defaulted to 0.8, so a
# relationship the model declined to rate was stored as 80% confident; the
# knowledge-graph parser fell back to 0.8 again when the value would not cast;
# and three Cypher reads then substituted their own -- coalesce(r.confidence,
# 0.5) in the quant engine and the edge validator, coalesce(r.confidence, 0.8)
# in the graph API. The same unrated edge was therefore 0.8 or 0.5 depending on
# who asked.
#
# 0.5 is the honest one. An edge nobody scored carries no information about its
# own reliability, and 0.8 is an assertion the system never earned -- it also
# sits above most thresholds that gate on confidence, so an unrated edge was
# outranking rated ones.
UNRATED_EDGE_CONFIDENCE: float = 0.5

def _utcnow() -> datetime:
    return datetime.now(timezone.utc)

class EventType(str, Enum):
    VESSEL_POSITION = "vessel_position"
    VESSEL_DARK = "vessel_dark"
    VESSEL_STS = "vessel_sts"
    VESSEL_SPOOF = "vessel_spoof"
    VESSEL_STATIC = "vessel_static"
    FLIGHT_POSITION = "flight_position"
    FLIGHT_DARK = "flight_dark"
    FLIGHT_ANOMALY = "flight_anomaly"
    OPTIONS_FLOW = "options_flow"
    DARK_POOL = "dark_pool"
    FUTURES_COT = "futures_cot"
    PRICE_ANOMALY = "price_anomaly"
    INSIDER_TRADE = "insider_trade"
    INSIDER_CLUSTER = "insider_cluster"
    FILING = "filing"
    THIRTEEN_F = "thirteen_f"
    REGULATORY_EVENT = "regulatory_event"
    SUPPLY_CHAIN_METRIC = "supply_chain_metric"
    EQUITY_BLOCK = "equity_block"          
    CRYPTO_TRADE = "crypto_trade"          
    MARKET_CANDLE = "market_candle"        
    MARKET_ANOMALY = "market_anomaly"      
    HEADLINE = "headline"
    SOCIAL_SIGNAL = "social_signal"
    NARRATIVE_CLUSTER = "narrative_cluster"
    BREACH_DETECTED = "breach_detected"
    INFRA_EXPOSED = "infra_exposed"
    BGP_ANOMALY = "bgp_anomaly"
    RANSOMWARE = "ransomware"
    CLIMATE_STRESS = "climate_stress"
    INFRASTRUCTURE = "infrastructure"
    SPORTS_LINE_MOVEMENT = "sports_line_movement"
    PREDICTION_MARKET_TRADE = "prediction_market_trade"
    CRYPTO_LIQUIDATION = "crypto_liquidation"
    CRYPTO_PERP_FUNDING = "crypto_perp_funding"
    EARNINGS_REPORT = "earnings_report"
    EARNINGS_SURPRISE = "earnings_surprise"
    MACRO_RELEASE = "macro_release"
    # A trading signal from a family the reaction study has proven
    # (services/agents/signal_engine.py), never from an unmeasured one.
    TRADE_SIGNAL = "trade_signal"
    # A notable alternative-data reading (shared/utils/altdata_events.py). Context only: see CONTEXT_ONLY_TYPES.
    ALT_DATA_READING = "alt_data_reading"
    CUSTOM = "custom"
    CRYPTO_TRANSFER = "crypto_transfer"
    PREDICTION_MARKET = "prediction_market"
    VULNERABILITY = "vulnerability"
    INFRASTRUCTURE_DEGRADED = "infrastructure_degraded"

class EntityType(str, Enum):
    VESSEL = "vessel"
    AIRCRAFT = "aircraft"
    COMPANY = "company"
    PERSON = "person"
    COUNTRY = "country"
    INSTRUMENT = "instrument"
    INFRASTRUCTURE = "infrastructure"
    MEDIA_SOURCE = "media_source"
    VULNERABILITY = "vulnerability"
    WALLET = "wallet"
    # A prediction-market contract. These were typed INSTRUMENT because the
    # enum had no member for them, which is how a Polymarket slug came to sit
    # in the same identifier space as a stock ticker and inherit its casing
    # rule. They are not tickers and they do not behave like them.
    PREDICTION_MARKET = "prediction_market"
    UNKNOWN = "unknown"

class AlertTier(str, Enum):
    WATCH = "WATCH"
    ALERT = "ALERT"
    ELEVATED = "ELEVATED"
    INTELLIGENCE = "INTELLIGENCE"
    CRITICAL = "CRITICAL"


#: How a tier is stored. `correlations.alert_tier` is an integer column.
#:
#: The mapping lived only inside `event_store._persist`, so anything reading the
#: column had to know it by heart. The signal-attribution spec did not, and
#: compared the integer against the enum's name:
#:
#:     "sql": "c.alert_tier = 'CRITICAL'"
#:     -> invalid input syntax for type integer: "CRITICAL"
#:
#: That signal has been unmeasurable since it was written, and reported as a
#: malformed predicate rather than as a missing mapping, so the report said
#: "not measurable" where the truth was "nobody wrote this down twice the same
#: way". Ordered, so a comparison can be `>=` as well as `=`.
ALERT_TIER_DB_VALUE: dict[str, int] = {
    AlertTier.WATCH.value: 1,
    AlertTier.ALERT.value: 2,
    AlertTier.ELEVATED.value: 3,
    AlertTier.INTELLIGENCE.value: 4,
    AlertTier.CRITICAL.value: 5,
}

class ScenarioStatus(str, Enum):
    HYPOTHESIS = "hypothesis"
    CONFIRMED = "confirmed"
    DENIED = "denied"
    DEVELOPING = "developing"

class ResolutionSignal(BaseModel):
    """One observable, in a form the tracker can go and look for.

    These were free text, and that is why nothing resolved honestly. Matching
    any keyword over four characters fired on 89% of signals -- 271 of 303
    measured against 48 hours of events -- because a sentence like "Significant
    price movements on cryptocurrency exchanges" contains words that appear in
    tens of thousands of position-telemetry headlines. Requiring every keyword
    drops that to 2.3%, which stops the calibration being fed noise without
    making the signal checkable: it never named anything specific enough.

    `entity` is what turns a text search into an indexed lookup. A signal that
    cannot name one is not an observable.

    Lives here rather than beside the generator because the persisted
    ScenarioHypothesis needs the same type. Defining it in the service and not
    in the model is precisely what broke scenario generation for half an hour:
    the model emitted the right structure and the Scenario it was mapped into
    still declared List[str].
    """
    entity: str = ""
    observable: str = ""
    # Constrained here too, not only in the generator's subclass. Leaving the
    # persisted type an open str let a hand-edited row or a future producer put
    # "greater_than" in the field: as_text() renders it verbatim and every
    # consumer switching on the four known values falls through its default.
    comparator: Literal["above", "below", "occurs", "absent"] = "occurs"
    threshold: Optional[float] = None
    unit: Optional[str] = None

    @model_validator(mode="before")
    @classmethod
    def _accept_legacy_text(cls, data: Any) -> Any:
        """Signals already in the table are bare sentences.

        Hundreds of scenarios were stored before this type existed. They load
        with no entity -- which is honest, since they never named one, and is
        why they resolve so rarely.
        """
        if isinstance(data, str):
            return {"entity": "", "observable": data}
        return data

    def as_text(self) -> str:
        bound = ""
        if self.threshold is not None:
            bound = f" {self.comparator} {self.threshold}{self.unit or ''}"
        return f"{self.entity}: {self.observable}{bound}".strip(": ").strip()


class ScenarioHypothesis(BaseModel):
    label: str
    probability: int
    mechanism: str
    beneficiaries: List[str]
    watch_signals: List[ResolutionSignal]
    deny_signals: List[ResolutionSignal]
    time_horizon: str

# ── Canonical entity identifiers ──────────────────────────────────────────────
#
# primary_entity_id is one TEXT column holding six identifier namespaces, and
# until now no rule said how any of them was spelled. tradfi wrote upper-cased
# tickers; crypto upper-cased assets on most paths and not on one; wallet
# addresses arrived EIP-55 mixed-case straight from the RPC; Polymarket slugs
# were lowercase kebab; maritime wrote a numeric MMSI. Two writers describing
# the same thing produced two different identities, so a reader comparing with
# `=` matched or missed depending on which collector happened to write the row.
#
# The rule lives here, on the model every producer already constructs, rather
# than in each of the nineteen call sites -- and because it is applied at
# construction it reaches Redis keys and Neo4j node ids too, not only Postgres.
#
# Case is not cosmetic in every namespace, which is why this is keyed off the
# entity type rather than applied uniformly:

# Identifier spaces with a conventional upper-case form: tickers, CVE ids, ISO
# country codes, AS numbers.
_UPPERCASE_ID_TYPES = frozenset({
    EntityType.INSTRUMENT,
    EntityType.COMPANY,
    EntityType.VULNERABILITY,
    EntityType.COUNTRY,
    EntityType.INFRASTRUCTURE,
})

# Lower-case: an Ethereum address's checksum casing is a validation artifact
# carried by the same 40 hex characters, not part of the identity -- the same
# wallet written two ways is one wallet. ICAO24 transponder addresses are hex
# too and conventionally lower.
_LOWERCASE_ID_TYPES = frozenset({
    EntityType.WALLET,
    EntityType.AIRCRAFT,
})

# Left exactly as written: these identifiers are human names, where case
# carries meaning and there is no canonical upper form. Folding "Reuters" to
# "REUTERS" would destroy information to solve a problem these types do not
# have, since nothing generates them twice with different casing.
_PRESERVE_CASE_ID_TYPES = frozenset({
    EntityType.PERSON,
    EntityType.MEDIA_SOURCE,
    # A venue mints these and we quote them back verbatim. Polymarket issues a
    # lowercase kebab slug, Kalshi an upper-case ticker, and both are used as
    # written for Redis keys -- sentinel:prediction:outcomes:{slug},
    # sentinel:kalshi:watched_tickers. Imposing a casing here would rewrite the
    # database's copy of an identifier while every other store kept the venue's,
    # which is the split this whole rule exists to close. There is nothing to
    # canonicalise: the venue already did it.
    EntityType.PREDICTION_MARKET,
    EntityType.UNKNOWN,
})

_NON_DIGIT_RE = re.compile(r"\D")
_WHITESPACE_RE = re.compile(r"\s+")

# A trailing parenthetical holding nothing but a number, a price or a percentage.
#
# Identifiers were being built from prose, so a quoted value rode along inside
# one: the graph holds "SI=F ($59.06)", "SI=F ($50.78)" and "SI=F" as three
# separate nodes for one silver future. An identifier containing a mutable value
# is not an identifier -- it mints a new identity every time the value moves,
# which fragments an instrument's history across as many nodes as it had prices.
#
# Deliberately narrow. It matches "($59.06)", "(12.5%)" and "(-3)", and leaves
# "(finorion)" and "(Class A)" alone, because those distinguish one entity from
# another rather than describing its state at a moment.
# Square brackets too. The parenthetical form was the one observed in the live
# graph and the one this was written for; a producer that reaches for the other
# bracket mints the same fragmented identities, and the reason to strip it is
# identical.
_DECORATIVE_VALUE_RE = re.compile(r"\s*[\(\[]\s*[-+]?[$€£¥]?\s*[\d][\d.,]*\s*%?\s*[\)\]]\s*$")


def canonical_entity_id(raw: Any, entity_type: "EntityType" = None) -> str:
    """The one spelling of an identifier, given what it identifies.

    Exported so the Redis and Neo4j writers can key on the same value the
    database will hold. Anything it cannot improve it returns unchanged: an
    unrecognised type, an empty string, or a vessel id carrying no digits are
    all left alone rather than mangled into something new.
    """
    if raw is None:
        return raw
    text = _WHITESPACE_RE.sub(" ", str(raw).strip())
    # Stripped before any casing rule, and for every type: a price is not part
    # of a name, a ticker, or a wallet address.
    text = _DECORATIVE_VALUE_RE.sub("", text).strip()
    if not text:
        return text

    if entity_type in _PRESERVE_CASE_ID_TYPES:
        return text
    if entity_type in _LOWERCASE_ID_TYPES:
        return text.lower()
    if entity_type == EntityType.VESSEL:
        # MMSI and IMO are numeric. Some feeds decorate them ("MMSI:311000123",
        # "IMO 9321483"), and the digits are the identity. A value carrying no
        # digits at all is not one of those and is left as written rather than
        # reduced to an empty string.
        digits = _NON_DIGIT_RE.sub("", text)
        return digits or text.upper()
    if entity_type in _UPPERCASE_ID_TYPES:
        return text.upper()
    return text


def entity_cache_key(namespace: str, raw: Any, entity_type: "EntityType" = None) -> str:
    """A Redis key scoped to an entity, spelled the one canonical way.

    Postgres was brought under canonical_entity_id by putting the rule on the
    Entity model, but a key built from a raw payload string never constructs
    that model and so never picks the rule up. `sentinel:earnings:{symbol}` is
    written by the tradfi collector and read by two other services, none of
    which normalise -- so a writer and a reader disagreeing about casing simply
    miss each other, silently, with the data sitting right there.

    Passing every entity-scoped key through here closes the third store. The
    default type is INSTRUMENT because that is what almost every such key is
    scoped to; pass the real type where it is something else.
    """
    canonical = canonical_entity_id(raw, entity_type or EntityType.INSTRUMENT)
    return f"{namespace}:{canonical}"


# Graph labels are the only type information a Neo4j writer has: it holds a
# label like "Wallet" where the rest of the system holds an EntityType.
#
# Unmapped labels fall through to UNKNOWN, which preserves the string -- the
# safe answer when we cannot say what kind of identifier we are holding.
_LABEL_TO_ENTITY_TYPE = {
    "company": EntityType.COMPANY,
    "cryptoasset": EntityType.INSTRUMENT,
    "instrument": EntityType.INSTRUMENT,
    # Commodity, Index and MacroFactor are instruments too, and were missing
    # here only because nothing ever produced them: all three labels had a
    # RANGE index and zero nodes, with crude oil and QQQ stored as `:Company`.
    # Without these entries they would fall to UNKNOWN, which returns an
    # identifier exactly as written -- and an identifier whose spelling depends
    # on its producer is how `0x...` and `0X...` became 6,366 and 139,047
    # separate nodes for the same addresses.
    "commodity": EntityType.INSTRUMENT,
    "index": EntityType.INSTRUMENT,
    "etf": EntityType.INSTRUMENT,
    "exchange": EntityType.INSTRUMENT,
    "macrofactor": EntityType.INSTRUMENT,
    "vessel": EntityType.VESSEL,
    "aircraft": EntityType.AIRCRAFT,
    "wallet": EntityType.WALLET,
    "vulnerability": EntityType.VULNERABILITY,
    "autonomoussystem": EntityType.INFRASTRUCTURE,
    "infrastructure": EntityType.INFRASTRUCTURE,
    "port": EntityType.INFRASTRUCTURE,
    "chokepoint": EntityType.INFRASTRUCTURE,
    "airport": EntityType.INFRASTRUCTURE,
    "prefix": EntityType.INFRASTRUCTURE,
    "country": EntityType.COUNTRY,
    "person": EntityType.PERSON,
    "mediasource": EntityType.MEDIA_SOURCE,
    "predictionmarket": EntityType.PREDICTION_MARKET,
}


def graph_node_id(raw: Any, label: str = "Entity") -> str:
    """The node id for an entity, spelled the way the database spells it.

    Lives here rather than beside one writer because it has two callers that
    must agree, and when it had one the other went on doing something else.
    The graph supervisor was corrected to use this rule; the knowledge-graph
    engine, which *produces* the proposals the supervisor consumes, went on
    calling `.upper()` first. Measured on the live graph:

        0X... (uppercased)   139,047 nodes
        0x... (as written)     6,366 nodes

    and the same address present under both spellings.

    WALLET lower-cases, so had these been labelled `Wallet` the rule would have
    undone the damage. They are labelled `Entity`, which maps to UNKNOWN, and
    UNKNOWN returns the string exactly as given -- the right answer when we
    cannot say what kind of identifier we hold, and the reason the mangling
    became permanent. A generic label and a producer that pre-mangles; neither
    half does this alone, which is why fixing the writer did not fix it.
    """
    entity_type = _LABEL_TO_ENTITY_TYPE.get(str(label or "").strip().lower(), EntityType.UNKNOWN)
    return canonical_entity_id(raw, entity_type)


class Entity(BaseModel):
    id: str
    type: EntityType = EntityType.UNKNOWN
    name: Optional[str] = None
    flags: List[str] = Field(default_factory=list) 
    country_code: Optional[str] = None
    metadata: Dict[str, Any] = Field(default_factory=dict)

    @model_validator(mode="after")
    def _canonicalize_identity(self) -> "Entity":
        """Normalises `id` at construction, without changing what is displayed.

        `mode="after"` and not a field_validator on `id`, because the rule needs
        `type` and `id` is declared first -- a field validator would run before
        `type` had been set and would silently fall through to the default.

        `name` is filled from the identifier as it was written whenever the
        producer supplied none. Several call sites pass only an id and rely on
        db_writer falling back to it for the display name; canonicalising in
        place without this would turn "Apple Inc" into "APPLE INC" on screen,
        which is a regression in the one place a person actually reads.
        """
        canonical = canonical_entity_id(self.id, self.type)
        if canonical != self.id:
            if not self.name:
                self.name = self.id
            self.id = canonical
        return self

    def is_flagged(self) -> bool:
        return len(self.flags) > 0
    def has_flag(self, flag: str) -> bool:
        return flag in self.flags
    
class VesselData(BaseModel):
    mmsi: Optional[str] = None
    imo: Optional[str] = None
    latitude: Optional[float] = None
    longitude: Optional[float] = None
    speed_knots: Optional[float] = None
    heading: Optional[int] = None
    course_over_ground: Optional[float] = None
    nav_status: Optional[str] = None
    destination: Optional[str] = None
    eta: Optional[str] = None
    vessel_type: Optional[str] = None
    flag_state: Optional[str] = None
    cargo_type: Optional[int] = None
    length_meters: Optional[float] = None
    draught: Optional[float] = None
    gap_hours: Optional[float] = None
    last_seen_region: Optional[str] = None

class FlightData(BaseModel):
    icao24: Optional[str] = None
    callsign: Optional[str] = None
    origin_country: Optional[str] = None
    baro_altitude_m: Optional[float] = None
    geo_altitude_m: Optional[float] = None
    velocity_ms: Optional[float] = None
    true_track: Optional[float] = None
    vertical_rate: Optional[float] = None
    on_ground: Optional[bool] = None
    squawk: Optional[str] = None
    aircraft_type: Optional[str] = None
    operator: Optional[str] = None
    registration: Optional[str] = None

# DECLARED, NOT SOURCED.
#
# BettingData and RegulatoryData are complete models attached to NormalizedEvent
# that nothing in the platform populates and nothing reads: no collector
# produces a sportsbook line or a Federal Register action, so `betting_data` and
# `regulatory_data` are None on every event ever written.
#
# Kept rather than deleted -- they are a coherent design for feeds this platform
# could plausibly add, and removing them would lose that. Labelled, because an
# unlabelled optional field on the central event model reads as a capability:
# the next person to write a query against betting_data would find an empty
# column and have no way to tell "no sports events happened" from "this was
# never wired up". SupplyChainData was in exactly this state until the freight
# collector's output was routed to an enricher that builds it.
#
# Wiring either one means adding a collector and an enricher branch, not
# changing anything here.
class BettingData(BaseModel):
    matchup: Optional[str] = None
    market_type: Optional[str] = None
    selection: Optional[str] = None
    implied_probability: Optional[float] = None
    american_odds: Optional[int] = None
    sharp_book_deviation: Optional[float] = None

class PredictionMarketData(BaseModel):
   market_id: str
   question: str
   outcome: str
   shares_traded: float
   price_usd: float
   liquidity_pool_size: Optional[float] = None
   notional_usd: Optional[float] = None
   yes_bid: Optional[float] = None
   no_bid: Optional[float] = None
   yes_probability: Optional[float] = None
   no_probability: Optional[float] = None
   ticker: Optional[str] = None
   total_volume: Optional[float] = None
   resolution_date: Optional[str] = None
   category: Optional[str] = None
   outcome_prices: Optional[dict] = None
   probability_delta_24h: Optional[float] = None
   joined_trades: Optional[int] = None   # set on an order made of this many trades, which are stored too: leave it out of any sum of money
   taker_side: Optional[str] = None      # BUY or SELL: what the trader who set the trade off did with `outcome`. Stored from 1 Jan 2027; nothing reads it

   @property
   def price(self) -> float:
       return self.price_usd

class CryptoData(BaseModel):
    # See FinancialData.change_pct_bar: the crypto candle enricher computes the
    # same `price_change_pct`, prints it into the same kind of headline, and
    # dropped it in the same place.

    pair: str
    trade_type: str
    side: str
    price: float 
    open_price: Optional[float] = None
    high_price: Optional[float] = None
    low_price: Optional[float] = None
    close_price: Optional[float] = None
    change_pct_bar: Optional[float] = None
    size_tokens: float

    # What the transfer was worth, as distinct from how many tokens moved.
    #
    # size_tokens carried the USD notional and price was pinned to 1.0 to keep
    # that self-consistent -- defensible for a stablecoin and wrong for
    # everything else. WBTC came through at price 1.0000 on 180 events. With
    # both fields present, each can mean what its name says.
    notional_usd: Optional[float] = None

    leverage: Optional[float] = None
    funding_rate: Optional[float] = None
    mark_price: Optional[float] = None
    index_price: Optional[float] = None
    basis_bps: Optional[float] = None
    open_interest: Optional[float] = None
    market_microstructure: Optional['MarketMicrostructure'] = None

class FinancialData(BaseModel):
    ticker: Optional[str] = None
    instrument_type: Optional[str] = None
    side: Optional[str] = None
    trade_type: Optional[str] = None
    strike: Optional[float] = None
    expiry: Optional[str] = None
    premium_usd: Optional[float] = None
    # The dollar value of an equity trade or bar.
    #
    # The model had only premium_usd, which is what an *option* costs, so the
    # tradfi enricher wrote an equity block's dollar value there and
    # notional_usd stayed null on every equity_block event -- 480 of 480 in a
    # 40-minute sample. Consumers reading the obvious field saw nothing and had
    # to know to look in the options field instead; RadarAgent still carries a
    # comment explaining that workaround.
    notional_usd: Optional[float] = None
    volume: Optional[int] = None

    # How far it moved, as a percentage, on the record rather than in the prose.
    #
    # `price_change_pct` is computed for every candle in the tradfi and crypto
    # enrichers, reaches the headline string and the anomaly score, and stopped
    # there. Both open and close were stored, so a determined reader could
    # recover the bar's own move -- but only that bar's, and only by dividing
    # two fields that nothing said were meant to be divided.
    #
    # The cost was in the rule DSL. A correlation clause can select on
    # `min_anomaly`, which answers "was this unusual for this instrument", and
    # had no way to express "moved a lot" -- so a rule about a repricing had to
    # be written as a rule about unusualness and hope the two agreed. They do
    # not: a thin name moving 0.4% on ten times its normal volume scores higher
    # than a mega-cap down 9%.
    #
    # Three fields because one number cannot separate two different days. A
    # name up 6% that gapped 7% and was sold from the open is not the name that
    # ground 6% higher through the session.
    change_pct_bar: Optional[float] = None
    change_pct_day: Optional[float] = None
    gap_pct: Optional[float] = None

    open_interest: Optional[int] = None
    implied_volatility: Optional[float] = None
    underlying_price: Optional[float] = None
    open_price: Optional[float] = None
    close_price: Optional[float] = None
    high_price: Optional[float] = None
    low_price: Optional[float] = None
    exchange: Optional[str] = None
    volume_oi_ratio: Optional[float] = None
    # The statistic a volume anomaly was actually judged on.
    #
    # The quant radar computes a z-score, announces it to the console
    # ("RADAR ANOMALY DETECTED: SGOV | Volume: ... | Z-Score: ..."), and had
    # nowhere to store it -- so across 676 events in 24 hours the number that
    # decided each one existed only in a log line, and nothing downstream could
    # tell a z of 2.1 from a z of 9.0. Same shape as the cascade's flashpoint
    # index: measured, then written into prose.
    z_score: Optional[float] = None
    otm_percentage: Optional[float] = None
    option_type: Optional[str] = None
    # Earnings calendar fields (Phase 4)
    earnings_report_date: Optional[str] = None
    earnings_session: Optional[str] = None
    eps_estimate: Optional[float] = None
    eps_actual: Optional[float] = None
    eps_surprise_pct: Optional[float] = None
    revenue_estimate: Optional[float] = None
    revenue_actual: Optional[float] = None
    # Reference data fields (Phase 2)
    sector: Optional[str] = None
    industry: Optional[str] = None
    index_membership: List[str] = Field(default_factory=list)
    market_cap_tier: Optional[str] = None

class MacroReleaseData(BaseModel):
    indicator: str                # e.g., "CPI", "CORE_CPI", "NFP", "UNEMPLOYMENT", "FOMC_RATE_DECISION", "GDP", "ISM_MANUFACTURING_PMI", "PCE", "CORE_PCE"
    country: str = "US"
    period: Optional[str] = None  # e.g., "2026-07" or "Q2-2026"
    actual: Optional[float] = None
    forecast: Optional[float] = None # expected / consensus
    previous: Optional[float] = None # prior release
    surprise: Optional[float] = None # actual - forecast
    surprise_pct: Optional[float] = None
    unit: Optional[str] = None    # "%", "k", "bps", "index"
    impact_bias: Optional[str] = None # "HAWKISH", "DOVISH", "INFLATIONARY", "DISINFLATIONARY", "EXPANSIONARY", "CONTRACTIONARY"
    raw_source: Optional[str] = None

class FilingData(BaseModel):
    ticker: Optional[str] = None
    cik: Optional[str] = None
    company_name: Optional[str] = None
    form_type: str = "8-K"
    filing_date: Optional[str] = None
    report_date: Optional[str] = None
    acceptance_time: Optional[str] = None
    items: List[str] = Field(default_factory=list)
    primary_doc_url: Optional[str] = None
    accession_number: Optional[str] = None
    is_material_8k: bool = False
    description: Optional[str] = None

class ThirteenFPosition(BaseModel):
    ticker: Optional[str] = None
    cusip: Optional[str] = None
    issuer_name: str
    class_title: Optional[str] = "COM"
    market_value_usd: float = 0.0
    shares: float = 0.0
    weight_pct: float = 0.0
    change_type: str = "MAINTAINED"  # "NEW", "INCREASED", "DECREASED", "EXITED"
    change_pct: Optional[float] = 0.0

class ThirteenFData(BaseModel):
    filer_id: str
    filer_name: str
    manager_name: Optional[str] = None
    cik: str
    report_period: str
    total_value_usd: float = 0.0
    holdings_count: int = 0
    top_holdings: List[ThirteenFPosition] = Field(default_factory=list)
    new_positions_count: int = 0
    exited_positions_count: int = 0
    filing_url: Optional[str] = None

# DECLARED, NOT SOURCED.
#
# BettingData and RegulatoryData are complete models attached to NormalizedEvent
# that nothing in the platform populates and nothing reads: no collector
# produces a sportsbook line or a Federal Register action, so `betting_data` and
# `regulatory_data` are None on every event ever written.
#
# Kept rather than deleted -- they are a coherent design for feeds this platform
# could plausibly add, and removing them would lose that. Labelled, because an
# unlabelled optional field on the central event model reads as a capability:
# the next person to write a query against betting_data would find an empty
# column and have no way to tell "no sports events happened" from "this was
# never wired up". SupplyChainData was in exactly this state until the freight
# collector's output was routed to an enricher that builds it.
#
# Wiring either one means adding a collector and an enricher branch, not
# changing anything here.
class RegulatoryData(BaseModel):
    agency: str
    action_type: str = "RULE"  # "RULE", "PROPOSED_RULE", "NOTICE", "EXECUTIVE_ORDER", "TARIFF"
    title: str
    document_number: Optional[str] = None
    publication_date: Optional[str] = None
    effective_date: Optional[str] = None
    affected_sectors: List[str] = Field(default_factory=list)
    affected_tickers: List[str] = Field(default_factory=list)
    cfr_references: List[str] = Field(default_factory=list)
    regulation_url: Optional[str] = None

class SupplyChainData(BaseModel):
    index_name: str
    category: str = "FREIGHT"
    current_value: float = 0.0
    previous_value: Optional[float] = None
    change_14d_pct: Optional[float] = None
    route_corridor: Optional[str] = None
    vessel_class: Optional[str] = None
    anomaly_flag: bool = False

    # The tickers a move in this index actually reaches.
    #
    # `collector-macro/freight.py` has always attached this -- ZIM, MATX, SBLK,
    # GOGL, DAC, CAT, VALE, NUE, CL=F -- and the model had no field for it, so
    # the enricher built SupplyChainData from seven named arguments and the list
    # went no further than the raw payload.
    #
    # It is the only thing in a freight event that names something tradeable.
    # The event's primary entity is the index itself (BDI, FBX_GLOBAL, HARPEX),
    # which is not an equity or a crypto major, so the quant engine drops every
    # one of them at its supported-asset gate. 4,219 freight events have been
    # stored and not one has reached the financial reasoning tier.
    exposed_equities: List[str] = Field(default_factory=list)

class SecurityData(BaseModel):
    breach_type: Optional[str] = None
    affected_org: Optional[str] = None
    record_count: Optional[int] = None
    data_types: List[str] = Field(default_factory=list)
    source_url: Optional[str] = None
    cve_id: Optional[str] = None
    cvss_score: Optional[float] = None
    exposure_type: Optional[str] = None

    # Three fields the frontend has always read and the server has never sent.
    #
    # `CyberIntelligencePanel` counts KEV events with
    # `filter(e => e.security_data?.cisa_kev).length` -- a headline number that
    # was structurally always zero on a platform that ingests the CISA
    # known-exploited-vulnerability catalogue. Always zero reads as "nothing
    # being actively exploited right now", which is the most reassuring
    # possible wrong answer.
    #
    # The same panel renders `sd.asn` as a badge and in its "IP / ASN" detail
    # row. A BGP event's whole subject is an AS number and the enricher has it
    # in hand, with no field to put it in. The row was not blank, which is
    # worse: `_process_bgp` passed the announced prefix as `ip_address`, so
    # "IP / ASN" showed a CIDR block under a label naming neither, while the
    # AS number sat in the headline beside it.
    #
    # `route_leak_prefix` is where a prefix belongs -- the frontend has always
    # declared the field -- and the panel's own tab is called "BGP ROUTE LEAKS".
    #
    # None of these is new information. Each was known at enrichment and had
    # nowhere to go.
    cisa_kev: Optional[bool] = None
    asn: Optional[str] = None
    ransomware_group: Optional[str] = None
    route_leak_prefix: Optional[str] = None
    ip_address: Optional[str] = None
    port: Optional[int] = None

class ScoreAdjustment(BaseModel):
    """Records a single step in anomaly score derivation for provenance tracking."""
    reason: str
    delta: float

class AnomalyBreakdown(BaseModel):
    """Dimensional anomaly sub-scores — gives agents structured reasoning inputs."""
    composite_score: float = 0.0

    # None, not 0.0, for a dimension this event's scorer did not measure.
    #
    # `/explain/event/{id}` builds its waterfall from whichever of these is not
    # None, and defaulting them to 0.0 made every one of them look measured. An
    # economic-calendar event sets only `volatility_z_score` and rendered four
    # more dimensions at zero beside it; a tradfi block trade sets volume and
    # cross-domain and rendered spatial and temporal the same way. A bar
    # labelled "Spatial Dispersion 0.0" on an equity trade is not a small
    # number, it is a claim that a measurement was taken and found nothing.
    #
    # This is the distinction the rest of this model already keeps between
    # absence and zero -- `coverage_fraction` below is Optional for exactly the
    # same reason, and both `_coverage_of` implementations return None rather
    # than 0.0 so an event from a path that does not report it is not penalised
    # for a field it never had.
    spatial_score: Optional[float] = None
    temporal_score: Optional[float] = None
    # The score as a probability, fitted to what followed this producer's
    # events (shared/utils/score_calibration.py): the chance the stock's next
    # session moves twice its usual amount, and that against the base rate.
    calibrated_p_big_move: Optional[float] = None
    calibrated_lift: Optional[float] = None
    volume_z_score: Optional[float] = None
    volatility_z_score: Optional[float] = None
    cross_domain_correlation_score: Optional[float] = None
    ewma_volatility: Optional[float] = None
    is_significant: bool = False
    domain: str = "temporal"
    # What backed the composite score, carried onto the event.
    #
    # The detectors began reporting coverage and nothing read it: a 0.4 from a
    # warm-up curve and a 0.4 from a full percentile window arrived downstream
    # as the same number, so the reporting half of that repair was done and the
    # ranking half was not. It could not be read because it stopped at the
    # scorer's return value and never reached the event.
    #
    # `fraction` is how much of the history the estimator wanted was available;
    # `basis` names which estimator produced the number -- "percentile",
    # "warmup_curve", "shingle_warmup", "cold_start". A fraction of 0.0 means
    # the score measured nothing and should not outrank one that did.
    coverage_fraction: Optional[float] = None
    coverage_basis: Optional[str] = None

class MarketMicrostructure(BaseModel):
    """Quantitative market metrics computed at enrichment time."""
    ewma_volatility: Optional[float] = None
    realized_volatility: Optional[float] = None
    parkinson_volatility: Optional[float] = None
    order_flow_imbalance: Optional[float] = None
    vwap: Optional[float] = None
    twap: Optional[float] = None
    kyle_lambda: Optional[float] = None
    amihud_illiquidity: Optional[float] = None
    realized_skewness: Optional[float] = None
    hurst_exponent: Optional[float] = None
    bid_ask_spread: Optional[float] = None

class CrossDomainSignal(BaseModel):
    """Pre-computed related signal from another domain, attached at enrichment time."""
    event_id: str
    event_type: str
    domain: str
    entity_id: str
    entity_name: Optional[str] = None
    headline: Optional[str] = None
    anomaly_score: float = 0.0
    occurred_at: Optional[datetime] = None
    region: Optional[str] = None

import hashlib

def compute_payload_hash(payload: Any) -> str:
    if isinstance(payload, dict):
        payload_str = json.dumps(payload, sort_keys=True, default=str)
    elif isinstance(payload, (str, bytes)):
        payload_str = payload if isinstance(payload, str) else payload.decode("utf-8", errors="ignore")
    else:
        payload_str = str(payload)
    return hashlib.sha256(payload_str.encode("utf-8")).hexdigest()

class RawIngestEnvelope(BaseModel):
    source_id: str = "unknown"
    ingest_timestamp: str = Field(default_factory=lambda: datetime.now(timezone.utc).isoformat())
    payload_hash: str = Field(default_factory=str)
    payload: Dict[str, Any] = Field(default_factory=dict)

    @model_validator(mode="before")
    @classmethod
    def _populate_envelope(cls, data: Any) -> Any:
        if isinstance(data, dict):
            # Accept source or source_id
            if "source_id" not in data and "source" in data:
                data["source_id"] = str(data["source"])
            elif "source_id" not in data:
                data["source_id"] = "unknown"

            # Accept payload or raw_payload
            if "payload" not in data and "raw_payload" in data:
                data["payload"] = data["raw_payload"]
            elif "payload" not in data:
                data["payload"] = {}

            # Handle ingest_timestamp / collected_at
            if "ingest_timestamp" not in data:
                cat = data.get("collected_at")
                if isinstance(cat, datetime):
                    data["ingest_timestamp"] = cat.isoformat()
                elif cat:
                    data["ingest_timestamp"] = str(cat)
                else:
                    data["ingest_timestamp"] = datetime.now(timezone.utc).isoformat()
            elif isinstance(data["ingest_timestamp"], datetime):
                data["ingest_timestamp"] = data["ingest_timestamp"].isoformat()

            # Compute payload_hash if empty/missing
            if not data.get("payload_hash"):
                data["payload_hash"] = compute_payload_hash(data.get("payload", {}))

        return data

class RawEvent(BaseModel):
    event_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    trace_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    source: str = "unknown"
    type: Optional[str] = "custom"
    collected_at: datetime = Field(default_factory=_utcnow)
    occurred_at: Optional[datetime] = None
    financial_data: Optional[Dict[str, Any]] = None
    raw_payload: Dict[str, Any] = Field(default_factory=dict)
    envelope: Optional[RawIngestEnvelope] = None

    @model_validator(mode="before")
    @classmethod
    def _ensure_envelope_and_sync(cls, data: Any) -> Any:
        if isinstance(data, dict):
            raw_env = data.get("envelope")
            if isinstance(raw_env, RawIngestEnvelope):
                env_dict = raw_env.model_dump()
            elif isinstance(raw_env, dict):
                env_dict = raw_env
            else:
                env_dict = None

            source_val = data.get("source") or data.get("source_id")
            if not source_val and env_dict:
                source_val = env_dict.get("source_id") or env_dict.get("source")
            if not source_val:
                source_val = "unknown"
            data["source"] = source_val

            payload_val = data.get("raw_payload") if "raw_payload" in data else data.get("payload")
            if payload_val is None and env_dict:
                payload_val = env_dict.get("payload") or env_dict.get("raw_payload")
            if payload_val is None:
                payload_val = {}
            data["raw_payload"] = payload_val

            cat_val = data.get("collected_at")
            if isinstance(cat_val, str):
                try:
                    cat_val = datetime.fromisoformat(cat_val)
                    data["collected_at"] = cat_val
                except ValueError:
                    cat_val = _utcnow()
                    data["collected_at"] = cat_val
            elif not cat_val and env_dict and env_dict.get("ingest_timestamp"):
                try:
                    cat_val = datetime.fromisoformat(env_dict["ingest_timestamp"])
                    data["collected_at"] = cat_val
                except ValueError:
                    cat_val = _utcnow()
                    data["collected_at"] = cat_val
            elif not cat_val:
                cat_val = _utcnow()
                data["collected_at"] = cat_val

            env_source = data.get("source_id") or source_val
            env_ts = data.get("ingest_timestamp")
            if isinstance(env_ts, datetime):
                env_ts = env_ts.isoformat()
            elif not env_ts and isinstance(cat_val, datetime):
                env_ts = cat_val.isoformat()
            elif not env_ts:
                env_ts = datetime.now(timezone.utc).isoformat()

            env_hash = data.get("payload_hash") or (env_dict.get("payload_hash") if env_dict else None) or compute_payload_hash(payload_val)

            data["envelope"] = RawIngestEnvelope(
                source_id=env_source,
                ingest_timestamp=env_ts,
                payload_hash=env_hash,
                payload=payload_val
            )

        return data

    @property
    def source_id(self) -> str:
        return self.envelope.source_id if self.envelope else self.source

    @property
    def ingest_timestamp(self) -> str:
        return self.envelope.ingest_timestamp if self.envelope else self.collected_at.isoformat()

    @property
    def payload_hash(self) -> str:
        return self.envelope.payload_hash if self.envelope else compute_payload_hash(self.raw_payload)


class HeadlineFact(BaseModel):
    """One thing a headline says happened (shared/utils/headline_facts.py)."""
    what: str                                  # headline_facts.KINDS
    who: Optional[str] = None                  # as the headline words it
    ticker: Optional[str] = None               # when `who` is a listed company
    direction: Optional[str] = None            # "up", "down", or None when the kind has none
    status: str = "happened"                   # "happened", "planned", "possible" or "denied"


class HeadlineNumber(BaseModel):
    value: float
    unit: str                                  # "pct", "bp", "count" or a currency code
    text: str


class HeadlineMemory(BaseModel):
    """What the last days of headlines already held of this one (shared/utils/story_memory.py)."""
    kind: str                                  # "new", "update" (a known story with something new in it) or "repeat"
    thread_id: str                             # event id of the first remembered report; a story keeps it for days, story_id for hours
    earlier_id: Optional[str] = None           # the closest earlier report that is a stored event
    hours_since: Optional[float] = None        # since the latest earlier report
    reports: int = 1                           # headlines of the story still remembered, this one included
    added: List[str] = Field(default_factory=list)                # what this one states that the earlier ones did not
    new_words: Optional[float] = None          # share of its wording, by weight, that the earlier reports did not use


class HeadlineStory(BaseModel):
    """What a headline states, stored beside it. A record, except that an alert rule reads `tone` with NEWS_NEEDS_A_MOVE=1 (shared/utils/news_move.py)."""
    facts: List[HeadlineFact] = Field(default_factory=list)
    numbers: List[HeadlineNumber] = Field(default_factory=list)
    tone: Optional[int] = None                 # -1, 0 or 1 for the subject; None when the headline gives no reading
    memory: Optional[HeadlineMemory] = None
    company_check: Optional[Dict[str, List[str]]] = None          # {"today": [...], "table": [...]} where the two name readers differ


class NormalizedEvent(BaseModel):
    event_id: str = Field(default_factory=lambda: str(uuid.uuid4())) 
    trace_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    type: EventType
    occurred_at: datetime 
    collected_at: datetime = Field(default_factory=_utcnow)
    source: str
    source_reliability: float = 1.0
    primary_entity: Entity
    related_entities: List[Entity] = Field(default_factory=list)
    latitude: Optional[float] = None
    longitude: Optional[float] = None
    altitude_ft: Optional[float] = None
    region: Optional[str] = None
    country_code: Optional[str] = None
    headline: Optional[str] = None
    summary: Optional[str] = None
    url: Optional[str] = None
    language: Optional[str] = "en"
    vessel_data: Optional[VesselData] = None
    flight_data: Optional[FlightData] = None
    financial_data: Optional[FinancialData] = None
    security_data: Optional[SecurityData] = None
    betting_data: Optional[BettingData] = None
    prediction_market_data: Optional[PredictionMarketData] = None
    crypto_data: Optional[CryptoData] = None
    macro_data: Optional[MacroReleaseData] = None
    filing_data: Optional[FilingData] = None
    thirteen_f_data: Optional[ThirteenFData] = None
    regulatory_data: Optional[RegulatoryData] = None
    supply_chain_data: Optional[SupplyChainData] = None

    # Independent corroboration of this claim across sources, when it is the
    # kind of event that can be corroborated (news, OSINT). Distinct from
    # source_reliability, which is the source's historical record: a reliable
    # outlet reporting alone and four outlets agreeing are different situations
    # and an analyst needs to tell them apart.
    corroboration: Optional[Dict[str, Any]] = None
    # The source's own readings that no other field carries (shared/utils/source_details.py); stored in events.source_details.
    source_fields: Optional[Dict[str, Any]] = None
    # The event id of the first report of this headline's story, shared by every later one; None is unknown (shared/utils/corroboration.py).
    story_id: Optional[str] = None
    story: Optional[HeadlineStory] = None
    tags: List[str] = Field(default_factory=list) 
    named_entities: List[str] = Field(default_factory=list) 
    sentiment: Optional[float] = None
    anomaly_score: float = 0.0
    anomaly_breakdown: Optional[AnomalyBreakdown] = None
    market_microstructure: Optional[MarketMicrostructure] = None
    cross_domain_signals: List[CrossDomainSignal] = Field(default_factory=list)
    correlation_ids: List[str] = Field(default_factory=list)
    score_adjustments: List['ScoreAdjustment'] = Field(default_factory=list)

    @field_validator("anomaly_score")
    @classmethod
    def validate_anomaly_score(cls, v):
        if not (0.0 <= v <= 1.0):
            raise ValueError("anomaly_score must be between 0.0 and 1.0")
        return v

    def to_tuple(self) -> tuple:
        pe = self.primary_entity
        # FIXED: Enforce Pydantic V2 compatability `.model_dump_json()` over `.json()`
        return (
            self.event_id, 
            self.type.value, 
            self.occurred_at, 
            self.collected_at,
            self.source, 
            float(self.source_reliability),
            pe.id if pe else None, 
            pe.type.value if pe else EntityType.UNKNOWN.value,
            pe.name if pe else None, 
            pe.flags if pe and pe.flags else [],
            self.longitude, 
            self.latitude,
            self.region, 
            self.country_code, 
            self.headline, 
            self.summary, 
            self.url,
            json.dumps(self.vessel_data.model_dump(mode='json')) if self.vessel_data else None,
            json.dumps(self.flight_data.model_dump(mode='json')) if self.flight_data else None,
            json.dumps(self.financial_data.model_dump(mode='json')) if self.financial_data else None,
            json.dumps(self.security_data.model_dump(mode='json')) if self.security_data else None,
            json.dumps(self.betting_data.model_dump(mode='json')) if self.betting_data else None,
            json.dumps(self.prediction_market_data.model_dump(mode='json')) if self.prediction_market_data else None,
            json.dumps(self.crypto_data.model_dump(mode='json')) if self.crypto_data else None,
            self.tags, 
            self.named_entities, 
            float(self.sentiment) if self.sentiment is not None else None, 
            float(self.anomaly_score),
            self.correlation_ids,
            self.trace_id
        )

    def is_physical(self) -> bool:
        return self.type in [
            EventType.VESSEL_POSITION, EventType.VESSEL_DARK, EventType.VESSEL_STS,
            EventType.FLIGHT_POSITION, EventType.FLIGHT_DARK, EventType.FLIGHT_ANOMALY,
        ]

    def is_financial(self) -> bool:
        return self.type in [
            EventType.OPTIONS_FLOW, EventType.DARK_POOL, EventType.FUTURES_COT,
            EventType.PRICE_ANOMALY, EventType.INSIDER_TRADE, EventType.EQUITY_BLOCK,             
            EventType.CRYPTO_TRADE, EventType.MARKET_CANDLE, EventType.MARKET_ANOMALY,           
            EventType.CRYPTO_LIQUIDATION, EventType.PREDICTION_MARKET_TRADE, EventType.CRYPTO_TRANSFER,
            EventType.CRYPTO_PERP_FUNDING, EventType.EARNINGS_REPORT, EventType.EARNINGS_SURPRISE,
            EventType.MACRO_RELEASE, EventType.TRADE_SIGNAL,
        ]
    
    def to_summary(self) -> str:
        parts = [f"[{self.type.value}]", f"src: {self.source}"]
        if self.primary_entity.name: parts.append(f"entity:{self.primary_entity.name}")
        if self.region: parts.append(f"region:{self.region}")
        if self.headline: parts.append(f"headline:{self.headline[:80]}")
        if self.anomaly_score > 0.5: parts.append(f"ANOMALY:{self.anomaly_score:.2f}")
        return " | ".join(parts)

    def to_readable_summary(self) -> str:
        """Formatted human-readable event summary for agent prompts, logs, and UI display."""
        parts = [f"[{self.type.value.upper()}]", f"Source: {self.source}"]
        ent_name = self.primary_entity.name or self.primary_entity.id if self.primary_entity else None
        if ent_name:
            parts.append(f"Entity: {ent_name}")
        if self.region:
            parts.append(f"Region: {self.region}")
        if self.headline:
            parts.append(f"Headline: '{self.headline}'")
        elif self.summary:
            parts.append(f"Summary: '{self.summary[:100]}'")

        # Domain specifics
        if self.financial_data and self.financial_data.ticker:
            parts.append(f"Ticker: {self.financial_data.ticker}")
            if self.financial_data.premium_usd:
                parts.append(f"Premium: ${self.financial_data.premium_usd:,.2f}")
        if self.vessel_data and self.vessel_data.mmsi:
            parts.append(f"MMSI: {self.vessel_data.mmsi}")
            if self.vessel_data.speed_knots is not None:
                parts.append(f"Speed: {self.vessel_data.speed_knots}kts")
        if self.flight_data and self.flight_data.icao24:
            parts.append(f"ICAO24: {self.flight_data.icao24}")
            if self.flight_data.callsign:
                parts.append(f"Callsign: {self.flight_data.callsign}")
        if self.security_data and self.security_data.cve_id:
            parts.append(f"CVE: {self.security_data.cve_id}")

        parts.append(f"AnomalyScore: {self.anomaly_score:.2f}")
        return " | ".join(parts)

# Every payload that carries a percentage move, and the field each calls it.
#
# Module level, and the single definition: the deep correlation window derives
# a SQL expression from this tuple rather than hand-writing a COALESCE, because
# a second copy of this list is how `min_abs_move_pct` came to mean one thing in
# the cached window and nothing at all in the banded one.
#
# `supply_chain_data` was missed on the first pass, which the freight scenarios
# caught: the collector computes `change_pct` and the enricher stores it as
# `change_14d_pct`, so a freight index has always known how far it moved and
# this helper could not see it. A rule about a repricing that silently excludes
# the freight half is worse than one with no threshold.
#
# `macro_data.surprise_pct` was here and has been removed. It is a percentage,
# and it is not a price move: it measures how far an economic print landed from
# consensus. The clause that reads this mapping tells the synthesiser "the price
# moved this far", and a CPI print 1.6% above forecast was satisfying it. Units
# agreed; meaning did not. A rule that wants a large surprise should say so with
# a clause of its own rather than borrow this one.
PAYLOAD_MOVE_FIELDS = (
    ("financial_data", ("change_pct_day", "change_pct_bar")),
    ("crypto_data", ("change_pct_bar",)),
    ("supply_chain_data", ("change_14d_pct",)),
)

# Event types with no price move, by the mapping above. A clause that selects on
# `min_abs_move_pct` can never admit one, so listing it there only makes the rule
# look wider than it is (rule_physical_disruption_repricing did, until 5 Nov 2026).
MOVE_BLIND_TYPES = frozenset({"macro_release"})


def move_pct_sql(alias: str = "") -> str:
    """The same mapping as a SQL expression, for reads that go to Postgres.

    Built from `PAYLOAD_MOVE_FIELDS` rather than written out, so a payload
    added there reaches the durable window without a second edit. Each field is
    extracted as text and cast with a guard: `->>` on a missing key yields NULL,
    and a value that is not a number would raise, so the cast is wrapped in a
    regex test rather than left to fail the whole query.
    """
    prefix = f"{alias}." if alias else ""
    parts = []
    for payload_name, fields in PAYLOAD_MOVE_FIELDS:
        for field in fields:
            expr = f"{prefix}{payload_name}->>'{field}'"
            parts.append(
                f"CASE WHEN {expr} ~ '^-?[0-9]+(\\.[0-9]+)?$' "
                f"THEN ({expr})::double precision END"
            )
    return "COALESCE(" + ", ".join(parts) + ")"


def _as_percent(value) -> Optional[float]:
    """A finite number, or None. No bare `except: pass` in the caller.

    A value that will not parse is not an error to be swallowed here -- it is
    simply not a move, and the caller goes on to the next place one might be.
    Written as a returned None rather than a caught-and-ignored exception so
    the quiet-failure check can tell the two apart, which is the distinction
    that check exists for.
    """
    if value is None or isinstance(value, bool):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if number == number and number not in (float("inf"), float("-inf")) else None


def event_move_pct(event) -> Optional[float]:
    """How far the subject moved on this event, as a percentage, or None.

    The move lives on whichever domain payload the event carries -- the tradfi
    and crypto candle enrichers both compute it -- so a reader that wants "did
    this move" should not have to know which domain it is looking at.

    None rather than 0.0 when no payload carries one: an event with no price
    attached has not been flat, it has not been measured, and a rule selecting
    on magnitude must not admit it.
    """
    if event is None:
        return None
    getter = event.get if isinstance(event, dict) else lambda k, d=None: getattr(event, k, d)

    # A row from the correlation window carries the move already flattened.
    #
    # That cache stores an explicit projection rather than the event -- no
    # payload columns at all, deliberately, because holding them in full
    # multiplied a 321,535-member structure. So the move travels as one float
    # beside `anomaly_score`, and this is where a cached row answers from.
    flat = _as_percent(getter("move_pct"))
    if flat is not None:
        return flat

    for payload_name, fields in PAYLOAD_MOVE_FIELDS:
        payload = getter(payload_name)
        if not payload:
            continue
        sub = payload.get if isinstance(payload, dict) else lambda k, d=None: getattr(payload, k, d)
        for field in fields:
            number = _as_percent(sub(field))
            if number is not None:
                return number
    return None


class CorrelationCluster(BaseModel):
    correlation_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    trace_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    rule_id: str
    rule_name: str
    alert_tier: AlertTier
    primary_domain: Optional[str] = None
    confidence_score: float = 0.85
    summary_headline: Optional[str] = None
    supporting_headlines: List[str] = Field(default_factory=list)
    metrics_summary: Dict[str, Any] = Field(default_factory=dict)
    detected_at: datetime = Field(default_factory=_utcnow)
    trigger_event_id: str
    supporting_event_ids: List[str] = Field(default_factory=list)
    primary_entity_id: Optional[str] = None
    primary_entity_name: Optional[str] = None
    entity_ids: List[str] = Field(default_factory=list)
    entity_names: List[str] = Field(default_factory=list)
    description: str
    tags: List[str] = Field(default_factory=list)
    scenario: Optional[Dict[str, Any]] = None
    # Which code raised it and which correlation switches were on (shared/utils/code_version.py), so a rule on trial counts one version only.
    code_version: Optional[str] = None
    code_settings: Optional[str] = None

    @model_validator(mode="before")
    @classmethod
    def _ensure_primary_entity_fields(cls, data: Any) -> Any:
        if isinstance(data, dict):
            e_ids = data.get("entity_ids") or []
            e_names = data.get("entity_names") or []
            if not data.get("primary_entity_id") and e_ids:
                data["primary_entity_id"] = str(e_ids[0])
            if not data.get("primary_entity_name") and e_names:
                data["primary_entity_name"] = str(e_names[0])
            elif not data.get("primary_entity_name") and data.get("primary_entity_id"):
                data["primary_entity_name"] = str(data["primary_entity_id"])
        return data

    def to_readable_summary(self) -> str:
        """Clean markdown-formatted cluster summary for LLM prompt injection and logs."""
        headline = self.summary_headline or self.rule_name or self.rule_id
        tier_str = self.alert_tier.value if hasattr(self.alert_tier, 'value') else str(self.alert_tier)
        domain_str = f" [{self.primary_domain.upper()}]" if self.primary_domain else ""
        primary_str = f" | Primary Entity: {self.primary_entity_name or self.primary_entity_id}" if (self.primary_entity_name or self.primary_entity_id) else ""
        entities_str = f" | Entities: {', '.join(self.entity_names or self.entity_ids)}" if (self.entity_names or self.entity_ids) else ""
        confidence_str = f" | Confidence: {self.confidence_score * 100:.0f}%" if self.confidence_score else ""
        
        summary = f"🚨 CORRELATION [{tier_str}]{domain_str}: {headline}{confidence_str}{primary_str}{entities_str}\n  Details: {self.description}"
        if self.supporting_headlines:
            summary += "\n  Supporting Evidence:\n" + "\n".join(f"    - {h}" for h in self.supporting_headlines[:5])
        return summary

# FIXED: Removed the shadowed class definition block. Combined the DB model with Hypotheses array.
class Scenario(BaseModel):
    scenario_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    trace_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    correlation_id: str
    primary_entity_id: Optional[str] = None
    primary_entity_name: Optional[str] = None
    entity_ids: List[str] = Field(default_factory=list)
    entity_names: List[str] = Field(default_factory=list)
    created_at: datetime = Field(default_factory=_utcnow)
    updated_at: datetime = Field(default_factory=_utcnow)
    status: ScenarioStatus = ScenarioStatus.HYPOTHESIS
    headline: str
    significance: str
    hypotheses: List[ScenarioHypothesis]
    recommended_monitoring: List[str]
    confidence_overall: int
    confidence_rationale: str
    confidence_history: List[Dict] = Field(default_factory=list)
    supporting_event_ids: List[str] = Field(default_factory=list)

    @model_validator(mode="before")
    @classmethod
    def _ensure_scenario_primary_entity(cls, data: Any) -> Any:
        if isinstance(data, dict):
            e_ids = data.get("entity_ids") or []
            e_names = data.get("entity_names") or []
            if not data.get("primary_entity_id") and e_ids:
                data["primary_entity_id"] = str(e_ids[0])
            if not data.get("primary_entity_name") and e_names:
                data["primary_entity_name"] = str(e_names[0])
            elif not data.get("primary_entity_name") and data.get("primary_entity_id"):
                data["primary_entity_name"] = str(data["primary_entity_id"])
        return data


# Event types that are a position report rather than a claim.
#
# A vessel or an aircraft saying where it is asserts nothing, so nothing about
# it can corroborate or contradict anything else. Two consumers need this
# distinction and had no shared name for it: the correlation layer refuses to
# treat these as supporting evidence, and the agent layer drops them before they
# can take a dispatch slot. Defined here so neither service imports the other.
POSITION_TELEMETRY_TYPES = frozenset({
    "vessel_position",
    "vessel_static",
    "flight_position",
})


# Stored and shown, never acted on: the correlation layer does not take these in (so no rule, cascade or semantic match can rest on one
# and no alert can come of it), and the agent layer drops them before dispatch (so they cost no model call). Added 3 Dec 2026 for the
# alternative-data readings, none of whose feeds passed its test against returns.
CONTEXT_ONLY_TYPES = frozenset({"alt_data_reading"})


# Which domain an event type belongs to.
#
# The correlation layer derived this as `event_type.split("_")[0]`, which is the
# first token of the name rather than the domain: `breach_detected` and
# `ransomware_detected` came out as two domains when both are cyber, and
# `vessel_dark` and `vessel_position` as one domain called "vessel" rather than
# maritime. Every cross-domain count in the platform was computed from that, so
# the headline claim -- that this system finds relationships across domains --
# rested on a string split.
#
# The anomaly scorer has had the real mapping since it was written, to choose a
# detector per domain. It lives here now so both use one definition.
# Leading token first, because a keyword scan gets this wrong: "dark" is a
# maritime term and flight_dark is aviation, so a maritime-first keyword pass
# assigns every dark-aircraft event to the wrong domain. The prefix is
# unambiguous where it exists.



class Domain(str, Enum):
    """The eight domains this platform reasons across, plus one honest escape.

    OTHER is not a ninth domain of the world. It is for event types that are
    not observations about anything external -- the platform reporting on its
    own health, or a caller-defined custom type -- and it is deliberately
    excluded from cross-domain excitation, because feeding "our AIS collector
    went quiet" into a contagion matrix as though it were a maritime event
    would have the model learn that the platform's own outages cause markets to
    move.
    """
    MARITIME = "maritime"
    AVIATION = "aviation"
    TRADFI = "tradfi"
    CRYPTO = "crypto"
    MACRO = "macro"
    CYBER = "cyber"
    NEWS = "news"
    PREDICTION = "prediction"
    OTHER = "other"


# Domains that participate in cross-domain excitation and correlation breadth.
CROSS_DOMAIN_MEMBERS = tuple(d.value for d in Domain if d is not Domain.OTHER)

# Domains the platform no longer originates findings from.
#
# Still members above, deliberately: the events table keeps 90 days of cyber
# rows, /events/cyber still serves them, and a historical finding whose
# primary_domain is "cyber" is a real record that must still route. What has
# ended is the claim that this platform can *produce* a cross-domain finding
# from the domain -- its collector is out of the default profile and both of
# its rules are withdrawn.
#
# The distinction matters because the scenario coverage check reads "every
# domain the platform claims must trigger at least one scenario", and a
# retired domain would otherwise have to keep a scenario it cannot satisfy.
RETIRED_DOMAINS = frozenset({Domain.CYBER.value})


# One table, checked exhaustively by a test.
#
# This replaces four uncoordinated derivations that disagreed with each other:
# `event.type.value.split("_")[0]` in the correlation engine, an ordered
# substring scan in the anomaly scorer, `source.split("_")[0]`, and a keyword
# fallback here. The split-based one produced a pseudo-domain per event-type
# prefix -- 29 of them against 8 real domains -- so the Hawkes tracker recorded
# "vessel", "flight", "crypto", "market" and so on as separate domains and five
# of the eight canonical ones never accumulated any history at all.
#
# The substring scan was worse because it was ordered and the tests were not
# mutually exclusive. Measured against the live enum before this change:
#
#   dark_pool     -> maritime   (matched "dark" before any tradfi keyword)
#   flight_dark   -> maritime   (same, so aviation never saw its own events)
#   market_candle -> crypto     (matched "candle")
#   ransomware    -> tradfi     (matched nothing, fell through to the default)
#   data_breach   -> tradfi     (same)
#   freight_rate  -> macro      (matched "rate")
#
# A lookup cannot drift like that, and the exhaustiveness test means a new
# EventType fails the build rather than silently landing in the default.
EVENT_TYPE_TO_DOMAIN: Dict["EventType", Domain] = {}


def _build_domain_map() -> None:
    """Populate EVENT_TYPE_TO_DOMAIN once, by name, at import."""
    by_name = {
        # Maritime
        "VESSEL_POSITION": Domain.MARITIME, "VESSEL_DARK": Domain.MARITIME,
        "VESSEL_STATIC": Domain.MARITIME, "VESSEL_STS": Domain.MARITIME,
        "VESSEL_SPOOF": Domain.MARITIME,
        # Aviation
        "FLIGHT_POSITION": Domain.AVIATION, "FLIGHT_DARK": Domain.AVIATION,
        "FLIGHT_ANOMALY": Domain.AVIATION,
        # Traditional finance
        "EQUITY_BLOCK": Domain.TRADFI, "DARK_POOL": Domain.TRADFI,
        "OPTIONS_FLOW": Domain.TRADFI, "MARKET_ANOMALY": Domain.TRADFI,
        "MARKET_CANDLE": Domain.TRADFI, "PRICE_ANOMALY": Domain.TRADFI,
        "INSIDER_TRADE": Domain.TRADFI, "INSIDER_CLUSTER": Domain.TRADFI,
        "TRADE_SIGNAL": Domain.TRADFI,
        "EARNINGS_REPORT": Domain.TRADFI, "EARNINGS_SURPRISE": Domain.TRADFI,
        "FILING": Domain.TRADFI, "THIRTEEN_F": Domain.TRADFI,
        "FUTURES_COT": Domain.TRADFI, "REGULATORY_EVENT": Domain.TRADFI,
        # Crypto
        "CRYPTO_TRADE": Domain.CRYPTO, "CRYPTO_TRANSFER": Domain.CRYPTO,
        "CRYPTO_LIQUIDATION": Domain.CRYPTO, "CRYPTO_PERP_FUNDING": Domain.CRYPTO,
        # Macro
        "MACRO_RELEASE": Domain.MACRO, "SUPPLY_CHAIN_METRIC": Domain.MACRO,
        "CLIMATE_STRESS": Domain.MACRO,
        # Cyber
        "BGP_ANOMALY": Domain.CYBER, "RANSOMWARE": Domain.CYBER,
        "BREACH_DETECTED": Domain.CYBER, "VULNERABILITY": Domain.CYBER,
        "INFRA_EXPOSED": Domain.CYBER, "INFRASTRUCTURE": Domain.CYBER,
        # News
        "HEADLINE": Domain.NEWS, "NARRATIVE_CLUSTER": Domain.NEWS,
        "SOCIAL_SIGNAL": Domain.NEWS,
        # Prediction markets
        "PREDICTION_MARKET": Domain.PREDICTION,
        "PREDICTION_MARKET_TRADE": Domain.PREDICTION,
        "SPORTS_LINE_MOVEMENT": Domain.PREDICTION,
        # Not observations about the world.
        "INFRASTRUCTURE_DEGRADED": Domain.OTHER,   # our own collector went quiet
        "CUSTOM": Domain.OTHER,
        # Context from feeds whose tests against returns failed: kept out of cross-domain excitation.
        "ALT_DATA_READING": Domain.OTHER,
    }
    for member in EventType:
        if member.name in by_name:
            EVENT_TYPE_TO_DOMAIN[member] = by_name[member.name]


_build_domain_map()


# Event types genuinely produced by more than one domain.
#
# Found by asking which enricher emits which type rather than by inspection:
# MARKET_ANOMALY is the only one, and both the crypto candle path and the
# equity candle path emit it. A type-level table therefore cannot classify it --
# mapping it to tradfi files every crypto candle under tradfi, and mapping it to
# crypto does the reverse. It needs the event, not the type.
#
# MARKET_CANDLE is not in this set because nothing emits it: it is declared,
# named once in a list, and produced by no enricher. Both candle paths emit
# MARKET_ANOMALY instead.
AMBIGUOUS_EVENT_TYPES = frozenset({EventType.MARKET_ANOMALY})


# Which populated payload implies which domain.
#
# Ordered, because an event may legitimately carry more than one -- an equity
# with a crypto-denominated leg, say -- and the first match is the subject the
# event is primarily about. Crypto leads for exactly the candle case this
# exists for: the crypto enricher populates crypto_data and nothing else.
_PAYLOAD_DOMAIN = (
    ("crypto_data", Domain.CRYPTO),
    ("vessel_data", Domain.MARITIME),
    ("flight_data", Domain.AVIATION),
    ("cyber_data", Domain.CYBER),
    ("security_data", Domain.CYBER),
    ("prediction_market_data", Domain.PREDICTION),
    ("supply_chain_data", Domain.MACRO),
    ("filing_data", Domain.TRADFI),
    ("financial_data", Domain.TRADFI),
)


def resolve_event_domain(event) -> str:
    """The domain of a whole event, using its payload where the type is ambiguous.

    Prefer this over `event_domain()` wherever the event itself is in hand. The
    type-level table is right for 42 of the 43 event types and cannot be right
    for the forty-third, because two different domains legitimately emit it.

    Falls back to the type-level answer when the payload says nothing, so an
    event carrying no domain block behaves exactly as it did before.
    """
    if event is None:
        return Domain.OTHER.value

    etype = getattr(event, "type", None)
    if etype in AMBIGUOUS_EVENT_TYPES:
        for attr, domain in _PAYLOAD_DOMAIN:
            if getattr(event, attr, None) is not None:
                return domain.value
    return event_domain(etype)


def event_domain(event_type) -> str:
    """The canonical domain for an event type.

    A lookup, not a derivation. Unknown or unmapped types return OTHER rather
    than the busiest domain: defaulting an unrecognised type into tradfi is how
    ransomware disclosures came to be counted as financial events.
    """
    if isinstance(event_type, EventType):
        return EVENT_TYPE_TO_DOMAIN.get(event_type, Domain.OTHER).value

    raw = str(getattr(event_type, "value", event_type) or "").strip().lower()
    if not raw:
        return Domain.OTHER.value
    try:
        return EVENT_TYPE_TO_DOMAIN.get(EventType(raw), Domain.OTHER).value
    except ValueError:
        return Domain.OTHER.value
