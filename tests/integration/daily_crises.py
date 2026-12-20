"""Everyday market shocks and real past crises, built the way the live enrichers would build them, replayed through the shipped rules.

`messy_crises.py` hands each beat its ticker and a price move. Live, neither is given:

- A headline's subject is whatever the news enricher can resolve: a curated company name (`headline_company_tickers`), a ticker
  written in capitals, or a name the SEC alias registry maps (`REGISTRY` below stands in for that Redis table). Otherwise it is
  the first named thing, typed `unknown` or `country` by `pick_primary`. Tags come from the same mapping functions.
- A stock's price move reaches the rules as a radar "heavy trading" event. Until 16 Dec 2026 the enricher dropped the day move
  the collector sent (0 of 5,381 radar events carried one) and scored the event on volume alone. `replay(..., before_fix=True)`
  reproduces that; the default is the platform as fixed: the move is carried and a big move lifts the score
  (shared/utils/day_moves.py).

Real cases are dated and paraphrased; prices are the reported moves, rounded. Nothing here is a forecast.
"""
from __future__ import annotations

import math
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Dict, List, Optional, Sequence, Tuple
from unittest import mock

from shared.models.events import EntityType
from shared.utils import cross_asset, crypto_topics, day_moves, named_catalysts, peer_links, stablecoins
from shared.utils import divergence as dv
from shared.utils import regime_packet as rp
from shared.utils import reported_causes
from shared.utils.conflict_zones import region_zone_tags
from shared.utils.entity_primary import headline_company_tickers, pick_primary
from shared.utils.headline_mapping import map_headline, mapping_tags, zone_tags
from shared.utils.instrument_reach import COMMON_COMPANY_NAMES
from shared.utils.osint_bridges import crypto_exposure_tags, text_exposure_tags
from shared.utils.prediction_exposure import commodity_tags
from shared.utils.subject_tagging import add_subjects
from shared.utils.subjects import AMBIGUOUS_BARE_WORDS
from tests.integration.market_scenarios import Beat, InMemoryRedis, RecordingDB, _as_row, _event, install_shipped_rules

HOUR, DAY = 60.0, 24 * 60.0

# Registrant names the SEC alias table resolves (live: sentinel alias hash, every SEC filer). Foreign-only names are absent.
REGISTRY: Dict[str, str] = {
    **COMMON_COMPANY_NAMES,
    "UNITEDHEALTH GROUP": "UNH", "SUPER MICRO COMPUTER": "SMCI", "SUPER MICRO": "SMCI", "INTEL": "INTC", "WOLFSPEED": "WOLF",
    "SPIRIT AIRLINES": "SAVE", "PEPSICO": "PEP", "ELLIOTT": "ELLIOTT", "MERCK": "MRK", "VERONA PHARMA": "VRNA", "RIVIAN": "RIVN",
    "SVB FINANCIAL": "SIVB", "SILICON VALLEY BANK": "SIVB", "FIRST REPUBLIC": "FRC", "CREDIT SUISSE": "CS", "CROWDSTRIKE": "CRWD",
    "DELTA AIR LINES": "DAL", "CHANGE HEALTHCARE": "UNH", "VIACOMCBS": "VIAC", "DISCOVERY": "DISCA", "TARGET": "TGT",
    "MICRON": "MU", "BOEING": "BA", "JOHNSON & JOHNSON": "JNJ", "NIKE": "NKE", "APPLE": "AAPL", "NVIDIA": "NVDA", "ZIM": "ZIM",
    "COLONIAL PIPELINE": "COLONIAL", "ERNST & YOUNG": "EY", "CIRCLE": "CRCL", "MODINE": "MOD", "PHOTRONICS": "PLAB",
    "SNOWFLAKE": "SNOW", "ICAHN ENTERPRISES": "IEP", "NOVO NORDISK": "NVO", "ASML": "ASML", "SIGNATURE BANK": "SBNY",
    "WESTERN ALLIANCE": "WAL", "PACWEST": "PACW", "SILVERGATE": "SI", "GAMESTOP": "GME", "AMC": "AMC", "DEUTSCHE BANK": "DB",
    "LAM RESEARCH": "LRCX", "APPLIED MATERIALS": "AMAT", "JPMORGAN CHASE": "JPM", "UBS": "UBS", "ALASKA AIRLINES": "ALK",
}
# Stands in for Finnhub's stored peer lists (`sentinel:peers:<T>`, read by the enricher into `peer:` tags, 17 Dec 2026). The NVDA,
# AVGO and ZION lists are as stored live on 17 Dec; the others are the comparable sets such a list holds.
PEERS: Dict[str, Tuple[str, ...]] = {
    "SIVB": ("FRC", "SBNY", "WAL", "PACW", "ZION", "CMA", "KEY"), "FRC": ("SIVB", "SBNY", "WAL", "PACW", "ZION", "CMA"),
    "SBNY": ("FRC", "SIVB", "WAL", "PACW", "NYCB"), "WAL": ("ZION", "PACW", "FRC", "CMA", "KEY"), "PACW": ("WAL", "FRC", "ZION", "CMA"),
    "ZION": ("PNFP", "WTFC", "UMBF", "FHN", "SSB", "WAL", "ONB", "CFR", "CBC", "VLY"), "SI": ("SBNY", "CUBI", "MCB"),
    "CS": ("UBS", "DB", "BCS"), "DB": ("UBS", "BCS", "CS"),
    "NVDA": ("AVGO", "MU", "AMD", "INTC", "TXN", "QCOM", "ADI", "MRVL", "MPWR"), "AVGO": ("NVDA", "MU", "AMD", "INTC", "TXN", "QCOM"),
    "ASML": ("LRCX", "AMAT", "KLAC"), "LRCX": ("AMAT", "KLAC", "ASML"), "AMAT": ("LRCX", "KLAC", "ASML"),
    "CRWD": ("PANW", "ZS", "FTNT"), "COIN": ("HOOD", "MSTR"), "MSTR": ("COIN",), "GME": ("AMC", "BBBY"), "AMC": ("GME", "CNK"),
    "UNH": ("ELV", "HUM", "CNC", "MOH"), "BA": ("GE", "RTX", "LMT", "GD"), "SMCI": ("DELL", "HPE", "NTAP"),
}
# Stands in for the live 11,821-symbol listed set that confirms a bare capitalised token.
LISTED = frozenset(t for t in REGISTRY.values() if t.isalpha()) | {"SPY", "QQQ", "KRE", "COIN", "MSTR", "AVGO", "TSM", "AMD"}


@dataclass
class Case:
    name: str
    kind: str                         # "daily", "real" or "noise"
    when: str                         # the real date, or "any day"
    mess: str                         # what is untidy about how it arrives
    beats: Sequence[Beat]             # in arrival order
    quiet: bool = False               # True: nothing here should be said
    tickers: Tuple[str, ...] = field(default_factory=tuple)


def _b(kind: str, entity: str, ago: float, anomaly: float, headline: str = "", **kw) -> Beat:
    return Beat(kind, entity, ago, anomaly, headline=headline or f"{entity} {kind}", **kw)


def _wire(headline: str, ago: float, anomaly: float = 0.62, orgs: Sequence[str] = (), source: str = "rss") -> Beat:
    """A headline as the news enricher would tag it. `orgs` are the names spaCy would mark ORG; only REGISTRY names resolve."""
    company = headline_company_tickers(headline)
    company += [REGISTRY[o.upper()] for o in orgs if o.upper() in REGISTRY and REGISTRY[o.upper()] not in company]
    bare = []
    for word in headline[:400].split():
        token = word.strip("$,.():;[]{}'\"")
        if token.isupper() and 2 <= len(token) <= 5 and token.isalpha() and token not in AMBIGUOUS_BARE_WORDS and token in LISTED:
            bare.append(token)
    primary, kind = pick_primary([], company, bare, [(o, "ORG") for o in orgs], source)
    tags = mapping_tags(map_headline(headline)) + text_exposure_tags(headline) + zone_tags(headline)
    tags += named_catalysts.tags(headline)            # as the news enricher does (17 Dec 2026)
    tags += [f"exposes:{t}" for t in company] + (["named_company"] if company else [])
    topics = crypto_topics.topic_tags(headline)        # as the enricher does: crypto news joins the coin and its stocks
    if topics:
        tags += topics + crypto_exposure_tags("BTC")
    etype = {"company": EntityType.COMPANY, "country": EntityType.COUNTRY, "media_source": EntityType.MEDIA_SOURCE}.get(kind, EntityType.UNKNOWN)
    return _b("headline", primary, ago, anomaly, headline, entity_type=etype, source=source, tags=tags,
              named_entities=list(dict.fromkeys(company + bare + list(orgs))))


def _radar(ticker: str, ago: float, day_pct: float, anomaly: float = 0.54) -> Beat:
    """A radar volume spike; the move rides along and `replay` decides whether the enricher keeps it (live: it does not)."""
    return _b("market_anomaly", ticker, ago, anomaly, f"Heavy trading in {ticker}, well above normal", entity_type=EntityType.INSTRUMENT,
              source="alpaca_quant_radar", move_pct=day_pct, tags=["tradfi", "radar_anomaly", ticker.lower()])


def _candle(ticker: str, ago: float, pct: float, minutes: int = 30) -> Beat:
    """A watched name's candle (the ~385 Finnhub/extended-hours names): these do carry their move."""
    word = "rose" if pct > 0 else "fell"
    return _b("market_anomaly", ticker, ago, 0.66, f"{ticker} {word} {abs(pct):.2f}% in {minutes} minutes", entity_type=EntityType.INSTRUMENT,
              source="finnhub_equities", move_pct=pct, tags=["tradfi", "market_structure", f"volatile_{minutes}m_candle", ticker.lower()])


def _filing(ticker: str, ago: float, form: str, what: str, *extra: str, anomaly: float = 0.71) -> Beat:
    return _b("filing", ticker, ago, anomaly, f"SEC Filing: {ticker} filed Form {form} ({what})", source="sec_edgar",
              tags=["filing", "sec_edgar", "edgar_firehose", f"form:{form}", f"ticker:{ticker}", "corporate_disclosure", *extra])


def _eps(ticker: str, ago: float, surprise_pct: float) -> Beat:
    side = "beat" if surprise_pct > 0 else "miss"
    return _b("earnings_surprise", ticker, ago, 0.18, f"Earnings {side} | {ticker} | EPS surprise {surprise_pct:+.1f}%", source="finnhub_earnings",
              tags=["tradfi", "earnings", ticker.lower(), side])


def _flow(ticker: str, ago: float, side: str = "put", k: int = 140) -> Beat:
    return _b("options_flow", ticker, ago, 0.26, f"{ticker}: A buyer paid ${k}k for {side}s", source="alpaca_options",
              tags=["tradfi", "options_flow", ticker.lower(), side, "buyer_initiated"])


def _block(ticker: str, ago: float, usd_m: float, side: str = "aggressor_sell") -> Beat:
    big = ["block_250m"] if usd_m >= 250.0 else []      # services/enrichment/enrichers/tradfi.py LARGE_BLOCK_USD (17 Dec 2026)
    return _b("equity_block", ticker, ago, 0.69, f"Block Trade | {ticker} ${usd_m:.1f}M", source="finnhub_equities",
              tags=["tradfi", "equity_block", ticker.lower(), side, *big])


def _fund(fund: str, ago: float, move: float) -> Beat:
    symbol, headline, tags = cross_asset.describe(fund, move)
    limit = cross_asset.threshold(fund, None if fund in cross_asset.COUNTRY_FUNDS else 0.016)
    return _b("market_anomaly", symbol, ago, cross_asset.anomaly_score(move, min(limit, abs(move))), headline,
              entity_type=EntityType.INSTRUMENT, move_pct=move, tags=tags, source=cross_asset.SOURCE)


def _odds(slug: str, ago: float, question: str) -> Beat:
    return _b("prediction_market_trade", slug, ago, 0.8, question, entity_type=EntityType.PREDICTION_MARKET,
              tags=["prediction_market", "odd_shift", "probability_spike", *commodity_tags(question)])


def _liq(coin: str, ago: float, usd_m: float, side: str = "long") -> Beat:
    return _b("crypto_liquidation", coin, ago, 0.9, f"Liquidation burst ({side.upper()}): ${usd_m:.1f}M {coin} in 5m", source="okx_swap",
              entity_type=EntityType.INSTRUMENT, tags=["crypto", "liquidation", "liquidation_burst", coin.lower(), side, "exposes:COIN", "exposes:MSTR"])


def _coin(coin: str, ago: float, pct: float) -> Beat:
    """A coin's hourly candle as the crypto enricher tags it (only BTC and ETH have a candle feed)."""
    tags = ["crypto", "market_structure", "volatile_60m_candle", f"{coin.lower()}usdt", *crypto_exposure_tags(coin)]
    if abs(pct) >= crypto_topics.SHARP_MOVE_PCT:
        tags += [crypto_topics.SHARP_TAG, f"exposes:{coin}"]
    return _b("market_anomaly", f"{coin}USDT", ago, 0.7, f"{coin}USDT {'rose' if pct > 0 else 'fell'} {abs(pct):.1f}% in 1 hour",
              source="coinbase_candles", entity_type=EntityType.INSTRUMENT, move_pct=pct, tags=tags)


def _cyber(kind: str, victim: str, ago: float, headline: str) -> Beat:
    return _b(kind, victim, ago, 0.72, headline, entity_name=victim, source="ransomware_live", tags=["cyber", kind])


def _peg(coin: str, ago: float, price: float) -> Beat:
    """A stablecoin off its dollar peg as the crypto collector sends it (17 Dec 2026, shared/utils/stablecoins.py)."""
    found = stablecoins.depeg(coin, price)
    assert found is not None, f"{coin} at {price} is not off its peg"
    return _b("market_anomaly", coin, ago, found["score"], found["headline"], source=stablecoins.SOURCE,
              entity_type=EntityType.INSTRUMENT, tags=found["tags"])


def _macro(indicator: str, ago: float, surprise_pct: float, headline: str) -> Beat:
    return _b("macro_release", f"MACRO:{indicator}", ago, 0.75, headline, entity_type=EntityType.INSTRUMENT, source="fred",
              move_pct=surprise_pct, tags=["macro_release", f"indicator:{indicator.lower()}"])


CASES: List[Case] = [
    # ── Things that happen most trading days ──────────────────────────────────────────────────────────────────────────────
    Case("earnings miss, outlook cut", "daily", "any day", "the surprise feed scores it 0.18; the gap prints before the headline", [
        _eps("TGT", 14 * HOUR, -12.0),
        _radar("TGT", 3 * HOUR, -18.0),
        _wire("Target cuts annual forecast as shoppers pull back", 2 * HOUR),
    ], tickers=("TGT",)),
    Case("outlook raised", "daily", "any day", "a filing extract, then the move, then the press", [
        _b("filing", "MU", 16 * HOUR, 0.38, "MU earnings release: guidance raised", source="filing_extract", tags=["filing_extract", "guidance_raised", "exposes:MU"]),
        _radar("MU", 4 * HOUR, 12.0),
        _wire("Micron lifts outlook on AI memory demand", 3 * HOUR),
    ], tickers=("MU",)),
    Case("analyst downgrade", "daily", "any day", "the bank is named before the stock", [
        _wire("Morgan Stanley downgrades Tesla to underweight", 5 * HOUR),
        _radar("TSLA", 4 * HOUR, -7.0),
    ], tickers=("TSLA",)),
    Case("takeover bid, target jumps", "daily", "any day", "both companies named; the target is not a curated name", [
        _wire("Merck agrees to buy Verona Pharma for $10 billion", 3 * HOUR, orgs=("Merck", "Verona Pharma")),
        _radar("VRNA", 2 * HOUR, 21.0),
        _filing("VRNA", 1 * HOUR, "8-K", "merger agreement", "item:1.01"),
    ], tickers=("VRNA",)),
    Case("share sale prices at a discount", "daily", "any day", "424B5 filing, then the drop", [
        _filing("RIVN", 12 * HOUR, "424B5", "prospectus", "low_value"),
        _radar("RIVN", 3 * HOUR, -9.0),
        _wire("Rivian prices $1.5 billion stock offering", 2 * HOUR),
    ], tickers=("RIVN",)),
    Case("added to the S&P 500", "real", "1 Mar 2024", "announced after the close, priced next morning", [
        _wire("Super Micro Computer to join S&P 500", 14 * HOUR, orgs=("Super Micro Computer",)),
        _radar("SMCI", 3 * HOUR, 19.0),
    ], tickers=("SMCI",)),
    Case("CEO quits, guidance pulled", "real", "13 May 2025", "the 8-K and the headline land together pre-market", [
        _filing("UNH", 4 * HOUR, "8-K", "departure of officer", "item:5.02"),
        _wire("UnitedHealth CEO steps down and company suspends 2025 outlook", 4 * HOUR, orgs=("UnitedHealth",)),
        _radar("UNH", 2 * HOUR, -18.0),
    ], tickers=("UNH",)),
    Case("criminal probe reported", "real", "14 May 2025", "a newspaper report, denied, the stock falls anyway", [
        _wire("UnitedHealth under criminal investigation for Medicare fraud, report says", 6 * HOUR, orgs=("UnitedHealth",)),
        _radar("UNH", 5 * HOUR, -11.0),
        _flow("UNH", 5 * HOUR, "put", 900),
    ], tickers=("UNH",)),
    Case("dividend suspended, jobs cut", "real", "2 Aug 2024", "results after the close, worst day in 50 years next morning", [
        _eps("INTC", 16 * HOUR, -50.0),
        _wire("Intel suspends dividend and cuts 15% of staff", 15 * HOUR),
        _radar("INTC", 3 * HOUR, -26.0),
    ], tickers=("INTC",)),
    Case("going-concern warning", "real", "Aug 2025", "a 10-Q line, no headline until the next day", [
        _filing("SAVE", 20 * HOUR, "10-Q", "quarterly report", "going_concern"),
        _radar("SAVE", 4 * HOUR, -40.0),
        _wire("Spirit Airlines warns it may not survive the next year", 3 * HOUR, orgs=("Spirit Airlines",)),
    ], tickers=("SAVE",)),
    Case("bankruptcy filing", "real", "30 Jun 2025", "pre-packaged, widely expected, still a crash", [
        _wire("Wolfspeed files for Chapter 11 bankruptcy protection", 5 * HOUR, orgs=("Wolfspeed",)),
        _filing("WOLF", 5 * HOUR, "8-K", "bankruptcy", "item:1.03"),
        _radar("WOLF", 3 * HOUR, -30.0),
    ], tickers=("WOLF",)),
    Case("activist stake", "real", "2 Sep 2025", "the fund is named first; the move is small", [
        _wire("Elliott builds $4 billion stake in PepsiCo", 6 * HOUR, orgs=("Elliott", "PepsiCo")),
        _radar("PEP", 4 * HOUR, 4.0),
    ], tickers=("PEP",)),
    Case("insiders buy, then good news", "daily", "any day", "a cluster of Form 4 buys a week ahead", [
        _b("insider_cluster", "MOD", 6 * DAY, 0.86, "Insider buying cluster: 3 insiders net bought $1.2M of MOD within 14 days",
           source="insider_cluster", tags=["insider_cluster", "exposes:MOD"]),
        _radar("MOD", 3 * HOUR, 33.0),
        _wire("Modine shares soar on data-centre cooling orders", 2 * HOUR, orgs=("Modine",)),
    ], tickers=("MOD",)),
    Case("door plug blows out, fleet grounded", "real", "8 Jan 2024", "weekend accident, regulator grounds jets, Monday gap", [
        _wire("Alaska Airlines jet loses door panel in mid-air, FAA grounds 737 MAX 9s", 40 * HOUR),
        _wire("Boeing shares slide after FAA grounds 737 MAX 9 fleet", 3 * HOUR),
        _radar("BA", 2 * HOUR, -8.0),
    ], tickers=("BA",)),
    Case("factory strike", "real", "13 Sep 2024", "a union vote overnight, a modest drop", [
        _wire("Boeing machinists vote to strike, halting 737 production", 10 * HOUR),
        _radar("BA", 3 * HOUR, -4.0),
    ], tickers=("BA",)),
    Case("auditor resigns", "real", "30 Oct 2024", "an 8-K item 4.01 after the close, worse than any headline", [
        _filing("SMCI", 16 * HOUR, "8-K", "changes in certifying accountant", "item:4.01"),
        _wire("Ernst & Young resigns as Super Micro auditor", 15 * HOUR, orgs=("Ernst & Young", "Super Micro")),
        _radar("SMCI", 3 * HOUR, -33.0),
    ], tickers=("SMCI",)),
    Case("annual report delayed after short report", "real", "28 Aug 2024", "short-seller report one day, late filing the next", [
        _wire("Hindenburg Research discloses short position in Super Micro, alleges accounting problems", 30 * HOUR, orgs=("Hindenburg Research", "Super Micro")),
        _filing("SMCI", 18 * HOUR, "NT 10-K", "notification of late filing"),
        _radar("SMCI", 3 * HOUR, -19.0),
    ], tickers=("SMCI",)),
    Case("bad software update takes down PCs", "real", "19 Jul 2024", "the outage is the story; the stock moves at the open", [
        _wire("Global IT outage grounds flights and takes banks offline after faulty CrowdStrike update", 8 * HOUR, orgs=("CrowdStrike",)),
        _wire("Delta Air Lines cancels thousands of flights after IT outage", 5 * HOUR, orgs=("Delta Air Lines",)),
        _radar("CRWD", 3 * HOUR, -11.0),
        _radar("DAL", 3 * HOUR, -4.0),
    ], tickers=("CRWD", "DAL")),
    Case("cheap rival model hits chip stocks", "real", "27 Jan 2025", "the cause names no listed company", [
        _wire("Chinese startup DeepSeek's low-cost AI model rattles investors", 30 * HOUR),
        _radar("NVDA", 3 * HOUR, -17.0),
        _radar("AVGO", 3 * HOUR, -17.0),
        _candle("TSM", 3 * HOUR, -13.0, 60),
        _wire("Nvidia loses nearly $600 billion in market value as DeepSeek fears spread", 1 * HOUR),
    ], tickers=("NVDA", "AVGO", "TSM")),
    Case("sweeping tariffs announced", "real", "3 Apr 2025", "after the close; every importer gaps; country funds too", [
        _wire("Trump announces sweeping reciprocal tariffs on US trading partners", 16 * HOUR),
        _radar("AAPL", 3 * HOUR, -9.0),
        _radar("NKE", 3 * HOUR, -14.0),
        _fund("EWT", 3 * HOUR, -7.0),
        _fund("FXI", 3 * HOUR, -6.0),
    ], tickers=("AAPL", "NKE")),
    Case("bank run", "real", "9 Mar 2023", "a share sale to plug bond losses; peers fall the next day", [
        _filing("SIVB", 22 * HOUR, "8-K", "strategic actions update", "item:8.01"),
        _wire("SVB Financial launches $2.25 billion share sale after bond losses", 20 * HOUR, orgs=("SVB Financial",)),
        _radar("SIVB", 4 * HOUR, -60.0),
        _radar("FRC", 3 * HOUR, -17.0),
        _wire("Regulators close Silicon Valley Bank", 1 * HOUR, orgs=("Silicon Valley Bank",)),
    ], tickers=("SIVB", "FRC")),
    Case("stablecoin breaks peg on bank exposure", "real", "11 Mar 2023", "weekend, crypto only, a bank's name in the cause", [
        _wire("Circle says $3.3 billion of USDC reserves held at Silicon Valley Bank", 10 * HOUR, orgs=("Circle", "Silicon Valley Bank")),
        _coin("USDC", 8 * HOUR, -12.0),
        _peg("USDC", 8 * HOUR, 0.88),                # the peg watch, live from 17 Dec 2026: USDC fell to about $0.88
        _liq("BTC", 7 * HOUR, 9.0),
    ], tickers=("COIN",)),
    Case("bank loses its backer", "real", "15 Mar 2023", "a foreign shareholder's remark, a US-listed ADR", [
        _wire("Saudi National Bank rules out more Credit Suisse funding", 6 * HOUR, orgs=("Saudi National Bank", "Credit Suisse")),
        _radar("CS", 5 * HOUR, -24.0),
    ], tickers=("CS",)),
    Case("exchange collapse", "real", "8 Nov 2022", "the rescuer walks away; crypto and listed crypto names fall", [
        _wire("Binance pulls out of deal to rescue FTX", 6 * HOUR),
        _liq("BTC", 5.5 * HOUR, 120.0),             # forced selling inside the hour; the hourly candle closes after it
        _coin("BTC", 5 * HOUR, -14.0),
        _radar("COIN", 4 * HOUR, -10.0),
        _radar("MSTR", 4 * HOUR, -17.0),
    ], tickers=("COIN", "MSTR")),
    Case("forced selling by one fund", "real", "26 Mar 2021", "blocks, no story until the weekend", [
        _block("VIAC", 6 * HOUR, 3000.0), _block("DISCA", 6 * HOUR, 2000.0),
        _radar("VIAC", 3 * HOUR, -27.0), _radar("DISCA", 3 * HOUR, -27.0),
        _wire("Goldman sells $10.5 billion of stock in block trades", 1 * HOUR, orgs=("Goldman",)),
    ], tickers=("VIAC", "DISCA")),
    Case("ship blocks the Suez Canal", "real", "24 Mar 2021", "a maritime story with a small oil move", [
        _wire("Giant container ship blocks Suez Canal, traffic halted", 20 * HOUR),
        _fund("USO", 6 * HOUR, 6.0),
    ]),
    Case("Red Sea ship attacks", "real", "Dec 2023", "attacks, then shippers reroute, then freight stocks jump", [
        _wire("Houthi rebels attack merchant ship in the Red Sea", 30 * HOUR),
        _wire("Maersk pauses Red Sea shipments after attacks", 10 * HOUR),
        _radar("ZIM", 3 * HOUR, 20.0),
        _fund("BNO", 3 * HOUR, 3.5),
    ], tickers=("ZIM",)),
    Case("pipeline hacked", "real", "10 May 2021", "a ransomware listing, then fuel prices", [
        _cyber("ransomware", "Colonial Pipeline", 50 * HOUR, "DarkSide ransomware hits Colonial Pipeline"),
        _wire("Colonial Pipeline shuts entire fuel network after cyberattack", 48 * HOUR),
        _fund("USO", 4 * HOUR, 3.2),
    ]),
    Case("winter storm freezes gas supply", "real", "15 Feb 2021", "a weather record, then gas, then power", [
        _b("climate_stress", "ERCOT", 30 * HOUR, 0.8, "Extreme cold strains Texas grid", entity_type=EntityType.COUNTRY, region="Texas", tags=["climate", "cold_snap", "exposes:UNG"]),
        _wire("Texas orders rolling blackouts as freeze cripples gas output", 20 * HOUR),
        _fund("UNG", 5 * HOUR, 10.0),
    ]),
    Case("surprise output cut", "real", "3 Apr 2023", "weekend announcement, Monday gap", [
        _wire("OPEC+ announces surprise oil output cut", 40 * HOUR),
        _fund("USO", 3 * HOUR, 6.0),
    ]),
    Case("carry trade unwinds", "real", "5 Aug 2024", "Tokyo first, overnight; every Asian fund at once", [
        _wire("Japan's Nikkei plunges 12% in worst day since 1987", 10 * HOUR),
        _fund("EWY", 4 * HOUR, -9.0),
        _fund("EWT", 4 * HOUR, -8.5),
    ]),
    Case("martial law declared", "real", "3 Dec 2024", "late evening in Seoul, during US hours", [
        _wire("South Korea's president declares emergency martial law", 3 * HOUR),
        _fund("EWY", 2 * HOUR, -7.0),
    ]),
    Case("currency crash after arrest", "real", "19 Mar 2025", "a political arrest, the lira and the fund", [
        _wire("Turkish lira plunges after Istanbul mayor detained", 5 * HOUR),
        _fund("TUR", 3 * HOUR, -13.0),
    ]),
    Case("strike on Iran, oil jumps", "real", "13 Jun 2025", "odds move first, overnight", [
        _odds("israel-strikes-iran-by-june-30", 12 * HOUR, "Will Israel strike Iran by June 30?"),
        _wire("Israel strikes Iran's nuclear sites", 8 * HOUR),
        _fund("USO", 5 * HOUR, 7.0),
    ]),
    # Rebuilt 17 Dec 2026 as the platform now builds it: the broad move is X1's market-day event for the fund, not a radar reading
    # (the radar's universe is companies only), on the real CPI day of 13 Sep 2022. reports/Crisis gap rules pre-registration - 17 Dec.md.
    Case("hot inflation print", "real", "13 Sep 2022", "a release, then everything moves together", [
        _macro("CPI", 3 * HOUR, 0.1, "Macro Release: CPI Actual 0.1 vs Forecast -0.1"),
        _wire("Hotter-than-expected inflation sends stocks lower", 2 * HOUR),
        _fund("QQQ", 1 * HOUR, -5.5),
    ], tickers=("QQQ",)),
    # ── More same-day cases, 17 Dec 2026 (reports/Horizon crisis replays pre-registration - 17 Dec.md) ──────────────────────
    Case("outlook cut and a new chief executive", "real", "29 Jul 2025", "a foreign ADR; the release names both at once", [
        _wire("Novo Nordisk cuts sales outlook and names Maziar Mike Doustdar as CEO", 6 * HOUR, orgs=("Novo Nordisk",)),
        _radar("NVO", 5 * HOUR, -22.0),
    ], tickers=("NVO",)),
    Case("short seller's report on a holding company", "real", "2 May 2023", "the report names the company; the filer is a partnership", [
        _wire("Hindenburg Research discloses short position in Icahn Enterprises", 7 * HOUR, orgs=("Icahn Enterprises",)),
        _radar("IEP", 6 * HOUR, -20.0),
    ], tickers=("IEP",)),
    Case("export charge", "real", "16 Apr 2025", "announced after the close in an 8-K; a 7% fall, under the 8% bars", [
        _filing("NVDA", 20 * HOUR, "8-K", "charge on export licence requirement", "item:2.06"),
        _wire("Nvidia expects $5.5 billion charge on H20 export curbs to China", 19 * HOUR, orgs=("Nvidia",)),
        _radar("NVDA", 5 * HOUR, -7.0),
    ], tickers=("NVDA",)),
    Case("bookings miss pulls equipment peers", "real", "15 Oct 2024", "results published a day early by mistake; peers fall 5-6%", [
        _wire("ASML cuts 2025 sales forecast after bookings miss", 6 * HOUR, orgs=("ASML",)),
        _radar("ASML", 5 * HOUR, -16.0),
        _radar("LRCX", 4.5 * HOUR, -6.0),
        _radar("AMAT", 4.5 * HOUR, -5.0),
    ], tickers=("ASML", "LRCX", "AMAT")),
    Case("accounting restatement", "daily", "any day", "an 8-K item 4.02 after the close, the fall at the open", [
        _filing("PLAB", 20 * HOUR, "8-K", "non-reliance on previously issued financial statements", "item:4.02"),
        _wire("Photronics says prior financial statements should no longer be relied upon", 19 * HOUR, orgs=("Photronics",)),
        _radar("PLAB", 5 * HOUR, -14.0),
    ], tickers=("PLAB",)),
    Case("delisting notice", "daily", "any day", "an 8-K item 3.01; the stock was already weak", [
        _filing("WOLF", 20 * HOUR, "8-K", "notice of delisting or failure to satisfy a listing rule", "item:3.01"),
        _radar("WOLF", 5 * HOUR, -11.0),
    ], tickers=("WOLF",)),
    # ── Daily noise: none of these should be said ─────────────────────────────────────────────────────────────────────────
    Case("noise: split day", "noise", "any day", "a 10-for-1 split looks like a 90% fall to a naive move", [
        _wire("Nvidia 10-for-1 stock split takes effect", 6 * HOUR),
        _radar("NVDA", 3 * HOUR, 0.8),
    ], quiet=True),
    Case("noise: ex-dividend day", "noise", "any day", "the price drops by the dividend", [
        _wire("Verizon goes ex-dividend today", 5 * HOUR, orgs=("Verizon",)),
        _radar("VZ", 3 * HOUR, -1.6),
    ], quiet=True),
    Case("noise: ordinary quarterly report", "noise", "any day", "a 10-Q, a small beat, a small move", [
        _filing("KO", 10 * HOUR, "10-Q", "quarterly report", anomaly=0.55),
        _eps("KO", 9 * HOUR, 2.1),
        _radar("KO", 3 * HOUR, 1.2),
    ], quiet=True),
    Case("noise: the rainforest, not the retailer", "noise", "any day", "a word collision on a day the stock dips", [
        _wire("Amazon rainforest fires spread across Brazil", 5 * HOUR),
        _radar("AMZN", 3 * HOUR, -2.4),
    ], quiet=True),
    Case("noise: the fruit, not the phone maker", "noise", "any day", "a word collision on a day the stock dips", [
        _wire("Apple orchard harvest hit by late frost", 5 * HOUR),
        _radar("AAPL", 3 * HOUR, -2.1),
    ], quiet=True),
    Case("noise: price target, not the retailer", "noise", "any day", "a word collision", [
        _wire("Analysts lift price target on gold to $5,000", 5 * HOUR),
        _radar("TGT", 3 * HOUR, -1.9),
    ], quiet=True),
    Case("noise: intelligence officials", "noise", "any day", "a word collision", [
        _wire("Western intel officials warn of rising cyber threats", 5 * HOUR),
        _radar("INTC", 3 * HOUR, -2.2),
    ], quiet=True),
    Case("noise: market wrap", "noise", "any day", "a recap headline and a few ordinary dips", [
        _wire("Stocks slip as Treasury yields edge higher", 3 * HOUR),
        _radar("AAPL", 2 * HOUR, -1.1), _radar("MSFT", 2 * HOUR, -0.9), _radar("JPM", 2 * HOUR, -1.3),
    ], quiet=True),
    Case("noise: index rebalance", "noise", "quarterly", "huge closing blocks, no move, no story", [
        _block("AAPL", 2 * HOUR, 900.0, "aggressor_buy"), _block("MSFT", 2 * HOUR, 800.0, "aggressor_buy"),
        _radar("AAPL", 1 * HOUR, 0.4), _radar("MSFT", 1 * HOUR, 0.2),
    ], quiet=True),
    Case("noise: options expiry", "noise", "monthly", "lots of flow, nothing behind it", [
        _flow("SPY", 5 * HOUR, "put", 400), _flow("SPY", 4 * HOUR, "call", 380), _flow("QQQ", 3 * HOUR, "put", 300),
        _radar("SPY", 2 * HOUR, 0.3),
    ], quiet=True),
    Case("noise: two unrelated falls", "noise", "any day", "a retailer and a software firm fall on one day, no story", [
        _radar("TGT", 4 * HOUR, -10.0), _radar("CRWD", 3 * HOUR, -9.0),
    ], quiet=True),
]


@dataclass(frozen=True)
class Said:
    """One alert, placed in time."""
    beat: int                   # which beat, in arrival order, set it off
    hours_ago: float            # when, in hours before the case's last moment
    rule_id: str
    entity: Optional[str]
    tier: str
    evidence_hours: float       # the oldest evidence it used, in hours before it was said (0 for a standalone rule)


class _Clock:
    """The event store measures every window back from the wall clock. A replay spanning days steps that clock to each event's
    own time, as it would read live; without it, an event replayed as a week old finds nothing in its own 24 hours."""

    def __init__(self) -> None:
        self.now = time.time()

    def time(self) -> float:
        return self.now

    def __getattr__(self, name: str):
        return getattr(time, name)


# Where a case written in relative time ends: a fixed Thursday, 15:50 ET (18 Dec 2026). Windows on stock triggers skip days with no
# US session, so a case ending "now" would give one answer on a Wednesday and another on a Monday.
REPLAY_END = datetime(2026, 12, 17, 20, 50, tzinfo=timezone.utc)
STOCK_SOURCES = ("alpaca_quant_radar", "finnhub_equities")      # radar volume spikes and watched-name candles: single stocks


async def replay_said(beats: Sequence[Beat], before_fix: bool = False, end: Optional[datetime] = None) -> List[Said]:
    """Every event in arrival order through the shipped rules, each judged at its own time; what was said, when and on what.

    before_fix=True is the platform before 16 Dec 2026: a radar event carried no price move and a volume-only score.
    end: the case's real last moment, so it replays on its own calendar (18 Dec 2026: windows skip days with no US session);
    by default REPLAY_END."""
    from services.correlation import event_store as store_module
    from services.correlation.main import evaluate_dynamic_rules

    install_shipped_rules()
    end = end or REPLAY_END
    clock = _Clock()
    store = store_module.EventStore(redis_client=InMemoryRedis(), db_client=RecordingDB([]))
    said: List[Said] = []
    when: Dict[str, float] = {}
    ordered = sorted(beats, key=lambda b: -b.minutes_before)          # stable: beats at one moment keep the order written
    with mock.patch.object(store_module, "time", clock):
        for i, beat in enumerate(ordered):
            if beat.source == "alpaca_quant_radar":
                beat = Beat(**{**beat.__dict__, "move_pct": None} if before_fix else
                            {**beat.__dict__, "anomaly": day_moves.lifted(beat.anomaly, beat.move_pct)})
            event = _event(beat, end)
            for ztag in region_zone_tags(event.region):
                if ztag not in event.tags:
                    event.tags.append(ztag)
            if beat.source in STOCK_SOURCES and beat.move_pct is not None:     # as the enricher does (17 Dec 2026)
                event.tags += [t for t in peer_links.tags(beat.entity_id, PEERS.get(beat.entity_id, ())) if t not in event.tags]
                if event.financial_data is not None:                          # the radar and candle enrichers say "equity" (18 Dec)
                    event.financial_data.instrument_type = "equity"
            add_subjects(event, REGISTRY)
            at = event.occurred_at.timestamp()
            clock.now = at + 1.0
            when[str(event.event_id)] = at
            for c in await evaluate_dynamic_rules(event, store):
                ages = [at - when[e] for e in c.supporting_event_ids if e in when and e != str(event.event_id)]
                said.append(Said(i, round(beat.minutes_before / HOUR, 2), c.rule_id, c.primary_entity_id,
                                 str(getattr(c.alert_tier, "value", c.alert_tier)), round(max(ages, default=0.0) / 3600.0, 2)))
            store._db.rows.append(_as_row(event))
            await store.add_event(event)
    return said


async def replay(case: Case, before_fix: bool = False) -> dict:
    """{rule_id: times fired} for one case (replay_said, counted)."""
    fired: dict = {}
    for s in await replay_said(case.beats, before_fix):
        fired[s.rule_id] = fired.get(s.rule_id, 0) + 1
    return fired


# ── The agents' own checks (17 Dec 2026, expansion N6; reports/Agents in the crisis replay pre-registration - 17 Dec.md) ──

READ_Z = 4.0                    # every stock read as if the divergence watch had fired at this many sigma (the cases hold no peer prices)
REF_MOVE = 0.015                # the peers' move, the other way, that the read assumes
GAP_SESSIONS = 60


@dataclass(frozen=True)
class AgentReading:
    case: str
    ticker: str
    move_pct: float
    news_alone: int                     # wires naming this stock and no other listed company
    divergence: Optional[dv.Divergence]
    verdict: rp.Verdict


def _named_alone(beat: Beat, ticker: str) -> bool:
    names = {n for n in beat.named_entities if n in LISTED and len(n) <= 5}
    return names == {ticker}


def _references(ret: float) -> Dict[str, dv.Reference]:
    """Peers that moved REF_MOVE the other way, with a gap history whose spread puts today's gap just over READ_Z sigma."""
    ref = -math.copysign(REF_MOVE, ret)
    spread = abs(ret - ref) / (READ_Z * 1.01) / math.sqrt(GAP_SESSIONS / (GAP_SESSIONS - 1))
    history = [spread if i % 2 else -spread for i in range(GAP_SESSIONS)]
    return {"sympathy": (ref, history, ("PEER1", "PEER2", "PEER3"))}


def agent_readings(case: Case) -> List[AgentReading]:
    """What the divergence watch and the regime label would say about each stock in the case that moved 2% or more, built from the
    case's beats the way services/agents/regime_annotation.build_packet reads the database. No model calls."""
    moves: Dict[str, float] = {}
    for b in case.beats:
        if b.event_type == "market_anomaly" and b.source in STOCK_SOURCES and b.move_pct is not None:
            moves.setdefault(b.entity_id, float(b.move_pct))
    out = []
    for ticker, move in moves.items():
        ret = move / 100.0
        if abs(ret) < dv.MOVE_MIN:
            continue
        mine = [b for b in case.beats if b.entity_id == ticker or f"exposes:{ticker}" in b.tags]
        items = sorted({t.split(":", 1)[1] for b in mine if b.event_type == "filing" for t in b.tags if t.startswith("item:")})
        alone = [b.headline for b in case.beats if b.event_type == "headline" and _named_alone(b, ticker)]
        news = len(alone)
        cluster_tags = [b.tags for b in mine if b.event_type == "insider_cluster"]
        joined = " ".join(t for tl in cluster_tags for t in tl)
        insider = None if not cluster_tags else (1.0 if "buy" in joined and "sell" not in joined else
                                                 -1.0 if "sell" in joined and "buy" not in joined else 0.0)
        packet = rp.Packet(
            residual_z=math.copysign(READ_Z, ret),
            adverse_8k_items=[i for i in items if i in rp.ADVERSE_8K_ITEMS],
            catalyst_8k_items=[i for i in items if i in rp.CATALYST_8K_ITEMS],
            earnings_surprise=ret if any(b.event_type == "earnings_surprise" for b in mine) else 0.0,
            news_articles=news,
            news_kinds=reported_causes.kinds_in(alone),       # as regime_annotation reads the live single-name headlines
            insider_net=insider,
        )
        out.append(AgentReading(case.name, ticker, move, news, dv.detect(ticker, ret, _references(ret), news=news > 0),
                                rp.classify(packet)))
    return out

