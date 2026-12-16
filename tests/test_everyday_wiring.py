"""The 16 Dec everyday-coverage items as wired into the services (reports/Everyday coverage pre-registration - 16 Dec.md)."""
from __future__ import annotations

import asyncio
import importlib.util
import sys
import uuid
from datetime import date, datetime, timezone
from pathlib import Path

from shared.models import NormalizedEvent, RawEvent
from shared.models.events import Entity, EntityType, EventType, event_move_pct
from shared.utils import cross_asset as ca
from shared.utils import day_moves, dividends, move_claims, move_recap, sector_wave

ROOT = Path(__file__).resolve().parents[1]
NOW = datetime(2026, 12, 16, 21, 30, tzinfo=timezone.utc)


def _load(name: str, rel: str):
    spec = importlib.util.spec_from_file_location(name, ROOT / rel)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


def _enricher():
    from services.enrichment.enrichers.tradfi import TradFiEnricher
    return TradFiEnricher.__new__(TradFiEnricher)


# ── E1: Alpaca headlines reach the rules as company headlines ──

def test_a_stored_alpaca_row_becomes_a_company_headline_for_the_rules() -> None:
    from services.correlation.stock_news_scorer import _EVENT_SQL, live_event
    row = (str(uuid.uuid4()), "alpaca_news", NOW, NOW, "Alkermes gains on mid-stage trial win",
           ["stock_news", "exposes:ALKS", "subject:stock:ALKS"], 0.93, "ALKS", {"ticker": "ALKS"}, 0.5)
    e = live_event(row)
    assert e.type == EventType.HEADLINE and e.primary_entity.id == "ALKS" and e.primary_entity.type == EntityType.COMPANY
    assert e.anomaly_score == 0.5 and "subject:stock:ALKS" in e.tags
    assert "primary_entity_type" in _EVENT_SQL and "'company'" in _EVENT_SQL


def test_the_rules_get_alpaca_news_only_after_the_rows_are_stored() -> None:
    src = (ROOT / "services/correlation/stock_news_scorer.py").read_text(encoding="utf-8")
    body = src[src.index("        if live:"):src.index("        if history:")]
    assert body.index("execute_many(_EVENT_SQL, live)") < body.index("self._on_live(")   # persist before publish
    assert 'swallowed("correlation.stock_news_scorer.on_live"' in body


# ── E2, E4: headlines refiled under their one stock, recaps labelled ──

def _headline(primary: str, kind: EntityType, source: str, text: str, tags):
    return NormalizedEvent(event_id=str(uuid.uuid4()), type=EventType.HEADLINE, occurred_at=NOW, source=source, headline=text,
                           tags=list(tags), primary_entity=Entity(id=primary, type=kind, name=primary))


def test_a_publisher_filed_headline_takes_its_stock_and_a_recap_is_labelled() -> None:
    from services.enrichment.main import label_headline
    e = _headline("seekingalpha_currents", EntityType.MEDIA_SOURCE, "seekingalpha_currents",
                  "Alkermes gains on mid-stage trial win", ["alks", "subject:stock:ALKS"])
    label_headline(e)
    assert e.primary_entity.id == "ALKS" and e.primary_entity.type == EntityType.COMPANY and move_recap.TAG not in e.tags
    r = _headline("seekingalpha_currents", EntityType.MEDIA_SOURCE, "seekingalpha_currents", "Why Sandisk Stock Fell Today",
                  ["sndk", "subject:stock:SNDK"])
    label_headline(r)
    assert move_recap.TAG in r.tags


def test_a_company_headline_keeps_its_subject() -> None:
    from services.enrichment.main import label_headline
    e = _headline("AG", EntityType.COMPANY, "seekingalpha_currents", "First Majestic Silver to buy Endeavour Silver",
                  ["subject:stock:AG", "subject:stock:EXK"])
    label_headline(e)
    assert e.primary_entity.id == "AG"


# ── E4 and R1 in the rule definitions ──

def _rules():
    from services.correlation.main import RULE_DEFINITION_VERSION, SHIPPED_RULES
    return RULE_DEFINITION_VERSION, {r["rule_id"]: r for r in SHIPPED_RULES}


def test_recaps_are_neither_the_cause_nor_the_trigger_of_a_shock_alert() -> None:
    version, rules = _rules()
    assert version >= 12
    assert rules["rule_trial_shock_after_news"]["correlations"][0]["exclude_tags"] == [move_recap.TAG]
    assert move_recap.TAG in rules["rule_trial_news_after_shock"]["conditions"]["tags_none"]
    wave = rules["rule_trial_sector_wave_cause"]
    assert wave["conditions"]["tags_all"] == ["sector_wave"] and wave["trial"] and wave["ungraded"]
    assert wave["correlations"][0]["shared_tags"] and wave["correlations"][0]["precedes_trigger"]
    assert rules["rule_event_stablecoin_depeg"]["standalone"] and rules["rule_event_trading_halt"]["standalone"]


def test_the_rule_window_drops_excluded_tags_in_both_halves() -> None:
    src = (ROOT / "services/correlation/event_store.py").read_text(encoding="utf-8")
    assert src.count("exclude_tags") >= 5 and "NOT (coalesce(tags, '{{}}') &&" in src


# ── E5: 8-K reasons ──

def test_an_8k_carries_its_item_tags() -> None:
    raw = RawEvent(source="sec_edgar", type="filing", occurred_at=NOW,
                   raw_payload={"ticker": "ACME", "form_type": "8-K", "company_name": "Acme", "items": ["5.02", "9.01"]})
    e = asyncio.run(_enricher()._enrich_sec_filing(raw, raw.raw_payload))
    assert {"8k_item:5.02", "officer_change", "8k_item:9.01", "material_event"} <= set(e.tags)


# ── R1: a sector moving together ──

def test_a_sector_wave_is_one_event_filed_under_the_sector() -> None:
    members = [("CIEN", 11.0), ("CRWV", 10.5), ("CLS", 10.4), ("TSEM", 9.5), ("SNDK", 9.2), ("WDC", 9.0)]
    raw = RawEvent(source=sector_wave.SOURCE, type=sector_wave.RAW_TYPE, occurred_at=NOW,
                   raw_payload=sector_wave.payload("Information Technology", "up", members, 1.3))
    e = asyncio.run(_enricher().enrich(raw))
    assert e.primary_entity.id == "SECTOR:INFORMATION_TECHNOLOGY" and "sector_wave" in e.tags and "cien" in e.tags
    assert "6 stocks up" in e.headline and e.anomaly_score >= 0.6 and event_move_pct(e) is None


# ── C1: after hours ──

def test_an_after_hours_trade_is_read_against_the_regular_close() -> None:
    watch = _load("after_hours_watch", "services/collector-radar/after_hours_watch.py")
    snap = {"dailyBar": {"t": "2026-12-16T05:00:00Z", "c": 69.93}, "latestTrade": {"t": "2026-12-16T21:24:00Z", "p": 62.9}}
    got = watch.read_snapshot(snap, "2026-12-16")
    assert got and round(got["pct"], 2) == -10.05
    regular = {"dailyBar": {"t": "2026-12-16T05:00:00Z", "c": 69.93}, "latestTrade": {"t": "2026-12-16T20:59:00Z", "p": 69.93}}
    assert watch.read_snapshot(regular, "2026-12-16") is None
    assert watch.in_window(NOW) and not watch.in_window(datetime(2026, 12, 16, 15, 0, tzinfo=timezone.utc))


def test_an_after_hours_event_is_a_sharp_move_the_shock_rules_can_read() -> None:
    raw = RawEvent(source=day_moves.SOURCE, type=day_moves.RAW_TYPE, occurred_at=NOW,
                   raw_payload={"ticker": "LEN", "session": "after_hours", "after_hours_pct": -10.05, "prev_close": 69.93,
                                "last_price": 62.9, "market_cap_usd": 2e10})
    e = asyncio.run(_enricher().enrich(raw))
    assert e.primary_entity.id == "LEN" and day_moves.AFTER_HOURS_TAG in e.tags
    assert event_move_pct(e) == -10.05 and e.anomaly_score >= 0.6


# ── C3: Treasury auctions ──

def test_an_unusual_auction_is_a_finished_macro_event() -> None:
    mod = _load("treasury_auctions", "services/collector-macro/treasury_auctions.py")
    row = {"cusip": "91282CXX1", "auction_date": date(2026, 12, 10), "security_type": "Note", "security_term": "10-Year",
           "bid_to_cover": 2.25, "high_yield": 4.21, "dealer_share": 24.0, "cash_management": False,
           "published_at": datetime(2026, 12, 10, 18, 10, tzinfo=timezone.utc)}
    s = {"side": "weak", "demand_z": -2.4, "bid_to_cover_z": -2.4, "dealer_share_z": 2.0, "compared_with": 6}
    e = mod.auction_event(row, s)
    assert e.type == EventType.MACRO_RELEASE and e.primary_entity.id == "MACRO:UST_10_YEAR"
    assert "treasury_auction_weak" in e.tags and e.anomaly_score > 0.6
    assert e.event_id == mod.auction_event(row, s).event_id


# ── X1, X2: market days and dividends ──

def test_market_funds_are_watched_with_their_own_bar() -> None:
    assert {"SPY", "QQQ", "IWM", "SMH", "TLT", "HYG", "VIXY"} <= set(ca.FUNDS)
    assert ca.threshold("SPY", 1.0) == 2.5 and ca.threshold("SPY", None) == 10.0
    symbol, headline, tags = ca.describe("SPY", -3.6)
    assert symbol == "SPY" and "S&P 500 -3.6%" in headline and "market_day" in tags


def test_an_ex_dividend_day_is_not_a_fall() -> None:
    body = {"corporate_actions": {"cash_dividends": [
        {"symbol": "TUR", "ex_date": "2026-12-15", "rate": 1.632118}, {"symbol": "EWY", "ex_date": "2026-12-15", "rate": 5.981802},
        {"symbol": "GREK", "ex_date": "2026-12-01", "rate": 0.5}]}}
    cash = dividends.cash_on(body, "2026-12-15")
    assert set(cash) == {"TUR", "EWY"}
    assert abs(dividends.adjusted_move(27.5, 28.97, cash["TUR"])) < 1.0        # -5.1% raw; about +0.6% once the dividend is off
    assert dividends.adjusted_move(27.5, 28.97, None) < -5.0
    assert dividends.adjusted_move(1.0, 1.0, 2.0) is None and dividends.cash_on("not json", "2026-12-15") == {}


# ── X3: a scenario that gets a cited move backwards ──

def test_a_scenario_that_reverses_a_cited_move_is_held_back() -> None:
    from services.reasoning.scenario_generator import _misstates_a_move

    class _Cluster:
        summary_headline = "Unusual Day in a Commodity or Country Fund: EWY"
        description = ""
        supporting_headlines = ["South Korea -14.1% on the day (EWY), an unusual move for it"]

    class _Scenario:
        headline = "FRO shipping index falls while EWY energy fund rises amid Strait of Hormuz tension"

    assert _misstates_a_move(_Scenario(), _Cluster())
    _Scenario.headline = "EWY slides as chip export fears mount"
    assert not _misstates_a_move(_Scenario(), _Cluster())
    assert move_claims.moves_in(["ALKS up 27.1% on the day, 25.8 points more than SPY"]) == {"ALKS": 27.1}


# ── A1: the analyst's $1B admission ──

def test_the_analyst_admits_stock_shock_alerts_from_one_billion_within_its_cap() -> None:
    from services.agents import analyst_agent as aa
    assert aa.SHOCK_RULES == {"rule_trial_shock_after_news", "rule_trial_shock_after_filing", "rule_trial_news_after_shock"}
    assert aa.SHOCK_MIN_CAP_USD == 1e9 and aa.DAILY_CAP == 24
    src = (ROOT / "services/agents/analyst_agent.py").read_text(encoding="utf-8")
    assert 'strategy="analyst_shock" if shock else "analyst"' in src
