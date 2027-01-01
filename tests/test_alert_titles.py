"""ALERT_TITLES_SAY_WHAT_MOVED: headline and ship alerts say what moved, when and where; what fires does not change (1 Jan 2027)."""
import asyncio
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from services.correlation import main as corr
from services.correlation.event_store import EventStore
from shared.models import NormalizedEvent
from shared.models.events import Entity, VesselData
from shared.utils import alert_read, alert_titles, switches
from tests.integration.market_scenarios import InMemoryRedis
from tests.test_correlation_switches import _clean, _Db, _event  # noqa: F401

ROOT = Path(__file__).resolve().parents[1]
NEWS, SHIPS = "rule_news_financial_impact", "rule_maritime_chokepoint_evasion"
HOUR = 3600
STORY = "CNN reports talks on the strait have stalled"


def _bar(ticker, pct, age, span="15 minutes"):
    line = f"🟢 {ticker} {'rose' if pct > 0 else 'fell'} {abs(pct):.2f}% in {span} on $2.1M of trading"
    return _event("market_anomaly", ticker, 0.7, (f"subject:stock:{ticker}",), age=age, headline=line,
                  financial_data={"ticker": ticker, "instrument_type": "equity", "change_pct_day": 9.9})


def _block(ticker, age):
    return _event("equity_block", ticker, 0.7, (f"subject:stock:{ticker}",), age=age, headline=f"Block trade in {ticker}")


def _news(*tickers):
    return _event("headline", "CNN", 0.6, [t for x in tickers for t in (f"exposes:{x}", f"subject:stock:{x}", x)], headline=STORY)


def _ship(kind, number, name, lat, lon, headline, age=0, flags=(), **vessel):
    return NormalizedEvent(type=kind, source="test", occurred_at=datetime.now(timezone.utc) - timedelta(seconds=age), anomaly_score=0.7, headline=headline,
                           primary_entity=Entity(id=number, name=name, type="vessel", flags=list(flags)), region="Taiwan Strait", latitude=lat, longitude=lon,
                           vessel_data=VesselData(mmsi=number, **vessel), tags=["maritime"])


def _alerts(rule_id, evidence, trigger):
    corr._dynamic_rules_cache.clear()
    corr._dynamic_rules_cache[rule_id] = next(r for r in corr.SHIPPED_RULES if r["rule_id"] == rule_id)

    async def go():
        store = EventStore(InMemoryRedis(), _Db())
        for e in evidence:
            await store.add_event(e)
        return await corr.evaluate_dynamic_rules(trigger, store)

    return asyncio.run(go())


def _both(monkeypatch, *args):
    monkeypatch.delenv(switches.ALERT_TITLES_SAY_WHAT_MOVED, raising=False)
    off = _alerts(*args)
    monkeypatch.setenv(switches.ALERT_TITLES_SAY_WHAT_MOVED, "1")
    return off, _alerts(*args)


def test_the_headline_alert_names_the_stocks_their_own_bar_and_the_order(monkeypatch) -> None:
    [off], [on] = _both(monkeypatch, NEWS, [_bar("FRO", 1.26, 15 * HOUR), _bar("FRO", 0.3, 16 * HOUR), _bar("DHT", -2.14, 22 * HOUR)], _news("FRO", "DHT"))
    assert off.summary_headline.startswith("Headline Market Impact Convergence: CNN [matched: ")
    assert on.summary_headline == f"DHT fell 2.1% in 15 minutes and FRO rose 1.3% in 15 minutes, 15 to 22 hours before this story: {STORY}"
    assert on.description.startswith(f"{on.summary_headline}. The trading came first, so it is not a reaction to this report. Evidence: 3 price moves. Related: ")


def test_nothing_but_words_changes(monkeypatch) -> None:
    [off], [on] = _both(monkeypatch, NEWS, [_bar("UAL", -2.1, HOUR), _bar("DAL", -1.8, HOUR)], _news("UAL", "DAL"))
    for field in ("rule_id", "rule_name", "alert_tier", "confidence_score", "primary_entity_id", "primary_entity_name", "entity_ids", "entity_names",
                  "supporting_headlines", "code_settings", "tags"):
        assert getattr(off, field) == getattr(on, field), field


def test_trades_without_a_stated_move_are_named_by_their_stock(monkeypatch) -> None:
    _, [on] = _both(monkeypatch, NEWS, [_block("UAL", 2 * HOUR), _block("UAL", 3 * HOUR), _block("DAL", 3 * HOUR)], _news("UAL", "DAL"))
    assert on.summary_headline == f"UAL: 2 block trades (and trades in 1 more), 2 to 3 hours before this story: {STORY}"


@pytest.mark.parametrize("minutes, words", [([-900, -1320], "15 to 22 hours before it"), ([-30], "30 minutes before it"), ([45, 180], "45 minutes to 3 hours after it"),
                                            ([-5, 5], "some before and some after it"), ([None], "around the time of it"), ([-5, None], "around the time of it"),
                                            ([0.2], "in the same minute as it"), ([-1.0], "1 minute before it"), ([-3000], "2 days before it")])
def test_the_order_is_said_only_as_far_as_it_is_known(minutes, words) -> None:
    assert alert_titles.when(minutes, "it") == words


def test_the_note_on_order_needs_every_time() -> None:
    story = {"type": "headline", "headline": "x", "occurred_at_epoch": 1_790_000_100.0}
    old, late, unknown = ({"occurred_at_epoch": t} for t in (1_790_000_007.0, 1_790_000_207.0, None))
    assert alert_titles.order_note(story, [old]) and not alert_titles.order_note(story, [old, late]) and not alert_titles.order_note(story, [old, unknown])


def test_the_ship_alert_names_the_ship_its_state_and_the_distance(monkeypatch) -> None:
    tanker = _ship("vessel_dark", "352978150", "GOYA", 24.0, 119.0, "Tanker 'GOYA' went dark in Taiwan Strait after 24.5h of AIS silence",
                   flags=["sanctioned_kw:goya"], vessel_type="Tanker", gap_hours=24.5, speed_knots=0.2)
    near = _ship("vessel_dark", "412000001", "MIN YU", 24.5, 119.0, "Fishing 'MIN YU' went dark in Taiwan Strait after 13h of AIS silence", age=HOUR)
    pair = _ship("vessel_sts", "215835000", "DETROIT", 25.0, 119.0, "Possible STS: DETROIT alongside MMSI 352978150 for 7.13h at 0.022 nm", age=HOUR)
    [off], [on] = _both(monkeypatch, SHIPS, [near, pair], tanker)
    assert off.summary_headline.startswith("Chokepoint AIS Evasion: GOYA")
    assert on.summary_headline == ("Taiwan Strait: Tanker 'GOYA' (flag PA, its name is on a sanctions list) silent for 24 hours, last seen stopped. "
                                   "Alongside it: 1 vessel gone dark, 1 ship-to-ship contact, 30 to 60 nautical miles away")
    assert on.tags == [*off.tags, "alert_group:taiwan strait"] and on.alert_tier == off.alert_tier
    _, [on] = _both(monkeypatch, SHIPS, [near, tanker], pair)
    assert on.summary_headline.startswith("Taiwan Strait: Ship 'DETROIT' (flag MT) beside ship 352978150 (flag PA) for 7 hours, a possible transfer. Alongside it: ")


def test_what_is_not_known_is_left_out() -> None:
    bare = {"type": "vessel_dark", "region": "unknown waters", "entity_id": "999000111"}
    assert alert_titles.ship_line(bare, []) == "Open water: Ship without a name, number 999000111 gone silent"
    assert alert_titles.ship_line({**bare, "region": "Persian Gulf"}, [bare], 3).endswith("Alongside it: 1 vessel gone dark. 3 more held back there since the last alert")
    assert alert_titles.ship_line({"type": "vessel_sts", "headline": "no figures"}, []) is None and alert_titles.news_line({"type": "headline", "headline": "x"}, []) is None


def test_other_rules_keep_their_words(monkeypatch) -> None:
    monkeypatch.setenv(switches.ALERT_TITLES_SAY_WHAT_MOVED, "1")
    others = {r["rule_id"] for r in corr.SHIPPED_RULES} - alert_titles.NEWS_RULES - alert_titles.SHIP_RULES
    assert len(others) > 20 and all(alert_titles.line_for(r, _news("UAL"), []) is None for r in others)
    assert "\nALERT_TITLES_SAY_WHAT_MOVED=\n" in (ROOT / ".env.example").read_text(encoding="utf-8")


def test_the_model_that_reads_an_alert_still_finds_its_lines(monkeypatch) -> None:
    _, [on] = _both(monkeypatch, NEWS, [_bar("UAL", -2.1, HOUR), _bar("DAL", -1.8, HOUR)], _news("UAL", "DAL"))
    lines = alert_read.facts(on.summary_headline, on.description, on.supporting_headlines)
    assert any(line.startswith("🟢 UAL fell 2.10%") for line in lines)
