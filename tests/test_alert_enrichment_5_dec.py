"""The six enrichment items of 5 December 2026: context and holdings on every stored alert, follow-ups, background lines, market prices, the
picture across assets and the calendar, and the registered catch-up test's rules."""
import asyncio
import json
import math
from datetime import date, timedelta

from services.alert_manager.formatters.telegram import format_correlation
from services.correlation import theme_watch as tw
from services.correlation.event_store import EventStore
from shared.models import AlertTier, CorrelationCluster
from shared.utils import alert_background as ab
from shared.utils import alert_context as ac
from shared.utils import coming_events as ce
from shared.utils import connected_catchup as cc
from shared.utils import market_odds as mo
from shared.utils import theme_followup as tf
from shared.utils import themes as th
from shared.utils.signal_store import AUTO_TRADE_BOOK_KEY


def _days(n, start=date(2025, 1, 1)):
    out, d = [], start
    while len(out) < n:
        if d.weekday() < 5:
            out.append(d)
        d += timedelta(days=1)
    return out


def _alert(tier=AlertTier.ALERT, rule="PEERS", entities=("NVDA", "AMD")):
    return CorrelationCluster(rule_id=rule, rule_name="Peers", alert_tier=tier, primary_domain="tradfi", confidence_score=0.4,
                              summary_headline="h", trigger_event_id="00000000-0000-0000-0000-000000000001", supporting_event_ids=[],
                              primary_entity_id=entities[0], entity_ids=list(entities), entity_names=list(entities), description="Peers.", tags=["p"])


class _Raw:
    def __init__(self, hashes=None, kv=None):
        self.hashes, self.kv = hashes or {}, kv or {}

    async def hmget(self, key, fields):
        return [self.hashes.get(key, {}).get(f) for f in fields]

    async def get(self, key):
        return self.kv.get(key)


def _stored():
    return json.dumps({"lines": ["AMD -5.0% on 2026-12-04."], "tags": ["theme:semis"], "facts": {"AMD": {"own": -0.05}}, "headlines": ["Chips slide"]})


def test_an_alert_from_any_service_gets_stored_context_and_holdings_and_nothing_graded_changes():
    raw = _Raw({ac.CONTEXT_KEY: {"AMD": _stored()}}, {AUTO_TRADE_BOOK_KEY: json.dumps({"long": ["AMD"], "short": ["KO"]})})
    c = _alert()
    asyncio.run(EventStore(raw, None)._join_context(c))
    assert ac.HEADER in c.description and "AMD -5.0%" in c.description and "theme:semis" in c.tags
    assert c.metrics_summary["paper_book"] == {"long": ["AMD"], "short": []}
    assert "paper book" not in c.description.lower(), "holdings stay out of the text a model reads"
    assert (c.rule_id, c.alert_tier, c.confidence_score, c.primary_entity_id) == ("PEERS", AlertTier.ALERT, 0.4, "NVDA")
    once = c.description
    asyncio.run(EventStore(raw, None)._join_context(c))
    assert c.description == once, "a parked write tried again adds nothing twice"
    assert "In the paper book: long AMD" in format_correlation(c).replace("\\", "")


def test_a_watch_row_and_a_broken_store_leave_the_alert_alone():
    quiet = _alert(AlertTier.WATCH)
    asyncio.run(EventStore(_Raw({ac.CONTEXT_KEY: {"AMD": _stored()}}), None)._join_context(quiet))
    assert quiet.description == "Peers."

    class _Broken:
        async def hmget(self, *a):
            raise OSError("down")

    c = _alert()
    asyncio.run(EventStore(_Broken(), None)._join_context(c))
    assert c.description == "Peers."


def test_what_followed_waits_for_the_sessions_and_is_signed_by_the_alerts_direction():
    days = _days(10)
    closes = {th.BENCH: {d: 100.0 for d in days}, "SMH": {d: 100.0 - i for i, d in enumerate(days)}, "KO": {d: 50.0 for d in days}}
    metrics = {"session": str(days[2]), "relative": -0.05}
    one = tf.after("THEME_MOVE", "SMH", metrics, closes, 1)
    assert one["continued"] is True and one["relative"] < 0 and one["beyond"] == 0.0
    assert tf.after("THEME_MOVE", "SMH", {"session": str(days[-1]), "relative": -0.05}, closes, 1) is None
    assert tf.after("THEME_MOVE", "SMH", {"session": "2030-01-01", "relative": -0.05}, closes, 1) is None
    assert "continued" in tf.line("Chips fall", one)


def test_background_lines_are_dated_labelled_and_capped():
    today = date(2026, 12, 4)
    data = {"wiki": {"NVDA": (math.log(8.2), today - timedelta(days=1)), "KO": (math.log(1.1), today)},
            "straits": [(today - timedelta(days=5), "Strait of Hormuz: tanker transits -40%"), (today - timedelta(days=40), "Old")]}
    got = ab.lines("STOCK_CATALYST", "", ["NVDA", "KO"], data, today)
    assert len(got) == 1 and "8.2x" in got[0] and ab.LABEL in got[0] and "in the week to 25 Nov" in got[0]
    straits = ab.lines("THEME_MOVE", "energy", ["XOM"], data, today)
    assert len(straits) == 1 and "IMF PortWatch" in straits[0] and ab.STRAIT_LABEL in straits[0]
    assert ab.lines("THEME_MOVE", "semis", ["NVDA"], data, today) == []


def test_a_market_price_is_shown_only_for_a_deep_unsettled_market_naming_the_subject():
    deep = {"question": "Will the Federal Reserve hike rates in December?", "yes_probability": 0.96, "total_volume": 8e6, "category": "Macro"}
    m = mo.parse("kalshi", json.dumps(deep))
    assert m.price == "yes 96%" and mo.matching([m], ["federal reserve"]) == [m] and mo.matching([m], ["serve"]) == []
    assert mo.parse("kalshi", {**deep, "total_volume": 10.0}) is None
    assert mo.parse("kalshi", {**deep, "yes_probability": 1.0}) is None
    assert mo.parse("polymarket", {**deep, "category": "Sports"}) is None
    assert mo.parse("kalshi", None) is None
    assert "not ours" in mo.lines([m])[0]


def test_the_calendar_lists_only_what_is_near_and_says_when_its_list_ends():
    today = date(2026, 12, 4)
    got = ce.lines(["NVDA", "KO"], {"NVDA": (date(2026, 12, 10), "amc"), "KO": (date(2027, 2, 1), None)}, today)
    assert got == ["Coming up (listed dates): NVDA reports 10 Dec after the close; US rate decision 09 Dec."]
    assert ce.next_decision(date(2030, 1, 1)) is None and ce.lines([], {}, date(2030, 1, 1)) == []


def test_the_picture_across_assets_needs_enough_of_them():
    days = _days(200)
    closes = {t: {d: 100.0 * (1.001 if i % 2 else 1.0) for i, d in enumerate(days)} for t, _ in th.ACROSS}
    closes["GLD"][days[-1]] = 90.0
    got = th.across(closes)
    assert "gold -10" in got and "(unusual)" in got
    assert th.across({th.BENCH: closes[th.BENCH]}) is None


def test_catch_up_units_are_the_quiet_connected_company_against_quiet_unconnected_ones():
    days = _days(140)
    names = ["SPY", "SRC", "TIE"] + [f"C{i:02d}" for i in range(60)]
    bars = {}
    for t in names:
        price, path = 100.0, {}
        for i, d in enumerate(days):
            price *= 1.01 if i % 2 else 1 / 1.01
            path[d] = (price, price)
        bars[t] = path
    bars["SPY"] = {d: (100.0, 100.0) for d in days}
    i = len(days) - 2
    prev = bars["SRC"][days[i - 1]][1]
    bars["SRC"][days[i]] = (prev, prev * 1.10)
    quiet = bars["TIE"][days[i - 1]][1]
    bars["TIE"][days[i]] = (quiet, quiet)
    bars["TIE"][days[i + 1]] = (quiet, quiet * 1.02)
    links = cc.neighbours([{"source": "customer", "a": "SRC", "b": "TIE"}])
    got = dict(cc.session_units(bars, days, links, i, 1))
    assert list(got) == ["TIE"] and got["TIE"] > 0
    assert cc.session_units(bars, days, links, i, 5) == [], "the sessions have not happened"


def test_the_verdict_says_nothing_until_the_sample_is_full():
    few = [(cc.FIRST_SESSION + timedelta(days=i), 0.01, 3) for i in range(10)]
    out = cc.verdict(few)
    assert out["verdict"].startswith("not judged") and "mean_excess" not in out
    full = [(cc.FIRST_SESSION + timedelta(days=i), 0.01 + 0.001 * (i % 3), 3) for i in range(cc.SESSIONS)]
    assert cc.verdict(full)["verdict"] == "catch-up supported"


class _AltDb:
    """Times come back as text from this database wrapper, and the straits come back in the order of their ids."""
    async def query(self, sql, *args):
        if "alt_data_reading" in sql:
            rows = {"CHOKEPOINT1": "Suez Canal: ship transits -30% on a year earlier", "CHOKEPOINT6": "Strait of Hormuz: ship transits -96% on a year earlier",
                    "CHOKEPOINT2": "Panama Canal: ship transits +28% on a year earlier"}
            return [{"id": i, "headline": rows[i], "occurred_at": "2026-11-29T00:00:00+00:00"} for i in sorted(args[0]) if i in rows]
        if "alt_wiki_attention" in args:
            return [{"ticker": "MDB", "value": math.log(4.0), "day": "2026-12-04"}]
        if "alt_retail_rel_yoy" in args:
            return [{"ticker": t, "value": -0.033, "day": "2026-12-03"} for t in ("WMT", "TGT")]
        if "census_retail_releases" in sql:
            return [{"at": "2026-11-17T13:30:00+00:00"}]
        if "feed = 'npm'" in sql:
            start = date(2025, 10, 1)
            return [{"series": "MDB", "obs_date": str(start + timedelta(days=i)), "value": 100.0 if i < 300 else 150.0} for i in range(430)]
        return []


def test_background_is_read_from_text_times_and_the_oil_straits_lead():
    today = date(2026, 12, 4)

    def said(kind, theme, stocks):
        data = asyncio.run(tw.load_background(_AltDb(), kind, stocks, theme, today))
        return ab.lines(kind, theme, stocks, data, today)

    oil = said("THEME_MOVE", "energy", ["XOM"])
    assert [x.split(":")[0] for x in oil] == ["Strait of Hormuz", "Suez Canal"] and "data of 29 Nov" in oil[0]
    assert "Panama Canal" not in " ".join(said("THEME_ROTATION", "shipping", ["FRO"])), "two lines: the oil straits come first"
    retail = said("THEME_MOVE", "retail", ["WMT", "TGT"])
    assert len(retail) == 1 and retail[0].startswith("WMT, TGT:") and "published 17 Nov" in retail[0]
    stock = said("STOCK_CATALYST", "", ["MDB"])
    assert "in the week to 02 Dec" in stock[0] and "mongodb +50%" in stock[1] and "not revenue" in stock[1]
    assert said("GROUP_MOVE", "", ["MDB"]) == []
