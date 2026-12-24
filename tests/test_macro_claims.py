"""Scenario signals on futures, yields, the dollar and coins; headline lookups; the probability grading (24 Dec 2026)."""
import asyncio
import math
import random
from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from services.reasoning import shadow_settle
from shared.utils import headline_settle as hs
from shared.utils import macro_claims as mc
from shared.utils import scenario_claims as sc
from shared.utils import scenario_grading as sg

START = date(2026, 12, 1)


def _closes(value: float, n: int = 40, step: float = 0.01):
    return [(START - timedelta(days=n - i), value * (1 + step * (i % 2))) for i in range(n)]


def _claim(symbol, text, comparator="occurs", threshold=None, unit=None, horizon="1week", last=100.0):
    item = {"n": 0, "hypothesis": 0, "polarity": "confirm", "horizon": horizon,
            "signal": {"entity": symbol, "observable": text, "comparator": comparator, "threshold": threshold, "unit": unit}}
    return mc.compile_claim(item, symbol, _closes(last))


@pytest.mark.parametrize("name, symbol", [
    ("WTI", "CL=F"), ("Brent crude", "BZ=F"), ("10-Year Treasury Yield", "US10Y"), ("U.S. Dollar Index", "DXY"), ("gold futures", "GC=F"),
    ("BTC-USDT-SWAP", "BTC"), ("ADAUSDT", "ADA"), ("Bitcoin", "BTC"), ("CL", None), ("Iran", None), ("USD", None), ("NVDA", None)])
def test_a_name_maps_to_a_stored_series_or_to_nothing(name, symbol):
    assert mc.symbol_of(name) == symbol


def test_moves_and_levels_are_told_apart():
    move = _claim("CL=F", "crude oil price rise", "above", 5, "%", last=70)
    assert (move["kind"], move["threshold"]) == ("up", 0.05)
    level = _claim("CL=F", "price falls below", "below", 60, "USD", last=70)
    assert (level["kind"], level["threshold"]) == ("below", 60.0)
    assert _claim("US10Y", "yield", "above", 4.6, "%", last=4.4)["kind"] == "above"
    assert _claim("US10Y", "yield rise", "above", 25, "bps", last=4.4)["threshold"] == 0.25


@pytest.mark.parametrize("args", [
    ("US10Y", "yield rises", "above", 5, "%", "1week", 4.4),            # five percent of what?
    ("BTC", "price", "above", 100, "USD", "1week", 100_000.0),          # a unit mistake
    ("BTC", "exchange outflows", "above", 5, "%", "1week", 100_000.0),
    ("BTC", "spot volume", "above", 20, "%", "1week", 100_000.0),
    ("CL=F", "price rises above $80", "occurs", None, None, "1week", 70.0),
])
def test_what_a_daily_close_cannot_settle_is_refused(args):
    symbol, text, comparator, threshold, unit, horizon, last = args
    claim = _claim(symbol, text, comparator, threshold, unit, horizon, last)
    assert claim["kind"] is None and claim["unmeasurable"]


def test_the_start_is_a_close_not_known_when_it_was_written():
    before_settlement = datetime(2026, 12, 1, 17, 30, tzinfo=timezone.utc)      # 12:30 in New York
    assert mc.start_day("CL=F", before_settlement) == date(2026, 12, 1)
    assert mc.start_day("CL=F", before_settlement + timedelta(hours=1)) == date(2026, 12, 2)
    assert mc.start_day("BTC", datetime(2026, 12, 1, 23, 0, tzinfo=timezone.utc)) == date(2026, 12, 1)


def test_settling():
    claim = _claim("CL=F", "price rise", "above", 5, "%", last=70)
    day = [START + timedelta(days=i) for i in range(8)]
    rising = list(zip(day, [70, 71, 74, 70, 70, 70]))
    got = mc.judge(claim, START, rising, day[6])
    assert (got["status"], got["decided_on"]) == ("met", day[2])
    flat = list(zip(day, [70, 71, 71, 70, 70, 70]))
    assert mc.judge(claim, START, flat[:4], day[4])["status"] == "open"
    assert mc.judge(claim, START, flat, day[6])["status"] == "not_met"
    assert mc.judge({**claim, "negated": True}, START, flat, day[6])["status"] == "met"
    assert mc.judge(claim, START, [], START + timedelta(days=30))["status"] == "no_data"
    passed = _claim("CL=F", "price", "above", 69, "USD", last=65)
    assert mc.judge(passed, START, rising, day[6])["status"] == mc.ALREADY


def test_the_newest_close_waits_until_a_later_one_is_stored():
    assert mc.final([(START + timedelta(days=1), 2.0), (START, 1.0)]) == [(START, 1.0)]


def test_chance_uses_only_closes_before_the_start():
    rnd, value, closes = random.Random(3), 70.0, []
    for i in range(420):
        value *= math.exp(rnd.gauss(0, 0.02))
        closes.append((START - timedelta(days=420 - i), value))
    claim = {**_claim("CL=F", "price rise", "above", 3, "%"), "sessions": 5}
    calm = mc.chance(claim, START, closes + [(START, value)])
    shock = mc.chance(claim, START, closes + [(START, value), (START + timedelta(days=1), value * 3)])
    assert calm == shock and calm["windows"] == mc.WINDOWS and 0.1 < calm["share"] < 0.7


class _Db:
    def __init__(self, answers):
        self.answers, self.written = answers, []

    async def query(self, sql, *args):
        return next((rows for key, rows in self.answers.items() if key in sql), [])

    async def execute(self, sql, *args):
        self.written.append((sql, args))


def test_only_signals_the_stock_rules_refused_for_naming_no_stock_are_taken():
    signals = [{"entity": "WTI", "observable": "price rise", "comparator": "above", "threshold": 5, "unit": "%"},
               {"entity": "SOL", "observable": "price rise", "comparator": "above", "threshold": 5, "unit": "%"}]
    hypotheses = [{"label": "A", "time_horizon": "1week", "watch_signals": signals, "deny_signals": []}]
    items = sc.signals_of(hypotheses)
    assert len(items) == 2
    claims = [{"n": items[0]["n"], "unmeasurable": sc.NO_STOCK}, {"n": items[1]["n"], "unmeasurable": None, "kind": "price_up"}]
    db = _Db({})
    scenario = SimpleNamespace(scenario_id="s", hypotheses=hypotheses)
    assert asyncio.run(shadow_settle.record_macro_claims(db, scenario, claims, datetime.now(timezone.utc))) == 1
    assert "CL=F" in db.written[0][1]


def test_headline_lookup_is_off_by_default_and_capped_when_on(monkeypatch):
    row = {"scenario_id": "s", "n": 1, "ticker": "XOM", "text": "Exxon announces a buyback", "sessions": 5, "created_at": "2026-12-01T00:00:00+00:00"}
    db = _Db({"FROM scenario_claims": [row], "FROM stock_news": [{"headline": "Exxon announces new $20bn buyback plan", "created_at": "2026-12-02"}]})

    async def allowed(redis, step):
        return "groq/x"

    async def ask(redis, session, model, system, prompt, shape, tokens):
        return hs.Reading(answer="happened", headline_number=1, quote="announces new $20bn buyback")

    monkeypatch.delenv(shadow_settle.CAP_ENV, raising=False)
    assert asyncio.run(shadow_settle.read_headlines(db, object(), allowed, ask)) == {} and not db.written
    monkeypatch.setenv(shadow_settle.CAP_ENV, "2")
    assert asyncio.run(shadow_settle.read_headlines(db, object(), allowed, ask)) == {"happened": 1}


def test_an_answer_without_words_from_the_headline_is_rejected():
    rows = [{"headline": "Exxon announces new $20bn buyback plan"}]
    assert hs.checked(hs.Reading(answer="happened", headline_number=1, quote="Exxon cancels its buyback"), rows)["reading"] == hs.REJECTED
    assert hs.checked(hs.Reading(answer="did_not_happen", quote="announces new buyback"), rows)["reading"] == hs.REJECTED
    assert hs.checked(hs.Reading(answer="not_said"), rows)["reading"] == hs.NOT_SAID


def _graded(n, informative):
    rnd = random.Random(5)
    rows = []
    for i in range(n):
        p = rnd.choice([10, 30, 60, 90])
        rows.append({"day": START + timedelta(days=i % 25), "probability": p, "confirmed": rnd.random() < (p / 100 if informative else 0.5)})
    return sg.grade_hypotheses(rows, resamples=200)


def test_probabilities_are_graded_only_at_the_registered_size():
    assert "auc" not in _graded(199, True)
    assert _graded(600, True)["verdict"] == "usable as chances"
    assert _graded(600, False)["verdict"] == "no information shown"
