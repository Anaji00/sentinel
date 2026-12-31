"""Scenario faults found in the output check of 31 Dec 2026: one alert's events filling a prompt about several
stocks, falls read as calm weeks, and the subject board writing from Watch alerts."""
import asyncio
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from services.reasoning import scenario_generator as sg
from services.reasoning import scenario_research as research
from services.reasoning import wider_sources as wide
from shared.utils import reasoning_switches as switches
from shared.utils import scenario_claims as sc
from shared.utils import scenario_sources as src

NOW = datetime(2026, 12, 31, 12, tzinfo=timezone.utc)


@pytest.fixture(autouse=True)
def _off(monkeypatch):
    for name in switches.ALL:
        monkeypatch.delenv(name, raising=False)


def _alert(subject, events, tier=2, trigger="", family="Unusual Move", has_scenario=False):
    return src.AlertRow(correlation_id=f"c-{subject}", rule_id=f"rule_{subject.lower()}", rule_name=family, tier=tier, detected_at=NOW,
                        subject=subject, headline=f"{subject} moved", domain="tradfi", trigger_event_id=trigger, supporting_event_ids=events,
                        has_scenario=has_scenario)


# -- events of several alerts ----------------------------------------------------

def _several():
    return [_alert("TSLA", [f"t{i}" for i in range(50)], tier=3, trigger="t-trigger"), _alert("RBRK", ["r1", "r2"], trigger="r-trigger"),
            _alert("S", ["s1"], trigger="s-trigger")]


def test_every_alert_gets_events_only_with_the_switch(monkeypatch):
    before = wide._merged(src.SCOUT_RULE_ID, "Scouted Connection", _several(), ["TSLA", "RBRK", "S"], "x")
    assert before.supporting_event_ids == [f"t{i}" for i in range(10)], "off: as it was"
    monkeypatch.setenv(switches.FAIR_EVIDENCE, "1")
    after = wide._merged(src.SCOUT_RULE_ID, "Scouted Connection", _several(), ["TSLA", "RBRK", "S"], "x")
    assert after.trigger_event_id == "t-trigger" and "t-trigger" not in after.supporting_event_ids, "it is sent already"
    assert {"r-trigger", "r1", "r2", "s-trigger", "s1"} <= set(after.supporting_event_ids) and len(after.supporting_event_ids) == src.MAX_EVENTS
    assert after.model_copy(update={"supporting_event_ids": [], "created_at": None}).entity_ids == before.entity_ids
    assert switches.in_prompt() == [switches.FAIR_EVIDENCE], "the stock-facts comparison leaves these scenarios out"


def test_events_shared_by_two_alerts_are_sent_once_and_none_is_not_an_error():
    assert src.shared_events([_alert("A", ["x", "y"]), _alert("B", ["x", "z"])]) == ["x", "y", "z"]
    assert src.shared_events([]) == [] and src.shared_events([_alert("A", [])]) == []


# -- the subject board -----------------------------------------------------------

def test_the_board_can_be_held_to_an_alert_above_watch():
    board = [{"subject": "stock:DAL", "readings": [{"kind": "options"}]}, {"subject": "stock:S", "readings": [{"kind": "price"}]}]
    rows = [_alert("DAL", ["d"], tier=1), _alert("S", ["s"], tier=1, family="One"), _alert("S", ["s"], tier=2, family="Two")]
    assert [f[0] for f in src.board_candidates(board, rows, set(), set())] == ["DAL", "S"]
    assert [f[0] for f in src.board_candidates(board, rows, set(), set(), min_tier=src.MIN_ANCHOR_TIER)] == ["S"]


# -- which way a prediction points -----------------------------------------------

PRICED = {"GOOGL": 0.02}


def _claim(observable, comparator, threshold, unit="%", directed=True, horizon="72h"):
    item = {"n": 0, "hypothesis": 0, "polarity": "confirm", "horizon": horizon,
            "signal": {"entity": "GOOGL", "observable": observable, "comparator": comparator, "threshold": threshold, "unit": unit}}
    return sc.compile_claim(item, PRICED, directed=directed)


def _read(*args, **kwargs):
    c = _claim(*args, **kwargs)
    return c["kind"], c["bound"], c["threshold"]


def test_version_2_reads_a_fall_as_a_calm_week_and_is_left_as_registered():
    assert _read("daily close price change", "below", -3.0, directed=False) == (sc.PRICE_EITHER, "stays_within", 0.03)
    assert _claim("daily close", "above", 2.0, directed=False)["kind"] is None
    assert _claim("daily close", "above", 2.0, directed=False)["version"] == 2


@pytest.mark.parametrize("words,comparator,threshold,expected", [
    ("daily close price change", "below", -3.0, (sc.PRICE_DOWN, "reaches", 0.03)),
    ("daily close", "above", 2.0, (sc.PRICE_UP, "reaches", 0.02)),
    ("daily close percent change", "above", 2.0, (sc.PRICE_UP, "reaches", 0.02)),
    ("daily close change", "above", -1.0, (sc.PRICE_DOWN, "stays_within", 0.01)),
    ("daily close price drop", "above", 5.0, (sc.PRICE_DOWN, "reaches", 0.05)),
    ("daily close price drop", "below", -5.0, (sc.PRICE_DOWN, "reaches", 0.05)),
    ("price move", "above", 4.0, (sc.PRICE_EITHER, "reaches", 0.04)),
    ("daily close move", "below", -2.0, (sc.PRICE_DOWN, "reaches", 0.02)),
])
def test_version_3_reads_the_direction(words, comparator, threshold, expected):
    assert _read(words, comparator, threshold) == expected and _claim(words, comparator, threshold)["version"] == 3


@pytest.mark.parametrize("words,comparator,threshold", [
    ("daily close", "below", 5.0),                      # a 5% fall under a sell-off, a rise of less than 5% elsewhere
    ("daily close move", "below", 5.0), ("daily close price drop", "below", 5.0), ("daily close", "below", 0.0),
    ("daily close price gain", "above", -2.0), ("daily close price drop", "above", -2.0), ("daily close", "above", 250.0),
])
def test_version_3_refuses_what_can_be_read_two_ways(words, comparator, threshold):
    got = _claim(words, comparator, threshold)
    assert got["kind"] is None and got["compiled_by"] is None and got["unmeasurable"]


def test_a_missing_number_takes_the_usual_range_in_the_direction_written():
    assert _read("daily close", "below", None, unit=None)[:2] == (sc.PRICE_DOWN, "reaches")
    assert _read("daily close", "above", None, unit=None)[:2] == (sc.PRICE_UP, "reaches")


def test_volume_against_its_own_average_is_a_volume_claim():
    for words in ("daily volume multiple of 20\u2011session average", "daily trading volume relative to 20-day average"):
        assert _read(words, "above", 1.5, unit="x") == (sc.VOLUME, "reaches", 1.5), words
        assert _claim(words, "above", 1.5, unit="x", directed=False)["kind"] is None
    assert _claim("daily volume relative to 20-session average", "above", 150.0)["kind"] is None
    for words in ("daily volume relative to its sector", "options volume relative to 20-day average", "block trade volume multiple of 20-session avg",
                  "daily volume relative to 50-day average", "daily close correlation with SPY", "intraday price change"):
        assert _claim(words, "above", 2.0, unit="x")["kind"] is None, words


def test_a_fall_is_settled_by_a_fall():
    days = [NOW.date() - timedelta(days=d) for d in (3, 2, 1, 0)]
    fell, calm = [[(d, c, 1.0) for d, c in zip(days, closes)] for closes in ((100, 99, 96, 97), (100, 101, 100, 101))]
    claim = _claim("daily close change", "below", -3.0)
    assert sc.judge(claim, days[0], fell, days)["status"] == "met" and sc.judge(claim, days[0], calm, days)["status"] == "not_met"
    never = _claim("daily close change", "above", -3.0)
    assert sc.judge(never, days[0], fell, days)["status"] == "not_met" and sc.judge(never, days[0], calm, days)["status"] == "met"


def test_new_claims_are_stored_by_the_rules_in_use(monkeypatch):
    stored = []

    class Db:
        async def query(self, *_):
            return []

        async def execute(self, _sql, *args):
            stored.append(args)

    signal = {"entity": "GOOGL", "observable": "daily close", "comparator": "above", "threshold": 2.0, "unit": "%"}
    scenario = SimpleNamespace(scenario_id="s", hypotheses=[{"time_horizon": "72h", "watch_signals": [signal], "deny_signals": []}])
    pack = {"stocks": [{"ticker": "GOOGL", "price": {"usual_daily_move": 0.02}}]}
    monkeypatch.setattr(research, "may_call", lambda *_a, **_k: asyncio.sleep(0))
    for value, version in (("0", 2), ("1", 3)):
        monkeypatch.setenv(switches.CLAIM_DIRECTION, value)
        got = asyncio.run(research.compile_claims(Db(), None, None, scenario, pack, NOW.date()))
        assert got[0]["version"] == version == sc.version_in_use() and bool(got[0]["kind"]) == (version == 3)
    assert [row[15] for row in stored] == [2, 3]


# -- what the writer is told -----------------------------------------------------

def test_the_writer_is_told_how_to_write_a_fall_only_with_the_switch(monkeypatch):
    assert sg.writer_system() == sg.SCENARIO_SYSTEM_PROMPT and "threshold -3" not in sg.SCENARIO_SYSTEM_PROMPT
    monkeypatch.setenv(switches.SIGNED_SIGNALS, "1")
    signed = sg.writer_system()
    assert 'comparator "below", threshold -3' in signed and signed.count("8. Write at least one signal") == 1
    assert switches.in_prompt() == [switches.SIGNED_SIGNALS] and research.revised_system(signed), "the second draft still differs by its two directives only"


def test_a_reader_sees_the_direction():
    from shared.utils import scenario_record

    base = {"sessions": 3, "threshold": 0.03, "negated": False}
    assert scenario_record.measure({**base, "kind": sc.PRICE_DOWN, "bound": "stays_within"}) == "never closes 3.0% lower within 3 trading sessions"
    assert scenario_record.measure({**base, "kind": sc.PRICE_EITHER, "bound": "stays_within"}).startswith("stays within 3.0% of its starting close")
