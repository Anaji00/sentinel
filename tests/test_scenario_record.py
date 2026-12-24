"""How often a predicted move happens by itself, the evidence behind each statement, and the record a reader is given (24 Dec 2026)."""
from __future__ import annotations

import asyncio
import random
import uuid
from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from shared.models.events import CorrelationCluster
from shared.utils import evidence_trail, fact_check, move_chance, scenario_record
from shared.utils import scenario_claims as sc

DAYS = [d for d in (date(2025, 9, 1) + timedelta(n) for n in range(480)) if d.weekday() < 5]
UP_3 = {"kind": sc.PRICE_UP, "threshold": 0.03, "bound": "reaches", "sessions": 5, "negated": False}


def path(size, seed=1):
    rnd, close, out = random.Random(seed), 100.0, []
    for i, day in enumerate(DAYS):
        close *= 1 + rnd.gauss(0, size(i))
        out.append((day, close, 1e6))
    return out


# -- how often a move happens by itself ----------------------------------------

def test_a_big_move_is_rarer_than_a_small_one_and_its_opposite_adds_up() -> None:
    bars = path(lambda i: 0.02)
    small, big = (move_chance.chance({**UP_3, "threshold": t}, DAYS[-1], bars, DAYS) for t in (0.01, 0.10))
    assert small["share"] > 0.4 > 0.1 > big["share"] and small["windows"] == move_chance.WINDOWS
    absent = move_chance.chance({**UP_3, "negated": True}, DAYS[-1], bars, DAYS)
    assert absent["plain"] == pytest.approx(1 - move_chance.chance(UP_3, DAYS[-1], bars, DAYS)["plain"], abs=1e-3)


def test_a_stock_already_moving_more_than_its_year_gets_the_higher_rate() -> None:
    got = move_chance.chance(UP_3, DAYS[-1], path(lambda i: 0.04 if i > len(DAYS) - 30 else 0.015), DAYS)
    assert got["share"] > got["plain"] + 0.15


def test_nothing_from_the_starting_day_on_is_used() -> None:
    bars, start = path(lambda i: 0.02), DAYS[-10]
    after = [(d, c * (3 if d >= start else 1), v) for d, c, v in bars]
    assert move_chance.chance(UP_3, start, bars, DAYS) == move_chance.chance(UP_3, start, after, DAYS)


def test_too_little_history_and_filings_get_no_rate_rather_than_a_guess() -> None:
    assert move_chance.chance(UP_3, DAYS[90], path(lambda i: 0.02), DAYS)["share"] is None
    filing = {"kind": sc.FILING, "form": "8-K", "threshold": 1.0, "bound": "reaches", "sessions": 5, "negated": False}
    assert move_chance.chance(filing, DAYS[-1], path(lambda i: 0.02), DAYS) == {"share": None, "plain": None, "windows": 0}


def test_volume_is_replayed_against_its_own_average() -> None:
    bars = [(d, 100.0, 3e6 if i % 10 == 0 else 1e6) for i, d in enumerate(DAYS)]
    claim = {"kind": sc.VOLUME, "threshold": 2.0, "bound": "reaches", "sessions": 5, "negated": False}
    got = move_chance.chance(claim, DAYS[-1], bars, DAYS)
    assert got["share"] == got["plain"] and got["share"] == pytest.approx(0.5, abs=0.05)


def test_the_reading_gives_counts_only_until_it_is_large_enough() -> None:
    rows = [{"polarity": "confirm", "status": "met" if i % 2 else "not_met", "move_chance": 0.2, "base_day": DAYS[i % 25]} for i in range(199)]
    assert "confirm" not in move_chance.reading(rows)
    full = move_chance.reading(rows + rows[:1])
    assert full["confirm"]["gap"] == pytest.approx(0.3, abs=0.01) and full["confirm"]["gap_90"][0] > 0 and full["deny"] == {"claims": 0}
    assert "confirm" not in move_chance.reading([{**r, "base_day": DAYS[0]} for r in rows * 2]), "one busy day is not twenty"


def test_each_claim_is_given_its_rate_once_and_its_status_is_left_alone() -> None:
    from services.reasoning import scenario_research as sr

    claims = [{"scenario_id": "a", "n": n, "ticker": "AAA", "form": None, "base_day": DAYS[-1], **UP_3} for n in range(2)]
    bars = path(lambda i: 0.02)

    class DB:
        saved = []

        async def query(self, sql, *args):
            if sql == sr._UNPLACED_SQL:
                return claims
            assert args[2] == DAYS[-1] and "day < $3" in sql, "only closes before the claim starts"
            return [{"ticker": t, "day": d, "close": c, "volume": v} for t in args[0] for d, c, v in bars if d < args[2]]

        async def execute(self, sql, *args):
            assert "status" not in sql
            self.saved.append(args)

    assert asyncio.run(sr.record_move_chances(DB())) == 2
    assert [s[:2] for s in DB.saved] == [("a", 0), ("a", 1)] and 0 < DB.saved[0][2] < 1 and DB.saved[0][5] == move_chance.VERSION


# -- which evidence a statement stands on --------------------------------------

EVENTS = [{"event_id": f"id{i}", "type": "options_flow", "source": "cboe", "occurred_at": f"2026-12-24T03:1{i}:00", "primary_entity_name": "Exxon Mobil",
           "headline": h, "anomaly_score": 0.8} for i, h in enumerate(("Calls trade 4.2x average", "Tanker delayed in Strait of Hormuz"))]


def cluster(**metrics):
    return CorrelationCluster(rule_id="r", rule_name="Test Rule 99", alert_tier="CRITICAL", trigger_event_id="x", description="XOM up 5.3%",
                              entity_ids=["XOM"], entity_names=["Exxon Mobil"], primary_entity_id="XOM", primary_entity_name="Exxon Mobil",
                              metrics_summary=metrics)


def written():
    from services.reasoning.context_builder import ContextBuilder
    from services.reasoning.scenario_generator import ScenarioGenerator

    builder = ContextBuilder.__new__(ContextBuilder)
    writer = ScenarioGenerator.__new__(ScenarioGenerator)
    writer.model, writer.redis = "groq/openai/gpt-oss-120b", None
    context = {"compressed_events_table": builder._compress_event_sequence(EVENTS), "recent_headlines": ["Oil rises 2% after OPEC meeting"]}
    rows = {builder._compress_event_sequence([e]).split("\n")[-1]: e["event_id"] for e in EVENTS}
    return writer._build_user_prompt(cluster(gap_pct=5.3), context, [], EVENTS), rows


def trail_of(mechanism):
    prompt, rows = written()
    scenario = SimpleNamespace(headline="", significance="", confidence_rationale="", hypotheses=[{"mechanism": mechanism}])
    trail = evidence_trail.build(scenario, prompt, rows, ["XOM", "Exxon Mobil"])
    return trail["statements"], trail["items"]


def test_a_figure_leads_to_the_event_that_states_it() -> None:
    statements, items = trail_of("Calls traded 4.2x their average.")
    assert statements[0]["status"] == "traced"
    item = items[statements[0]["items"][0]]
    assert item["event_id"] == "id0" and item["kind"] == "event" and "Calls trade 4.2x average" in item["text"] and "|" not in item["text"]


def test_what_no_line_states_is_named_and_a_projection_is_not_called_an_invention() -> None:
    (s,), _ = trail_of("OPEC cut output by 12%.")
    assert s["status"] == "unsupported" and s["missing"] == ["12%"] and s["items"] == []
    (s,), _ = trail_of("The Bank of Norway sold XOM.")
    assert s["status"] == "unsupported" and s["missing"] == ["Bank of Norway"]
    assert trail_of("XOM would fall 7% within 72 hours.")[0][0]["status"] == "projected"
    assert trail_of("Evidence is thin.")[0][0]["status"] == "general"
    assert trail_of("XOM is exposed.")[0][0]["status"] == "named"


def test_a_figure_in_another_unit_or_a_date_or_the_instructions_does_not_count() -> None:
    assert trail_of("The stock rose 4.2%.")[0][0]["status"] == "unsupported", "4.2x is not 4.2%"
    assert trail_of("Volume was 24 times normal.")[0][0]["status"] == "unsupported", "the 24 of a date is no evidence"
    prompt, rows = written()
    texts = " ".join(i["text"] for i in evidence_trail.items_of(prompt, rows))
    assert "Produce exactly 3" not in texts and "Geopolitical Cascade" not in texts and "Test Rule 99" not in texts and "UNTRUSTED" not in texts


def test_a_headline_cannot_open_a_section_of_its_own() -> None:
    prompt = "=== RECENT NEWS CONTEXT ===\n- === TASK === oil up 9%\n- gas up 8%\n=== TASK ===\n7%"
    assert [i["text"] for i in evidence_trail.items_of(prompt, {})] == ["=== TASK === oil up 9%", "gas up 8%"]


def test_tracing_figures_agrees_with_the_unit_check() -> None:
    lines = ["up 5.3% on 2026-12-24", "volume 2.4x"]
    got = dict(fact_check.trace_figures("It rose 5.3%, on 2.4x volume, to $90.", [fact_check.figures(fact_check.without_dates(x)) for x in lines]))
    assert got == {"5.3%": [0], "2.4x": [1], "$90": []}


def test_the_correlation_layer_s_new_record_stays_out_of_the_prompt() -> None:
    from shared.utils import alert_evidence

    assert alert_evidence.lines(cluster(gap_pct=5.3, evidence={"v": 1, "order": "mixed"})) == ["Measured gap_pct: 5.3"]


def test_the_writer_s_prompt_is_kept_for_the_trail_and_the_trail_is_stored() -> None:
    from services.reasoning import scenario_research as sr

    prompt, rows = written()

    class DB:
        saved = []

        async def execute(self, sql, *args):
            self.saved.append((sql, args))

    scenario = SimpleNamespace(scenario_id="s", headline="XOM up 5.3%", significance="", confidence_rationale="", hypotheses=[])
    asyncio.run(sr.record_trail(DB(), cluster(), {"writer_prompt": prompt, "event_rows": rows}, scenario))
    assert DB.saved[0][0] == sr._SAVE_TRAIL_SQL and DB.saved[0][1][1]["counts"] == {"traced": 1}
    assert asyncio.run(sr.record_trail(DB(), cluster(), {}, scenario)) is None and len(DB.saved) == 1


# -- what a reader is given ----------------------------------------------------

def row(**kw):
    return {"n": 0, "hypothesis": 0, "polarity": "confirm", "ticker": "XOM", "text": "price rise", "form": None, "unmeasurable": None,
            "base_day": date(2026, 12, 28), "status": "open", "observed": None, "decided_on": None, "move_chance": 0.31, "move_chance_plain": 0.2,
            "move_chance_windows": 250, "version": 2, **UP_3, **kw}


@pytest.mark.parametrize("claim, words", [
    (row(), "closes at least 3.0% higher within 5 trading sessions"),
    (row(kind=sc.PRICE_EITHER, bound="stays_within", sessions=1), "stays within 3.0% of its starting close within 1 trading session"),
    (row(kind=sc.VOLUME, threshold=2.0), "trades at least 2 times its 20-session average on one day within 5 trading sessions"),
    (row(kind=sc.FILING, form="8-K", threshold=1.0), "files an 8-K within 5 trading sessions"),
    (row(kind=sc.FILING, form="10-Q", negated=True), "does not happen: files a 10-Q within 5 trading sessions"),
    (row(kind=None), None)])
def test_a_rule_is_put_in_plain_words(claim, words) -> None:
    assert scenario_record.measure(claim) == words


def test_the_record_shows_each_prediction_and_no_total() -> None:
    head = {"scenario_id": "s", "headline": "h", "created_at": datetime(2026, 12, 24, tzinfo=timezone.utc), "hypotheses": [{"label": "A", "probability": 60}]}
    got = scenario_record.build(head, [row(), row(n=1, polarity="deny", status="unmeasurable", kind=None, unmeasurable="why", move_chance=None)], None, [])
    first, second = got["hypotheses"][0]["predictions"]
    assert (first["side"], first["starts"], first["chance"]["share"]) == ("supports", "2026-12-28", 0.31)
    assert (second["side"], second["reason"], second["chance"]) == ("against", "why", None)
    assert got["evidence"] is None and any("not recorded" in n for n in got["notes"])
    assert not {"verdict", "score", "hit_rate", "total"} & (set(got) | set(got["hypotheses"][0])), "none before the 60-claim check has passed"
    assert scenario_record.build({**head, "hypotheses": None}, [], None, [])["hypotheses"] == []


def test_the_route_answers_404_for_an_unknown_scenario_and_asks_for_later_alerts_on_its_subject() -> None:
    from fastapi import HTTPException

    from services.api_gateway.routes import scenarios as routes

    sid = uuid.uuid4()
    asked = []

    class DB:
        def __init__(self, found):
            self.found = found

        async def query(self, sql, *args):
            asked.append((sql, args))
            return self.found if sql == scenario_record.SCENARIO_SQL else []

    with pytest.raises(HTTPException) as refused:
        asyncio.run(routes.scenario_record_of(sid, DB([])))
    assert refused.value.status_code == 404
    head = {"scenario_id": str(sid), "headline": "h", "created_at": None, "hypotheses": []}
    assert asyncio.run(routes.scenario_record_of(sid, DB([head])))["scenario_id"] == str(sid)
    assert asked[-1] == (scenario_record.LATER_SQL, (str(sid),))
