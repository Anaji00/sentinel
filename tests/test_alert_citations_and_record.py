"""An alert opens to the events it cites, carries what its kind has done before, and no model percentage goes out unnamed (24 Dec 2026)."""
import asyncio
import json
import re
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pytest
from fastapi import HTTPException

from services.alert_manager.formatters.telegram import format_correlation, format_scenario
from services.alert_manager.formatters.webhook import format_generic, format_scenario_generic, format_scenario_slack
from services.api_gateway.routes import scenarios as route
from shared.models import AlertTier, CorrelationCluster, Scenario
from shared.utils import alert_citations as ac, alert_record as ar, scenario_wording as sw
from shared.utils.alert_record_reader import AlertRecords

ROOT = Path(__file__).resolve().parents[1]
T = datetime(2026, 12, 28, 15, 0, tzinfo=timezone.utc)
TRIGGER, NEWS, FILING, GONE = (f"00000000-0000-0000-0000-00000000000{i}" for i in range(1, 5))


def _event(eid, minutes, **kw):
    return {"event_id": eid, "type": "headline", "source": "reuters", "occurred_at": (T + timedelta(minutes=minutes)).isoformat(),
            "headline": "Acme cuts guidance", "summary": None, "url": "https://example.test/a", "primary_entity_id": "ACME",
            "primary_entity_name": "Acme", "source_details": None, **kw}


def _alert(**metrics):
    return {"correlation_id": "c", "detected_at": T.isoformat(), "trigger_event_id": TRIGGER,
            "supporting_event_ids": [NEWS, TRIGGER, FILING, GONE], "metrics_summary": metrics}


def test_every_cited_event_opens_or_is_named_as_no_longer_stored() -> None:
    out = ac.opened(_alert(), [_event(TRIGGER, 0, type="market_anomaly"), _event(NEWS, -42),
                               {**_event(FILING, 0, type="filing", url="javascript:alert(1)"), "occurred_at": "2026-12-28T00:00:00+00:00"}])
    assert [i["event_id"] for i in out["items"]] == [TRIGGER, NEWS, FILING, GONE] and (out["stored"], out["missing"]) == (3, 1)
    trigger, news, filing, gone = out["items"]
    assert trigger["role"] == "trigger" and trigger["kind"] == "price move" and trigger["minutes_from_trigger"] == 0
    assert news["minutes_from_trigger"] == -42 and news["url"] == "https://example.test/a"
    assert filing["date_only"] and filing["minutes_from_trigger"] is None and filing["url"] is None, "a day is not a time, and a script is not a link"
    assert gone["stored"] is False and gone["headline"] is None


def test_what_the_other_layers_record_is_used_when_it_is_there_and_absent_when_it_is_not() -> None:
    noted = {"evidence": {"v": 1, "order": "evidence_first", "gap_minutes": 42, "distinct_events": 2, "independent_sources": 1,
                          "rule_rarity": {"weeks_matched": 1, "weeks_checked": 4},
                          "items": [{"event_id": NEWS, "type": "headline", "source": "ap", "copies": 3, "minutes_from_trigger": None}]},
             "distinct_sources": 5, "supporting_event_count": 9}
    story = {"story": {"facts": [{"what": "guidance", "who": "Acme", "ticker": "ACME", "direction": "down", "status": "possible"}, {"what": ""}],
                       "numbers": [{"value": 2.0, "unit": "usd", "text": "$2B"}]}}
    out = ac.opened(_alert(**noted), [_event(TRIGGER, 0), _event(NEWS, -42, source_details=story, corroboration={"disputed_by": ["bbc"]})])
    news = out["items"][1]
    assert news["copies"] == 3 and news["minutes_from_trigger"] is None, "the engine's 'no time' wins over a stored midnight or guess"
    assert news["facts"] == [{"what": "guidance", "who": "Acme", "ticker": "ACME", "direction": "down", "status": "possible"}]
    assert news["numbers"] == ["$2B"] and news["disputed_by"] == ["bbc"]
    assert out["support"]["sources"] == 1 and out["support"]["order"] == "evidence_first" and out["rarity"] == {"weeks_matched": 1, "weeks_checked": 4}
    assert ac.rarity({}) is None and ac.rarity({"evidence": {"rule_rarity": {"weeks_matched": 0, "weeks_checked": 0}}}) is None
    assert ac.support(None) == {"events": None, "distinct_events": None, "sources": None, "repeats": None, "probation": False, "order": None, "gap_minutes": None}


class _Db:
    def __init__(self, alert=None, events=(), fail=False):
        self.alert, self.events, self.fail, self.args = alert, list(events), fail, None

    async def query_one(self, _sql, *_a):
        return self.alert

    async def query(self, sql, *args):
        self.sql, self.args = sql, args
        if self.fail:
            raise RuntimeError("down")
        return self.events


def test_the_route_bounds_the_lookup_and_a_failed_read_is_not_an_empty_answer() -> None:
    db = _Db(_alert(), [_event(TRIGGER, 0)])
    out = asyncio.run(route.get_correlation_evidence(TRIGGER, db))
    assert out["missing"] == 3 and db.args[1] == T - ac.LOOKBACK and db.args[2] > T
    for broken, status in ((_Db(_alert(), fail=True), 503), (_Db(None), 404)):
        with pytest.raises(HTTPException) as err:
            asyncio.run(route.get_correlation_evidence(TRIGGER, broken))
        assert err.value.status_code == status


def test_the_lookup_reaches_back_past_every_rules_window() -> None:
    hours = [int(h) for h in re.findall(r'"hours":\s*(\d+)', (ROOT / "services/correlation/main.py").read_text(encoding="utf-8"))]
    assert max(hours) * 3600 < ac.LOOKBACK.total_seconds()


def test_an_id_the_producer_made_up_is_not_an_event_that_was_lost() -> None:
    """On the first live day a pattern alert read "One event: no longer stored" for an event that never was (24 Dec 2026)."""
    quiet = {**_alert(), "rule_id": "PATTERN_QUANT_QUIET", "supporting_event_ids": []}
    out = ac.opened(quiet, [])
    assert (out["items"], out["missing"]) == ([], 0) and "no single event" in out["basis"]
    named = ac.opened({**quiet, "supporting_event_ids": [NEWS]}, [_event(NEWS, 0)])
    assert [(i["role"], i["stored"], i["minutes_from_trigger"]) for i in named["items"]] == [("supporting", True, None)]
    theme = {**_alert(), "rule_id": "THEME_MOVE", "supporting_event_ids": []}
    assert ac.cited_ids(theme) == [] and ac.cited_ids({**theme, "supporting_headlines": ["Oil jumps"]}) == [TRIGGER]
    lost = ac.opened({**_alert(), "rule_id": "R1", "supporting_event_ids": []}, [])
    assert lost["missing"] == 1 and lost["basis"] is None, "a real trigger that is gone is still said to be gone"


def test_an_alert_about_other_alerts_opens_them() -> None:
    db = _Db({**_alert(), "rule_id": "PATTERN_CASE_JOINED", "supporting_event_ids": [NEWS, GONE]},
             [{"event_id": NEWS, "occurred_at": T.isoformat(), "headline": "ACME fell 6%", "summary": "Stock Move With News", "primary_entity_id": "ACME",
               "primary_entity_name": None}])
    out = asyncio.run(route.get_correlation_evidence(TRIGGER, db))
    assert db.sql == route._CITED_ALERTS_SQL and out["cites"] == "alerts" and db.args[0] == [NEWS, GONE]
    assert [(i["headline"], i["stored"]) for i in out["items"]] == [("ACME fell 6%", True), (None, False)]


def test_every_producer_that_makes_up_a_trigger_id_is_known_to_the_reader() -> None:
    made_up = re.compile(r"trigger_event_id[\"']?\s*[=:]\s*[^\n]*(?:uuid4\(\)|uuid5\(|f\")")
    found = {str(p.relative_to(ROOT)).replace("\\", "/") for d in ("services", "shared") for p in (ROOT / d).rglob("*.py")
             if made_up.search(p.read_text(encoding="utf-8", errors="ignore"))}
    assert found == {"services/agents/divergence_watch.py", "services/agents/factor_watchdog.py", "services/correlation/theme_watch.py",
                     "services/pattern-runner/main.py", "shared/utils/scenario_requests.py"}, "a new one needs its rule in alert_citations"
    for path in found - {"services/pattern-runner/main.py", "services/correlation/theme_watch.py"}:
        text = (ROOT / path).read_text(encoding="utf-8")
        rules = set(re.findall(r'"((?:DIVERGENCE|STALE)_[A-Z_]+|USER_SCENARIO_REQUEST)"', text))
        assert rules and all(ac.no_event({"rule_id": r}) for r in rules), (path, rules)
    kinds = set(re.findall(r'"kind": "([A-Z_]+)"', (ROOT / "services/correlation/theme_watch.py").read_text(encoding="utf-8")))
    assert {"THEME_MOVE", "GROUP_MOVE"} <= kinds and all(ac.no_event({"rule_id": k}) for k in [*kinds, "THEME_FOLLOWUP", "PATTERN_DIGEST"]), kinds


def _grades(verdict="moves more than the same-day control"):
    return {"rows": [{"family": "Block Print", "k": 5, "dates": 34, "verdict": verdict}, {"family": "Block Print", "k": 1, "dates": 40, "verdict": "x"}]}


def _count(day, rule="R1", settings="none", **kw):
    return {"day": day, "rule_id": rule, "rule_name": "Block Print", "triggers": 60, "matched": 40, "matched_placebo": 20, "matched_both": 15,
            "unread": 0, "settings": settings, **kw}


def test_the_size_record_is_stated_or_the_reason_there_is_none() -> None:
    line = ar.size_line(_grades(), "Block Print (Acme)", "ACME")
    assert line["judged"] and line["days"] == 34 and "moved more than a random stock" in line["text"] and "34 days" in line["text"]
    assert "no differently" in ar.size_line(_grades("no difference from the same-day control"), "Block Print", "ACME")["text"]
    assert "too few days" in ar.size_line(_grades(), "New Rule", "ACME")["text"]
    assert "not filed under a stock" in ar.size_line(_grades(), "Block Print", "Strait of Hormuz")["text"]
    assert "has not run" in ar.size_line(None, "Block Print", "ACME")["text"]
    assert "could not be read" in ar.size_line(None, "Block Print", "ACME", readable=False)["text"]


def test_the_chance_check_uses_one_series_and_says_when_it_cannot_judge() -> None:
    table = ar.chance_table([_count(date(2026, 12, 25), settings="old", matched=0), _count(date(2026, 12, 26)), _count(date(2026, 12, 27))])
    assert table["R1"]["days"] == 2, "counts under earlier settings are another series"
    assert "2 times as often" in ar.chance_line(table, "R1")["text"] and "2 days, 120 cases" in ar.chance_line(table, "R1")["text"]
    even = ar.chance_table([_count(date(2026, 12, 26), matched_placebo=40)])
    assert "coincidence" in ar.chance_line(even, "R1")["text"]
    few = ar.chance_table([_count(date(2026, 12, 26), matched=3, matched_placebo=1, matched_both=1)])
    assert ar.chance_line(few, "R1")["judged"] is False and "too few" in ar.chance_line(few, "R1")["text"]
    assert "not run for this kind" in ar.chance_line(table, "SEMANTIC")["text"]
    assert "no day" in ar.chance_line({}, "R1")["text"] and "could not be read" in ar.chance_line(None, "R1")["text"]


class _Redis:
    def __init__(self, blob=None):
        self.blob, self.reads = blob, 0

    async def get(self, _key):
        self.reads += 1
        if self.blob is None:
            raise RuntimeError("down")
        return self.blob


def test_the_reader_keeps_its_tables_and_a_failed_read_still_gives_a_record() -> None:
    async def run():
        redis, reader = _Redis(json.dumps(_grades())), AlertRecords()
        db = _Db(events=[_count(date(2026, 12, 26))])
        first = await reader.of(db, redis, "Block Print", "R1", "ACME")
        await reader.of(db, redis, "Block Print", "R1", "ACME")
        assert redis.reads == 1 and first["size"]["judged"] and first["chance"]["judged"]
        broken = await AlertRecords().of(_Db(fail=True), _Redis(), "Block Print", "R1", "ACME")
        assert all("could not be read" in broken[k]["text"] for k in ("size", "chance"))
    asyncio.run(run())


def _cluster():
    return CorrelationCluster(rule_id="R1", rule_name="Block Print", trigger_event_id="e", alert_tier=AlertTier.ALERT, description="A block printed.",
                              entity_ids=["ACME"], tags=["x"], detected_at=T)


def test_messages_carry_the_record() -> None:
    rec = ar.record(_grades(), {}, "Block Print", "R1", "ACME")
    text = format_correlation(_cluster(), rec).replace("\\", "")
    assert all(line in text for line in ar.as_lines(rec)) and "Size of move" not in format_correlation(_cluster())
    sent = format_generic(_cluster(), rec)["sentinel_alert"]
    assert sent["record"] == ar.as_lines(rec) and sent["support"]["order"] is None


def _scenario():
    return Scenario(correlation_id="c", headline="H", significance="S", confidence_overall=72, confidence_rationale="R",
                    recommended_monitoring=[], hypotheses=[{"label": "A", "probability": 65, "mechanism": "m", "beneficiaries": [], "watch_signals": [],
                                                           "deny_signals": [], "time_horizon": "5 days"}])


def test_no_model_percentage_leaves_without_saying_whose_it_is() -> None:
    text = format_scenario(_scenario()).replace("\\", "")
    slack = [f"{f['title']}: {f['value']}" for f in format_scenario_slack(_scenario())["attachments"][0]["fields"]]
    for line in [*text.splitlines(), *slack]:
        assert "%" not in line or "model" in line.lower(), line
    assert "72%" in text and "65%" in text
    assert format_scenario_generic(_scenario())["estimates_note"] == sw.WEIGHTS_NOTE
    assert sw.weight(None) == "no model weight" and "none given" in sw.estimate(None)


def test_no_surface_formats_a_scenario_percentage_by_hand() -> None:
    """Python goes through scenario_wording and the dashboard through ModelEstimate, so a bare percentage cannot come back."""
    by_hand = re.compile(r"(confidence_overall|\bprob(ability)?\b)[^\n]{0,30}\}\s*%")
    paths = [*(ROOT / "services/alert_manager").rglob("*.py"), *(ROOT / "services/reporting").rglob("*.py"),
             ROOT / "frontend/src/components/IntelligenceFeed.tsx"]
    found = [f"{p.name}: {line.strip()}" for p in paths for line in p.read_text(encoding="utf-8").splitlines()
             if by_hand.search(line) and "sw.TITLE" not in line]
    assert found == []
