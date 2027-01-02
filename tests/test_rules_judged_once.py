"""RULES_JUDGED_ONCE (31 Dec 2026): a model-written rule is judged once, on its first 40 alert days, and leaves earlier only for how often it fires."""
import asyncio
import json
import random
from datetime import date, datetime, time, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from services.agents import grader as gr, rule_agent, rule_trial_job as job
from shared.utils import producer_grades as pg, rule_probation, rule_trial as rt, switches
from tests.test_rule_agent_fixes_1dec import CANDIDATE, _good, _synthesiser
from tests.test_seed_rules_survive_the_agent import _agent, _seed

DAYS = [d for d in (date(2026, 1, 5) + timedelta(days=i) for i in range(420)) if d.weekday() < 5]
START = 100


def _at(i: int) -> datetime:
    """An alert whose next open is session i."""
    return datetime.combine(DAYS[i], time(12, 0), timezone.utc)


def _alerts(sessions, a_day=2, move=1.5):
    return [rt.Alert(f"T{n}", _at(i), (move, move), True) for i in sessions for n in range(a_day)]


@pytest.fixture
def once(monkeypatch):
    monkeypatch.setenv(switches.RULES_JUDGED_ONCE, "1")


# ── When a rule is judged, and when it leaves unjudged ──────────────────────

def test_a_rule_is_due_on_its_first_forty_days_whatever_day_it_is_asked():
    live = set(range(START, START + 90))
    assert rt.standing(_at(START), _alerts(range(START, START + 39)), DAYS, live).state == rt.ON_TRIAL
    first = rt.standing(_at(START), _alerts(range(START, START + 40)), DAYS, live)
    later = rt.standing(_at(START), _alerts(range(START, START + 60)), DAYS, live)
    assert first.state == later.state == "due" and first.judged_on == later.judged_on and first.days == 40


def test_forty_days_still_need_the_fifty_alerts_every_grade_needs():
    live = set(range(START, START + 60))
    assert rt.standing(_at(START), _alerts(range(START, START + 45), a_day=1), DAYS, live).state == rt.ON_TRIAL
    assert rt.standing(_at(START), _alerts(range(START, START + 50), a_day=1), DAYS, live).days == 50


def test_alerts_before_the_rule_was_added_or_without_prices_yet_do_not_count():
    live = set(range(START, START + 45))
    early = _alerts(range(START - 30, START)) + _alerts(range(START, START + 20))
    assert rt.standing(_at(START), early, DAYS, live).days == 20
    unpriced = [rt.Alert("T", _at(i), (1.0, None), True) for i in range(START, START + 20)]
    assert rt.standing(_at(START), unpriced, DAYS, live) == rt.Standing(rt.ON_TRIAL, 45, 0)        # not rare: it fired


@pytest.mark.parametrize("fired, sessions, state", [
    ([0], 9, rt.ON_TRIAL), ([0], 10, rt.TOO_RARE), ([0, 5], 10, rt.ON_TRIAL), ([0, 1, 2, 3, 4], 20, rt.TOO_RARE),
    ([0, 1, 2, 3, 4, 5], 20, rt.ON_TRIAL), (range(30), 104, rt.ON_TRIAL), (range(30), 105, rt.TOO_RARE)])
def test_a_rule_that_fires_too_rarely_leaves(fired, sessions, state):
    live = set(range(START, START + sessions))
    assert rt.standing(_at(START), _alerts([START + i for i in fired]), DAYS, live).state == state


def test_days_this_machine_was_off_are_not_held_against_a_rule():
    assert rt.standing(_at(START), _alerts([START]), DAYS, {START, START + 15}).sessions == 2


def test_the_stated_error_of_the_rare_checks():
    from math import comb
    lost = [sum(comb(n, i) for i in range(least)) / 2 ** n for n, least in rt.RARE_CHECKS]
    assert [round(x, 3) for x in lost] == [0.011, 0.021]


def _judge(day_means, base=1.0, a_day=6):
    rng = random.Random(1)
    alerts = [rt.Alert(f"T{n}", _at(START + i), (x, x), True) for i, m in enumerate(day_means) for n in range(a_day)
              for x in [max(0.0, m + rng.uniform(-0.1, 0.1))]]
    heads = {k: [(f"T{n}", base) for n in range(a_day) for _ in range(4)] for k in (1, 5)}
    return rt.verdict("syn_a", alerts, {1: [], 5: []}, heads)


def test_a_few_big_days_pass_by_alert_and_fail_by_day():
    state, rows = _judge([4.0] * 2 + [1.0] * 38)
    assert state == rt.FAILED and rows["family_lift_5d"]["per_alert_verdict"] == "beats a headline"
    grades = rt.as_grades("syn_a", rows, 40)
    assert pg.uninformative_rules(grades) == {"syn_a"} and not pg.strong_move_families(grades)       # every reader sees a failed rule
    assert _judge([1.3, 1.2] * 20)[0] == rt.PASSED


def test_by_day_it_must_also_beat_the_stocks_own_headline_days():
    days = [4.0] * 2 + [1.2] * 38                                                # more than usual every day, more than headlines on two
    state, rows = _judge(days, base=1.2)
    assert rows["by_day_5d"]["verdict"] == "moves more" and rows["by_day_lift_5d"]["verdict"] != "moves more" and state == rt.FAILED


def test_a_rule_set_off_by_ships_or_aircraft_names_no_stock():
    ship = {"trigger_event_type": ["vessel_dark", "flight_anomaly"], "correlations": [{"event_types": ["headline"]}]}
    assert rt.names_no_stock(ship, []) and not rt.names_no_stock(ship, [1])
    assert not rt.names_no_stock({"trigger_event_type": "headline"}, []) and not rt.names_no_stock({"trigger_event_type": ["options_flow"]}, [])


# ── The grades everyone reads ───────────────────────────────────────────────

def _row(group, n=80, verdict="moves more", **kw):
    return {"group": group, "n": n, "verdict": verdict, **kw}


def _grades(*groups, usual="moves more", lift="beats a headline"):
    return {"correlation_families_5d": [_row(g, verdict=usual) for g in groups],
            "family_lift_5d": [_row(g, verdict=lift, lift=1.5) for g in groups], "family_days": {g: 15 for g in groups}}


def test_a_rule_on_trial_is_in_no_grade_and_a_shipped_rule_keeps_its_row():
    held = rt.hold({**_grades("syn_a", "Shipped"), "family_weights_5d": {"syn_a": 0.2, "Shipped": 0.1}}, {})
    assert pg.strong_move_families(held) == {"Shipped"} and "syn_a" not in json.dumps(held)
    assert not pg.uninformative_rules(rt.hold(_grades("syn_a", usual="no difference"), {}))


@pytest.mark.parametrize("state, rows, strong, retired", [(rt.PASSED, _grades("syn_a"), {"syn_a"}, set()),
                                                         (rt.FAILED, _grades("syn_a", usual="no difference"), set(), {"syn_a"})])
def test_a_judged_rule_keeps_its_one_result(state, rows, strong, retired):
    decided = {"syn_a": {"state": state, "days": 40, "rows": {t: rows[t][0] for t in rt.VERDICT_TABLES if t in rows}}}
    today = _grades("syn_a", usual="no difference") if state == rt.PASSED else _grades("syn_a")            # the day's own reading disagrees
    held = rt.hold(today, decided)
    assert pg.strong_move_families(held) == strong and pg.uninformative_rules(held) == retired
    assert not pg.strong_move_families(rt.hold({"family_days": {}}, decided))                              # silent for 90 days: no row


def test_what_the_daily_reading_had_decided_is_kept_unless_the_name_is_shared():
    rules = {"syn_a": {"rule_name": "Alone", "probation": True}, "syn_b": {"rule_name": "Twice", "probation": True},
             "syn_c": {"rule_name": "Twice", "probation": True}, "syn_d": {"rule_name": "Shipped", "probation": True}}
    before = _grades("Alone", "Twice", "Shipped")
    kept = rt.kept_verdicts(rules, before, {"Shipped"})
    assert set(kept) == {"syn_a"} and kept["syn_a"][0] == rt.PASSED and kept["syn_a"][1]["family_lift_5d"]["group"] == "syn_a"
    assert rt.kept_verdicts(rules, _grades("Alone", usual="no difference"), set())["syn_a"][0] == rt.FAILED
    assert not rt.kept_verdicts(rules, {**before, "rule_trials": {}}, {"Shipped"}) and not rt.kept_verdicts(rules, None, set())


# ── The daily job ───────────────────────────────────────────────────────────

class _Db:
    def __init__(self, alerts):
        self.alerts, self.results, self.writes, self.fired = alerts, [], [], []

    async def execute(self, sql, *args):
        self.writes.append(sql)
        if "INTO trial_results" in sql:
            self.results.append(dict(zip(("rule_id", "counts_from", "status", "why", "detail"), args)))

    async def query(self, sql, *args):
        if sql == job.FIRED_SQL:
            return [{"rule_id": r} for r in self.fired]
        return list(self.results) if sql == job.DECIDED_SQL else [a for a in self.alerts if a["rule_id"] in args[1]]


class _Raw:
    def __init__(self, rules, blob=None):
        self.rules, self.blob = rules, blob

    async def hgetall(self, _key):
        return {k: json.dumps(v) for k, v in self.rules.items()}

    async def get(self, _key):
        return json.dumps(self.blob) if self.blob else None


def _day(db, raw, size, store=True):
    """One daily pass in which the rule's alerts were followed by moves of about `size` times the usual one."""
    rng = random.Random(3)
    noise = {}

    def move(ticker, at, k):
        return noise.setdefault((ticker, str(at), k), (1.0 if ticker.startswith("H") else size) + rng.uniform(-0.3, 0.3))

    async def run():
        trials = await job.load(db, raw, gr._TICKER_RE, store)
        corr = [{"rule_name": "Shipped", "ticker": "HX", "at": _at(i)} for i in range(START, START + 60)]
        heads = {k: [(t, 1.0) for t in ("AAA", "BBB", "HX") for _ in range(5)] for k in (1, 5)}
        return await job.judge(db, raw, {"family_days": {"syn_a": 45, "Shipped": 60}}, trials, corr, heads, move, DAYS, store)
    return asyncio.run(run())


def _stored(rid="syn_a", days=45):
    rule = {**_good(), "rule_id": rid, "rule_name": "Block Into Options", "probation": True, "added_at": int(_at(START).timestamp())}
    return _Raw({rid: rule}), [{"rule_id": rid, "ticker": t, "at": _at(i).isoformat()} for i in range(START, START + days) for t in ("AAA", "BBB")]


@pytest.mark.parametrize("size, state", [(1.6, rt.PASSED), (1.0, rt.FAILED)])
def test_the_grader_judges_once_and_never_again(size, state):
    raw, alerts = _stored()
    db = _Db(alerts)
    got = _day(db, raw, size)
    assert [r["status"] for r in db.results] == [state] and got["rule_trials"]["syn_a"]["state"] == state
    assert ("syn_a" in pg.strong_move_families(got)) is (state == rt.PASSED) and ("syn_a" in pg.uninformative_rules(got)) is (state == rt.FAILED)
    again = _day(db, raw, 2.6 - size)                                            # prices now say the opposite
    assert len(db.results) == 1 and again["rule_trials"]["syn_a"]["state"] == state
    assert pg.strong_move_families(again) == pg.strong_move_families(got)


def test_a_rule_still_on_trial_is_counted_and_shows_no_result():
    raw, alerts = _stored(days=30)
    db = _Db(alerts)
    got = _day(db, raw, 3.0)
    assert not db.results and got["rule_trials"]["syn_a"] == {"sessions": 60, "days": 30, "of": 40, "state": rt.ON_TRIAL}
    assert not pg.strong_move_families(got) and "correlation_families_5d" in got and not got["correlation_families_5d"]


def test_a_ship_rule_is_neither_judged_nor_called_too_rare():
    raw, _ = _stored()
    raw.rules["syn_a"]["trigger_event_type"] = ["vessel_dark"]
    db = _Db([])
    assert _day(db, raw, 1.0)["rule_trials"]["syn_a"] == {"state": rt.NO_STOCK} and not db.results
    raw.rules["syn_a"]["trigger_event_type"] = ["market_anomaly"]
    db.fired = ["syn_a"]                                                         # it fires, on crude oil
    assert _day(db, raw, 1.0)["rule_trials"]["syn_a"] == {"state": rt.NO_STOCK} and not db.results
    db.fired = []
    assert _day(db, raw, 1.0)["rule_trials"]["syn_a"]["state"] == rt.TOO_RARE


def test_the_read_only_pass_reads_the_same_and_writes_nothing():
    raw, alerts = _stored()
    db = _Db(alerts)
    assert _day(db, raw, 1.6, store=False)["rule_trials"]["syn_a"]["state"] == rt.PASSED and not db.writes


def test_a_result_that_cannot_be_stored_stops_the_grades():
    raw, alerts = _stored()
    db = _Db(alerts)

    async def refuse(sql, *_a):
        if "trial_results" in sql:
            raise OSError("no database")
    db.execute = refuse
    with pytest.raises(OSError):
        _day(db, raw, 1.6)


def test_the_grader_asks_for_the_trials_only_once_on(monkeypatch):
    monkeypatch.setattr(gr.trial_job, "price_alerts", AsyncMock(return_value=[]))
    monkeypatch.setattr(gr.trial_job, "readings", AsyncMock(return_value={}))
    load = AsyncMock(return_value=job.Trials({}))
    monkeypatch.setattr(gr.rule_trial_job, "load", load)
    grader = gr.Grader(SimpleNamespace(query=AsyncMock(return_value=[])), SimpleNamespace(raw=_Raw({})))
    monkeypatch.delenv(switches.RULES_JUDGED_ONCE, raising=False)
    assert "rule_trials" not in asyncio.run(grader.producers()) and not load.await_count
    monkeypatch.setenv(switches.RULES_JUDGED_ONCE, "1")
    assert asyncio.run(grader.producers())["rule_trials"] == {} and load.await_count == 1


def test_a_model_rule_is_graded_under_its_id_and_a_shipped_one_is_not(once):
    assert pg.graded_name("syn_a", "Peer Decoupling") == "syn_a" and pg.graded_name("rule_x", "Peer Decoupling") == "Peer Decoupling"
    assert "THEN rule_id" in pg.graded_name_sql()


def test_the_rule_page_reads_the_one_result(once):
    from shared.utils.rule_scorecard import scorecard
    grades = {"family_lift_5d": [_row("syn_a", verdict="beats a headline", lift=1.5)], "family_days": {"syn_a": 40}}
    assert scorecard([_trial("syn_a")], [], grades)[0]["standing"] == "ahead"


# ── The rule agent: removal, life, and new rules ────────────────────────────

NOW = datetime.now(timezone.utc).timestamp()


def _trial(rid, left=5, **kw):
    return {**_good(), "rule_id": rid, "probation": True, "expires_at": int(NOW + left * 86400), **kw}


def _upkept(rules, trials, floods=()):
    agent = _agent({r["rule_id"]: r for r in rules})
    agent._producer, records, raw = None, [], agent.redis.raw

    async def lpush(_key, value):
        records.append(json.loads(value))

    async def hexists(_key, rid):
        return rid in raw.store

    raw.lpush, raw.hexists, raw.ltrim, raw.expire = lpush, hexists, AsyncMock(), AsyncMock()
    raw.get = AsyncMock(return_value=json.dumps({"rule_trials": trials}) if trials is not None else None)
    agent.db = SimpleNamespace(query=AsyncMock(return_value=[{"rule_id": r, "n": 200} for r in floods]))
    asyncio.run(agent._upkeep())
    return {k: json.loads(v) for k, v in raw.store.items()}, {r["rule_id"]: r["why"] for r in records}


def test_upkeep_removes_failed_rare_and_flooding_rules_and_keeps_the_rest_alive(once):
    rules = [_trial(r) for r in ("syn_fail", "syn_rare", "syn_loud", "syn_on", "syn_pass", "syn_quiet")] + [_trial("syn_gone", -1), _seed("shipped")]
    left, why = _upkept(rules, {"syn_fail": {"state": "failed"}, "syn_rare": {"state": "too_rare"}, "syn_pass": {"state": "passed"},
                                "syn_quiet": {"state": "quiet"}}, floods=["syn_loud"])
    assert why == {"syn_fail": "graded_out", "syn_rare": "too_rare", "syn_loud": "flooded", "syn_gone": "expired"}
    assert set(left) == {"syn_on", "syn_pass", "syn_quiet", "shipped"}
    for rid in ("syn_on", "syn_pass"):
        assert left[rid]["expires_at"] > NOW + 29 * 86400
        assert abs(left[rid]["added_at"] - (NOW - 25 * 86400)) < 5                # its age is kept when its life is extended
    assert left["syn_quiet"]["expires_at"] < NOW + 6 * 86400


def test_a_ship_rule_has_thirty_days_from_when_it_was_added(once):
    old = _trial("syn_old", 29, added_at=int(NOW - 31 * 86400))                 # extended once, before the grader had said it names no stock
    left, why = _upkept([_trial("syn_new"), old], {"syn_new": {"state": "no_stock"}, "syn_old": {"state": "no_stock"}})
    assert why == {"syn_old": "expired"} and left["syn_new"]["expires_at"] < NOW + 6 * 86400


def test_nothing_is_removed_without_grades_and_nothing_runs_while_off(monkeypatch, once):
    assert set(_upkept([_trial("syn_a")], None)[0]) == {"syn_a"}
    for name in (switches.RULES_JUDGED_ONCE, switches.RULE_FLOOD_TIMER, switches.RULE_CONDITIONS_CHECKED):
        monkeypatch.setenv(name, "")
    left, _ = _upkept([_trial("syn_a")], {"syn_a": {"state": "failed"}})
    assert "added_at" not in left["syn_a"]


def _written(monkeypatch, live=0, earlier=()):
    counts = {}
    agent, stored = _synthesiser(monkeypatch, counts)
    agent.db = SimpleNamespace(query=AsyncMock(return_value=[{"status": s} for s in earlier]))
    stored.update({f"syn_live{i}": json.dumps(_trial(f"syn_live{i}")) for i in range(live)})
    agent._remember_rejection = AsyncMock()
    agent._enforce_rule_ceiling = AsyncMock()
    before = set(stored)
    asyncio.run(agent.handle(dict(CANDIDATE)))
    return [json.loads(v) for k, v in stored.items() if k not in before], agent


def test_one_rule_a_day_into_a_free_place_and_none_is_pushed_out(monkeypatch, once):
    monkeypatch.setattr(rule_agent.rule_checks, "problem", lambda *_a: None)
    added, agent = _written(monkeypatch)
    assert len(added) == 1 and added[0]["added_at"] >= int(NOW) and not agent._enforce_rule_ceiling.await_count
    added, agent = _written(monkeypatch, live=rule_agent.MAX_ACTIVE_SYNTHETIC_RULES)
    assert not added and not agent._execute_with_telemetry.await_count            # full: no model call is spent


def test_a_rule_already_judged_is_not_tried_again(monkeypatch, once):
    added, agent = _written(monkeypatch, earlier=["too_rare"])
    assert not added and "tried before: too rare" in agent._remember_rejection.await_args.args[0]


def test_the_two_modules_agree_on_how_long_a_rule_was_given():
    assert rt.TERM_DAYS == rule_agent.PROBATION_DAYS and rt.JUDGE_ALERTS == pg.RETIRE_MIN_N
    assert rule_probation.SYNTH_PREFIX == pg.SYNTH_PREFIX
