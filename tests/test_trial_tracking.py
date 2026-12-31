"""Rules on trial are judged on evidence from one version of the code, not on a date (24 Dec 2026)."""
import ast
import asyncio
import uuid
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pytest
from pydantic import ValidationError

from scripts import trial_checks as tc
from services.agents import trial_job
from services.correlation import main as corr
from shared.utils import code_version, correlation_switches as sw, rule_placebo, trial_progress as tp, trial_register as reg

ROOT = Path(__file__).resolve().parents[1]
RULES = {r["rule_id"]: r for r in corr.SHIPPED_RULES}
PEER = reg.BY_RULE["rule_trial_peer_contagion"]
START = reg.ROUND_2.at
MONDAY = datetime(2026, 12, 28, 16, tzinfo=timezone.utc)
LATER = datetime(2027, 3, 30, 12, tzinfo=timezone.utc)
STAMP = f"aaaaaaaa-{PEER.rule_text}"


def _alert(at, rule_id=PEER.rule_id, version=STAMP, settings=sw.JOIN_BEFORE_CUT, stock="AAA"):
    return {"correlation_id": str(uuid.uuid4()), "rule_id": rule_id, "detected_at": at, "primary_entity_id": stock, "code_version": version,
            "code_settings": settings}


def _spread(n, per_day=1, first=MONDAY):
    """n alerts, per_day on each US session from `first`."""
    days = tp.sessions_since(first - timedelta(days=1), first + timedelta(days=200))
    return [_alert(datetime(d.year, d.month, d.day, 16, tzinfo=timezone.utc) + timedelta(minutes=k)) for d in days for k in range(per_day)][:n]


def _checks(rows, wrong=0):
    return {r["correlation_id"]: {"verdict": "wrong" if i < wrong else "right"} for i, r in enumerate(rows)}


def _peer(rows, checks=None, now=LATER, **kw):
    return tp.progress(PEER, {PEER.rule_id: rows}, checks or {}, now, **kw)


# ── the register ─────────────────────────────────────────────────────────────

def test_every_rule_on_trial_is_registered_with_a_mark_it_can_reach() -> None:
    on_trial = {r["rule_id"] for r in corr.SHIPPED_RULES if r.get("trial") or (r.get("standalone") and r.get("ungraded"))}
    assert on_trial <= set(reg.BY_RULE) <= set(RULES) and len(reg.BY_RULE) == len(reg.TRIALS)
    for t in reg.TRIALS:
        assert t.right_if and (ROOT / "reports" / t.source).is_file(), t.rule_id
        assert (0 < t.need <= t.sample) if t.kind == "link" else t.need == 0, t.rule_id
        assert set(t.switches) <= set(sw.ALL) and set(t.load_with) <= set(RULES), t.rule_id


def test_a_changed_rule_text_needs_a_decision_in_the_register() -> None:
    changed = {t.rule_id: code_version.rule_text(RULES[t.rule_id]) for t in reg.TRIALS if code_version.rule_text(RULES[t.rule_id]) != t.rule_text}
    assert not changed, (f"these trial rules changed: {changed}. Add a Restart with the time it goes live to shared/utils/trial_register.py and set "
                         "rule_text to the value shown. A rule changed because it was failing is a new trial under a new rule id.")


def test_no_rule_carries_a_review_date() -> None:
    assert not [r["rule_id"] for r in corr.SHIPPED_RULES if "review" in r or "trial_review" in r]


# ── the stamp ────────────────────────────────────────────────────────────────

def test_every_alert_built_in_a_service_says_which_code_built_it() -> None:
    bare = []
    for path in (ROOT / "services").rglob("*.py"):
        text = path.read_text(encoding="utf-8")
        if "CorrelationCluster(" not in text:
            continue
        for node in ast.walk(ast.parse(text)):
            if isinstance(node, ast.Call) and getattr(node.func, "id", "") == "CorrelationCluster":
                keywords = [k.arg for k in node.keywords]
                if keywords != [None] and "code_version" not in keywords:        # CorrelationCluster(**payload) reads one already built
                    bare.append(f"{path.relative_to(ROOT)}:{node.lineno}")
    assert not bare


def test_the_stamp_is_written_with_the_alert_and_survives_a_replay() -> None:
    from services.correlation.event_store import EventStore
    from shared.models.events import AlertTier, CorrelationCluster

    class _Db:
        async def execute(self, sql, *params):
            if "INSERT INTO correlations" in sql:
                self.sql, self.params = sql, params

        async def query(self, *_a):
            return []

    db = _Db()
    built = CorrelationCluster(rule_id="r", rule_name="n", alert_tier=AlertTier.WATCH, trigger_event_id=str(uuid.uuid4()), description="d",
                               code_version="a-b", code_settings="none")
    again = CorrelationCluster.model_validate(built.model_dump(mode="json"))       # as parked in Redis and as sent on Kafka
    assert asyncio.run(EventStore(None, db).save_correlation(again)) is True
    assert "code_version, code_settings" in db.sql and db.params[-2:] == ("a-b", "none") and f"${len(db.params)})" in db.sql
    assert CorrelationCluster(rule_id="r", rule_name="n", alert_tier=AlertTier.WATCH, trigger_event_id="t", description="d").code_version is None


# ── counting one version only ────────────────────────────────────────────────

def test_alerts_from_before_the_restart_do_not_count() -> None:
    rows = [_alert(START - timedelta(minutes=1)), _alert(START), _alert(MONDAY)]
    assert _peer(rows)["alerts"] == 2


def test_a_changed_rule_or_a_named_switch_restarts_the_count_by_itself() -> None:
    old, new = _spread(3), _spread(2, first=MONDAY + timedelta(days=14))
    for change in ({"code_version": "aaaaaaaa-ffffffff"}, {"code_settings": "none"}):
        got = _peer([{**r, **change} for r in old] + new)
        assert got["alerts"] == 2 and got["unrecorded_change"] and got["counts_from"] == new[0]["detected_at"].isoformat()
    # Different code around the same rule, or a switch that does not touch it, is shown and restarts nothing.
    got = _peer([{**r, "code_version": f"bbbbbbbb-{PEER.rule_text}", "code_settings": f"{sw.JOIN_BEFORE_CUT},{sw.SEPARATE_LABELS}"} for r in old] + new)
    assert got["alerts"] == 5 and not got["unrecorded_change"] and got["code_versions"] == 2
    # Alerts from before stamps count from the recorded start.
    assert _peer([{**r, "code_version": None, "code_settings": None} for r in old] + new)["alerts"] == 5


def test_a_reading_that_mixes_two_versions_is_not_used() -> None:
    trial = reg.BY_RULE["rule_event_opening_call_buy"]
    rows = [_alert(MONDAY, trial.rule_id, "a-1", sw.SEPARATE_LABELS), _alert(MONDAY + timedelta(days=1), trial.rule_id, "a-1", "none")]
    got = tp.progress(trial, {trial.rule_id: rows}, {}, LATER, {"complete": True, "passed": True})
    assert got["status"] != "passed" and got["unrecorded_change"]


# ── reading a trial ──────────────────────────────────────────────────────────

def test_the_sample_is_the_first_alerts_and_at_most_two_a_day() -> None:
    rows = _spread(60, per_day=5)
    sample = tp.link_sample(PEER, rows)
    assert len(sample) == 20 and len({tp.ny_day(r["detected_at"]) for r in sample}) == 10 and sample[0] is rows[0] and sample[2] is rows[5]


def test_a_trial_passes_only_when_every_check_is_in() -> None:
    rows = _spread(25)
    assert _peer(rows, _checks(rows[:19]))["status"] == "collecting"                  # 19 right is over the mark of 14, and still not a pass
    assert _peer(rows, _checks(rows[:20], wrong=6))["status"] == "passed"
    assert _peer(rows, _checks(rows[:20], wrong=6), now=MONDAY + timedelta(days=20))["status"] == "collecting"      # the load mark needs 20 sessions


def test_a_trial_fails_as_soon_as_it_cannot_pass() -> None:
    rows = _spread(25)
    assert _peer(rows, _checks(rows[:6], wrong=6))["status"] == "collecting"
    got = _peer(rows, _checks(rows[:7], wrong=7))
    assert got["status"] == "failed" and "7 of 7" in got["why"]
    # A check of an alert outside the sample changes nothing.
    assert _peer(rows, _checks(rows[20:25], wrong=5))["checked"] == 0


def test_too_many_alerts_fail_it_early_and_rules_that_share_a_mark_are_added() -> None:
    busy = _spread(11 * 3, per_day=3)
    assert _peer(busy[:10 * 3])["status"] == "collecting" and _peer(busy)["status"] == "failed"
    shock = reg.BY_RULE["rule_trial_shock_after_news"]
    rows = {rule: [{**r, "rule_id": rule, "code_settings": "none", "code_version": None} for r in _spread(11 * 9, per_day=9, first=shock.counts_from + timedelta(days=1))]
            for rule in shock.load_with}
    assert tp.progress(shock, rows, {}, LATER)["status"] == "failed"                   # 27 a session between the three, limit 25
    assert tp.progress(shock, {shock.rule_id: rows[shock.rule_id]}, {}, LATER)["status"] != "failed"


def test_a_rule_that_rarely_fires_stops_at_the_cap_and_an_alarm_never_does() -> None:
    cap = tp.sessions_since(START, LATER + timedelta(days=60))[reg.CAP_SESSIONS - 1]
    noon = datetime(cap.year, cap.month, cap.day, 17, tzinfo=timezone.utc)
    assert cap == date(2027, 3, 24)
    assert _peer(_spread(5), now=noon)["status"] == "collecting" and _peer(_spread(5), now=noon + timedelta(days=1))["status"] == "too_rare"
    assert _peer(_spread(25), now=noon + timedelta(days=1))["status"] == "collecting"        # the alerts are there; the checks are owed
    depeg = reg.BY_RULE["rule_event_stablecoin_depeg"]
    assert tp.progress(depeg, {}, {}, noon + timedelta(days=300))["status"] == "watching"
    rows = [_alert(MONDAY + timedelta(minutes=k), depeg.rule_id) for k in range(4)]
    assert tp.progress(depeg, {depeg.rule_id: rows}, _checks(rows, wrong=1), LATER)["status"] == "watching"
    assert tp.progress(depeg, {depeg.rule_id: rows}, _checks(rows, wrong=2), LATER)["status"] == "failed"


def test_a_stored_result_stands_and_a_later_count_shows_the_earlier_fail() -> None:
    rows = _spread(25)
    kept = _peer(rows, _checks(rows[:20]), stored=[{"rule_id": PEER.rule_id, "counts_from": START.isoformat(), "status": "failed", "why": "x"}])
    assert (kept["status"], kept["why"]) == ("failed", "x") and not kept["failed_before"]
    old = _peer(rows, stored=[{"rule_id": PEER.rule_id, "counts_from": "2026-12-17T00:00:00+00:00", "status": "failed", "why": "x"}])
    assert old["status"] == "collecting" and old["failed_before"]


# ── the three counted kinds ──────────────────────────────────────────────────

def _moves(n_days, per_day, ratio):
    days = tp.sessions_since(START, LATER)[:n_days]
    return [(f"S{k}", datetime(d.year, d.month, d.day, 16, tzinfo=timezone.utc), ratio + 0.05 * ((i + k) % 3 - 1)) for i, d in enumerate(days)
            for k in range(per_day)]


BASE = [(f"S{k}", 1.0 + 0.01 * j) for k in range(12) for j in range(3)]


def test_a_price_trial_shows_no_result_until_both_counts_are_reached() -> None:
    assert tp.price_reading(_moves(9, 12, 2.0), BASE) == {"alerts": 108, "days": 9, "complete": False}
    assert tp.price_reading(_moves(12, 4, 2.0), BASE) == {"alerts": 48, "days": 12, "complete": False}
    assert tp.price_reading(_moves(10, 5, 2.0), BASE)["passed"] is True
    assert tp.price_reading(_moves(10, 5, 1.0), BASE)["passed"] is False
    # Later alerts cannot rescue or sink it: the sample ended on the tenth day.
    first, more = _moves(10, 5, 2.0), _moves(30, 5, 0.2)[50:]
    assert tp.price_reading(first + more, BASE) == tp.price_reading(first, BASE)


def test_one_loud_day_does_not_pass_a_price_trial() -> None:
    quiet = [(t, at, 0.9 + 0.02 * i) for i, (t, at, _) in enumerate(_moves(9, 1, 1.0))]
    loud = [(f"S{k % 12}", datetime(2027, 1, 20, 16, tzinfo=timezone.utc) + timedelta(minutes=k), 3.0 + 0.01 * k) for k in range(60)]
    got = tp.price_reading(quiet + loud, BASE)
    assert got["complete"] and got["verdict"] == "beats a headline" and got["passed"] is False


def test_a_long_price_trial_waits_for_forty_days_and_counts_each_day_once() -> None:
    long = {"need_days": reg.PRICE_DAYS_LONG, "paired_by_day": True}
    base = [(f"S{k}", 1.2 + 0.01 * j) for k in range(12) for j in range(3)]
    assert tp.price_reading(_moves(39, 12, 2.0), base, **long)["complete"] is False
    assert tp.price_reading(_moves(40, 5, 2.0), base, **long)["passed"] is True
    # Two days with many alerts lift the plain average over the stock's headline days; the other 38 days are at it.
    rows = [(t, at, 1.21 + 0.4 * (-1) ** i) for i, (t, at, _) in enumerate(_moves(38, 1, 1.0))]
    days = tp.sessions_since(START, LATER)[38:40]
    rows += [(f"S{k}", datetime(d.year, d.month, d.day, 16, tzinfo=timezone.utc), 3.0) for d in days for k in range(12)]
    assert tp.price_reading(rows, base, need_days=40)["passed"] is True
    assert tp.price_reading(rows, base, **long)["passed"] is False


def test_only_the_price_trials_that_start_on_27_december_are_long() -> None:
    assert {t.rule_id for t in reg.TRIALS if t.days != reg.PRICE_DAYS or t.paired_by_day} == {
        "rule_event_opportunistic_insider_buy", "rule_event_opening_call_buy", "rule_event_activist_stake"}
    assert all(t.counts_from >= reg.ROUND_2.at and t.days < reg.CAP_SESSIONS for t in reg.TRIALS if t.days != reg.PRICE_DAYS)


def test_the_trials_that_read_headlines_start_again_with_the_new_year_update() -> None:
    again = {t.rule_id for t in reg.TRIALS if t.counts_from == reg.NEW_YEAR.at}
    assert again == {
        "rule_trial_shock_after_news", "rule_trial_news_after_shock", "rule_trial_story_then_move", "rule_trial_sector_wave_cause",
        "rule_trial_asset_move_with_odds",             # not a headline rule: LOG_CHECK_2, at the same time
        "rule_development_with_activity", "rule_trial_asset_move_with_news", "rule_crypto_exchange_inflow", "rule_crypto_sharp_move_cause"}
    assert reg.OFAC_NOTICES.at == reg.NEW_YEAR.at > reg.ROUND_2.at
    # Every running trial whose rule reads a headline is among them.
    for t in reg.TRIALS:
        reads = [*RULES[t.rule_id]["trigger_event_type"], *(e for c in RULES[t.rule_id].get("correlations", []) for e in c["event_types"])]
        assert ("headline" not in reads) or t.rule_id in again or t.kind == "alarm", t.rule_id


def test_the_switches_of_the_second_log_check_restart_what_they_touch() -> None:
    assert reg.BY_RULE["rule_trial_asset_move_with_odds"].counts_from >= reg.LOG_CHECK_2.at
    for rule in reg.LOG_CHECK_2_READS:
        assert reg.BY_RULE[rule].counts_from >= reg.LOG_CHECK_2.at, f"{rule}: these switches go on after its count began: add LOG_CHECK_2"
    # The nightly counts look a week and the rule's own hours back; all of that must come after the change.
    moves = reg.BY_RULE["rule_trial_move_before_filing"]
    hours = max(c["hours"] for c in RULES[moves.rule_id]["correlations"])
    assert moves.kind == "timing" and moves.counts_from - reg.LOG_CHECK_2.at >= timedelta(days=rule_placebo.shift_days(RULES[moves.rule_id]), hours=hours)
    assert not any(len(t.restarts) >= reg.UNSETTLED_RESTARTS for t in reg.TRIALS)


def test_the_timing_counts_are_read_once_and_skip_the_day_the_count_began() -> None:
    ships = reg.BY_RULE["rule_trial_dark_then_spoof"]

    def night(k, matched, placebo):
        return {"day": (date(2026, 12, 24) + timedelta(days=k)).isoformat(), "rule_id": ships.rule_id, "rule_name": "n", "triggers": 9, "matched": matched,
                "matched_placebo": placebo, "matched_both": 0, "unread": 0}

    real = [night(k, 3, 1) for k in range(1, 13)]
    assert tp.timing_reading(ships, [night(0, 9, 0)] + real[:9]) == {"days": 9, "one_sided": 36, "complete": False}
    got = tp.timing_reading(ships, real)
    assert got["complete"] and got["days"] == 10 and got["times_chance"] == 3.0 and got["passed"] is True
    assert tp.timing_reading(ships, [night(k, 3, 2) for k in range(1, 13)])["passed"] is False           # 1.5 times, and chance could do it
    assert tp.timing_reading(ships, [night(k, 1, 0) for k in range(1, 16)]) == {"days": 15, "one_sided": 15, "complete": False}


def test_market_days_are_compared_with_ordinary_sessions() -> None:
    sessions = tp.sessions_since(START, LATER)[:60]

    def at(d, hour_utc):
        return datetime(d.year, d.month, d.day, hour_utc, 30, tzinfo=timezone.utc)

    releases = [at(d, 13) for d in sessions[:20:4]]                                # 08:30 New York on 5 of 20 sessions
    events = [at(d, 15) for d in sessions[:16:4]] + [at(sessions[0], 16)]          # 4 market days, one with two funds
    got = tp.release_reading(events, releases, sessions[:20])
    assert got["complete"] and got["events"] == 4 and got["usual_pct"] == 25 and got["ratio"] == 4.0 and got["passed"]
    assert tp.release_reading(events[:3], releases, sessions[:59]) == {"events": 3, "complete": False}
    assert tp.release_reading([], releases, sessions[:20])["complete"] is False


# ── the job, the reader and the checks ───────────────────────────────────────

class _Db:
    def __init__(self, rows=(), broken=""):
        self.rows, self.broken, self.checks, self.results = list(rows), broken, [], []

    async def query(self, sql, *params):
        if self.broken and self.broken in sql:
            raise ConnectionError("down")
        if "INSERT INTO trial_checks" in sql:
            keys = ("correlation_id", "rule_id", "detected_at", "primary_entity_id", "code_version", "code_settings", "verdict")
            self.checks.append(dict(zip(keys, params)))
            return [{"correlation_id": params[0]}]
        if "FROM trial_checks" in sql:
            return self.checks
        if "FROM trial_results" in sql:
            return self.results
        return self.rows if "c.code_settings" in sql else []

    async def execute(self, _sql, *params):
        self.results.append(dict(zip(("rule_id", "counts_from", "status", "why", "detail"), params)))


def test_a_check_is_recorded_once_and_only_for_an_alert_in_a_sample() -> None:
    rows = _spread(6, per_day=3)
    db = _Db(rows)

    def check(row, **over):
        return tc.Check(**{"alert": row["correlation_id"], "verdict": "right", "link": "https://example.com/a", "note": "same cause", "who": "Claude", **over})

    assert len(asyncio.run(tc.pending(db, PEER.rule_id))) == 4
    assert asyncio.run(tc.record(db, check(rows[0]))).startswith("Recorded")
    assert asyncio.run(tc.record(db, check(rows[0], verdict="wrong"))).startswith("Not recorded")
    assert asyncio.run(tc.record(db, check(rows[2]))).startswith("Not recorded")            # the third of its day is not in the sample
    assert len(db.checks) == 1 and len(asyncio.run(tc.pending(db))) == 3
    with pytest.raises(ValidationError):
        check(rows[1], verdict="maybe")
    db.rows = rows[1:]                                  # the alert has left the 90-day table; its check keeps it in the sample
    assert next(p for p in asyncio.run(tc.read_trials(db, None, LATER)) if p["rule_id"] == PEER.rule_id)["checked"] == 1


def test_a_decided_trial_is_stored_and_the_rest_are_not() -> None:
    rows = _spread(25)
    db = _Db(rows)
    db.checks = [{**r, "verdict": "right"} for r in rows[:20]]
    now = MONDAY + timedelta(days=45)
    assert asyncio.run(trial_job.store_results(db, {}, now)) == 1
    assert (db.results[0]["rule_id"], db.results[0]["status"], db.results[0]["counts_from"]) == (PEER.rule_id, "passed", START)


def test_one_result_that_cannot_be_stored_leaves_the_others() -> None:
    second = reg.BY_RULE["rule_trial_second_leg"]
    rows = _spread(25) + [{**r, "rule_id": second.rule_id, "correlation_id": str(uuid.uuid4()), "code_version": f"a-{second.rule_text}", "code_settings": "none"}
                          for r in _spread(25)]
    db = _Db(rows)
    db.checks = [{**r, "verdict": "right"} for r in rows]
    write = db.execute

    async def execute(sql, *params):
        if params[0] == PEER.rule_id:
            raise ConnectionError("down")
        await write(sql, *params)

    db.execute = execute
    assert asyncio.run(trial_job.store_results(db, {}, MONDAY + timedelta(days=45))) == 1
    assert [r["rule_id"] for r in db.results] == [second.rule_id]


# ── the ship trials, paused with the ship feed ───────────────────────────────

def test_exactly_the_ship_trials_are_paused_and_gather_nothing() -> None:
    ships = {r["rule_id"] for r in corr.SHIPPED_RULES if r["rule_id"] in reg.BY_RULE and "vessel_" in str([r["trigger_event_type"], r["correlations"]])}
    assert {t.rule_id for t in reg.TRIALS if t.paused} == ships and len(ships) == 3
    for rule_id in ships:
        trial = reg.BY_RULE[rule_id]
        rows = [_alert(MONDAY + timedelta(days=d), rule_id) for d in range(80)]
        for now in (LATER, MONDAY + timedelta(days=200)):                # never too rare, however long the pause
            got = tp.progress(trial, {rule_id: rows}, _checks(rows, wrong=20), now, {"complete": True, "passed": False})
            assert (got["status"], got["alerts"], got["sessions"], got["checked"]) == ("paused", 0, 0, 0) and got["why"] == reg.SHIPS_PAUSED
        assert asyncio.run(tc.pending(_Db(rows), rule_id)) == []
    assert "paused" not in tp.FINAL


def test_a_count_after_the_pause_looks_back_on_real_ship_data_only() -> None:
    for t in reg.TRIALS:
        if t.paused:
            rule = RULES[t.rule_id]
            hours = max(c["hours"] for c in rule["correlations"])
            assert reg.SHIP_LOOKBACK >= timedelta(days=rule_placebo.shift_days(rule), hours=hours), t.rule_id


def test_one_failed_read_leaves_the_other_readings() -> None:
    def read(broken):
        return asyncio.run(trial_job.readings(_Db(broken=broken), [], [], lambda *_: None, LATER))

    price, timing, release = ({t.rule_id for t in trial_job.of_kind(k)} for k in ("price", "timing", "release"))
    assert set(read("")) == price | timing | release and set(read("rule_placebo_daily")) == price | release and set(read("market_anomaly")) == price | timing


def test_nothing_that_trades_reads_the_trials() -> None:
    for name in ("services/agents/auto_trader.py", "shared/utils/producer_grades.py", "shared/utils/rule_probation.py"):
        text = (ROOT / name).read_text(encoding="utf-8")
        assert "trial_re" not in text and "trial_progress" not in text and "trial_job" not in text, name
