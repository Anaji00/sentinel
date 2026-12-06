"""The three system patterns: each fires on its case and stays quiet beside it."""
from datetime import date, datetime, timedelta, timezone

from shared.patterns import sys_echo, sys_flood, sys_quiet
from shared.patterns.base import Inputs

DAYS = [date(2026, 10, 1) + timedelta(days=i) for i in range(30)]          # stand-in sessions, ending Friday 30 Oct
NOW = datetime(2026, 10, 31, 15, tzinfo=timezone.utc)
CLOSES = {"SPY": {d: 500.0 for d in DAYS}}


def _inputs(rows, now=NOW, closes=CLOSES):
    return Inputs(now=now, closes=closes, rows=rows)


def _quiet_rows(arrivals_last=100, others_last=50):
    fired = [{"rule_name": "Quiet", "d": d.isoformat(), "n": 8} for d in DAYS[:-1]]
    fired += [{"rule_name": "Busy", "d": d, "n": 50} for d in DAYS[:-1]] + [{"rule_name": "Busy", "d": DAYS[-1], "n": others_last}]
    arrived = [{"type": "news", "d": d, "n": 100} for d in DAYS[:-1]] + [{"type": "news", "d": DAYS[-1], "n": arrivals_last}]
    return {"fired": fired, "arrived": arrived, "triggers": [{"rule_name": "Quiet", "type": "news", "n": 30}]}


def test_a_family_silent_while_its_input_arrives_is_found_and_checked():
    (f,) = sys_quiet.detect(_inputs(_quiet_rows()))
    assert f.subject == "Quiet" and f.session == DAYS[-1] and "news 100" in f.cause[0]
    later = {**CLOSES["SPY"], date(2026, 11, 2): 500.0}
    got = sys_quiet.judge(f.checks[0], f, _inputs(_quiet_rows(), datetime(2026, 11, 3, tzinfo=timezone.utc), {"SPY": later}))
    assert got.held is True


def test_a_stopped_input_a_platform_gap_and_an_unfinished_session_say_nothing():
    assert sys_quiet.detect(_inputs(_quiet_rows(arrivals_last=10))) == []
    assert sys_quiet.detect(_inputs(_quiet_rows(others_last=5))) == []
    assert sys_quiet.detect(_inputs(_quiet_rows(), datetime(2026, 10, 30, 15, tzinfo=timezone.utc))) == []


def _flood_rows(share_now, share_before=0.1):
    rows = []
    for end, share in ((DAYS[-1], share_now), (DAYS[-8], share_before)):
        rows += [{"rule_name": "Loud", "d": end, "t": "AAA", "n": int(1000 * share)},
                 *({"rule_name": f"Other {i}", "d": end, "t": "BBB", "n": int(1000 * (1 - share) / 4)} for i in range(4))]
    return {"alerts": rows}


def test_a_family_above_the_share_is_named_with_its_repeats():
    (f,) = sys_flood.detect(_inputs(_flood_rows(0.6)))
    assert f.subject == "Loud" and f.numbers["share"] == 0.6 and "AAA (600)" in f.cause[1]


def test_an_even_feed_and_a_thin_week_say_nothing():
    assert sys_flood.detect(_inputs(_flood_rows(0.2))) == []
    assert sys_flood.detect(_inputs({"alerts": [{"rule_name": "Loud", "d": DAYS[-1], "t": "AAA", "n": 50}]})) == []


def _alert(family, minute, ids, subject="AAA"):
    return {"rule_name": family, "t": subject, "at": f"2026-10-30T14:{minute:02d}:00+00:00", "trigger": ids[0], "supporting": ids[1:]}


def test_three_families_sharing_an_event_within_the_hour_are_one_observation():
    (f,) = sys_echo.detect(_inputs({"alerts": [_alert("A", 0, ["e1", "e2"]), _alert("B", 30, ["e2"]), _alert("B", 31, ["e2"]), _alert("C", 32, ["e2"])]}))
    assert f.numbers == {"families": ["A", "B", "C"], "shared_events": 1} and list(f.evidence_ids) == ["e2"]


def test_two_families_sharing_an_event_are_no_longer_reported():
    assert sys_echo.detect(_inputs({"alerts": [_alert("A", 0, ["e1", "e2"]), _alert("B", 30, ["e2"])]})) == []


def test_separate_evidence_one_family_or_another_subject_say_nothing():
    rows = [_alert("A", 0, ["e1"]), _alert("B", 1, ["e2"]), _alert("A", 2, ["e1"]), _alert("C", 3, ["e1"], subject="BBB")]
    assert sys_echo.detect(_inputs({"alerts": rows})) == []
