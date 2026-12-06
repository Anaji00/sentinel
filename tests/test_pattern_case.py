"""Joined cases and broken habits: one that fires and one that stays quiet, each."""
from datetime import date, datetime, timedelta, timezone

from shared.patterns import case_broken_habit as bh
from shared.patterns import case_joined as cj
from shared.patterns.base import Inputs

NOW = datetime(2026, 12, 4, 21, tzinfo=timezone.utc)


def _alerts(*names):
    rows = [{"id": str(i), "rule_name": n, "t": "AAA", "at": (NOW - timedelta(hours=30 - i)).isoformat(), "headline": n} for i, n in enumerate(names)]
    return Inputs(now=NOW, closes={}, rows={"alerts": rows})


def test_five_different_kinds_make_a_case_and_fewer_do_not():
    [found] = cj.detect(_alerts("Filing", "Options", "Filing", "News (Aaa)", "Insider", "Short interest"))
    assert found.numbers == {"kinds": 5, "alerts": 6} and found.subject == "AAA" and len(found.cause) == 6
    assert cj.detect(_alerts("Filing", "Options", "Filing", "News (Aaa)", "Insider")) == [], "four kinds were a case at the old threshold of three"
    assert cj.detect(_alerts("Filing", "Options", "Filing", "Options (Aaa)")) == []


def _pair(break_by):
    days = [date(2026, 5, 1) + timedelta(days=i) for i in range(140)]
    a, b, pa, pb = {}, {}, 100.0, 50.0
    for i, d in enumerate(days):
        step = ((i * 7) % 11 - 5) / 500
        pa *= 1 + step
        pb *= 1 + step + ((i % 3) - 1) / 2000 + (break_by if i >= 135 else 0.0)
        a[d], b[d] = pa, pb
    return Inputs(now=NOW, closes={"SPY": a, "USO": a, "XLE": b}, rows={})


def test_a_pair_that_stops_following_its_habit_is_found_and_one_that_keeps_it_is_not():
    [found] = bh.detect(_pair(0.03))
    assert found.numbers["pair"] == "USO/XLE" and abs(found.numbers["gap"]) > bh.GAP
    assert bh.detect(_pair(0.0)) == []
