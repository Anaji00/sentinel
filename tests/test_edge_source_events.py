"""The link checker asks for a source's events more cheaply since 31 Dec 2026 and must get the same ones."""
import asyncio
import re
from datetime import datetime, timedelta, timezone

import pytest

from services.agents import edge_validator as ev

NOW = datetime(2026, 12, 31, 12, tzinfo=timezone.utc)
DAY = timedelta(hours=ev.REACTION_WINDOW_HOURS)


class _Events:
    """The three questions, answered from a list of (time, entity, headline) as PostgreSQL answers them."""

    def __init__(self, events):
        self.events, self.asked = events, []

    def _named(self, pattern, after, until):
        word = re.compile(pattern.replace(r"\m", r"\b").replace(r"\M", r"\b"), re.IGNORECASE)
        return [t for t, _, h in self.events if after < t <= until and word.search(h)]

    async def query(self, sql, *args):
        self.asked.append(sql)
        text = lambda t: t.isoformat() if t else None  # noqa: E731  the client hands times back as text
        if sql == ev._SLOTS_SQL:
            out = []
            for n in range(1, ev.LOOKBACK_DAYS):
                until, after = NOW - DAY * n, NOW - DAY * (n + 1)
                own = max((t for t, e, _ in self.events if e == args[0] and after < t <= until), default=None)
                start = own or after
                newest = sorted((t for t, _, _ in self.events if start < t <= until), reverse=True)[:ev.NEWEST_READ]
                named = [t for t in self._named(args[1], start, until) if t in newest]
                out.append({"n": n, "own_at": text(own), "named_at": text(max(named, default=None)), "seen": len(newest),
                            "reached": text(min(newest, default=None)), "after": text(start)})
            return out
        found = [(n, max(self._named(args[3], a, u), default=None)) for n, a, u in zip(*args[:3])]
        return [{"n": n, "occurred_at": text(t)} for n, t in found if t]


def _plain(events, source):
    """What the single question with OR returned."""
    db, out = _Events(events), []
    for n in range(1, ev.LOOKBACK_DAYS):
        until, after = NOW - DAY * n, NOW - DAY * (n + 1)
        hits = [t for t, e, _ in events if e == source and after < t <= until] + db._named(ev._word_pattern(source), after, until)
        if hits:
            out.append({"occurred_at": max(hits).isoformat()})
    return out


def _month(every_minutes=5):
    return [(NOW - timedelta(minutes=k * every_minutes), "SHIP", "A vessel reported its position") for k in range(30 * 24 * 60 // every_minutes)]


@pytest.mark.parametrize("source, extra, questions", [
    ("XOM", [(3.5, "XOM", "x")], [ev._SLOTS_SQL, ev._NAMED_RARE_SQL]),
    ("XOM", [(3.9, "other", "Exxon (xom) sells a field"), (3.95, "XOM", "x"), (9.01, "other", "XOMA rises")], [ev._SLOTS_SQL, ev._NAMED_RARE_SQL]),
    ("XOM", [(3.2, "other", "XOM up"), (3.1, "XOM", "x")], [ev._SLOTS_SQL, ev._NAMED_RARE_SQL]),
    ("GE", [(3.9, "other", "GE wins an order")], [ev._SLOTS_SQL, ev._NAMED_COMMON_SQL]),                       # too short for the headline index
    ("VESSEL", [], [ev._SLOTS_SQL]),                                                                          # named all the time
    ("NOPE", [], [ev._SLOTS_SQL, ev._NAMED_RARE_SQL]),
])
def test_the_lighter_read_returns_the_same_events(source, extra, questions):
    events = _month() + [(NOW - DAY * days, entity, headline) for days, entity, headline in extra]
    db = _Events(events)
    assert asyncio.run(ev.latest_source_events(db, source)) == _plain(events, source)
    assert db.asked == questions


def test_a_quiet_table_is_settled_by_the_first_question():
    events = _month(every_minutes=60) + [(NOW - DAY * 4.5, "other", "XOM cuts output")]
    db = _Events(events)
    assert asyncio.run(ev.latest_source_events(db, "XOM")) == _plain(events, "XOM") != []
    assert db.asked == [ev._SLOTS_SQL], "a day of 24 events is read whole"


def test_a_name_that_is_common_but_missing_on_some_days_is_not_looked_up_over_the_whole_month():
    events = [(t, e, h if t > NOW - DAY * 20 else "Nothing") for t, e, h in _month()] + [(NOW - DAY * 24.9, "other", "VESSEL lost")]
    db = _Events(events)
    assert asyncio.run(ev.latest_source_events(db, "VESSEL")) == _plain(events, "VESSEL")
    assert db.asked[1] == ev._NAMED_COMMON_SQL
