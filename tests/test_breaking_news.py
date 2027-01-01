"""One alert a story, when it breaks: shared/utils/breaking_news.py, story_moves.py and services/correlation/breaking_watch.py."""
from __future__ import annotations

import asyncio
import json
from datetime import datetime, timedelta, timezone

import pytest

from services.correlation import breaking_watch as bw
from services.correlation import main as correlation
from shared.models import AlertTier
from shared.utils import breaking_news as bn
from shared.utils import news_then_move, story_moves, switches

T0 = datetime(2026, 12, 29, 15, 0, tzinfo=timezone.utc)
LISTED = frozenset({"GOOGL", "MRNA", "NVDA"})


def _h(n, title, source, minutes=0.0, **kw):
    at = (T0 + timedelta(minutes=minutes)).timestamp()
    return bn.Headline(id=f"00000000-0000-0000-0000-{n:012d}", title=title, source=source, at=at, seen=at + kw.pop("late", 60), **kw)


def _google(n, title, source, minutes=0.0, **kw):
    return _h(n, title, source, minutes, named=("GOOGL",), tags=frozenset({"subject:stock:GOOGL", "exposes:GOOGL"}), **kw)


def _room(early=False):
    room = bn.Newsroom(early=early)
    room.listed = LISTED
    for i, title in enumerate(("Farmers plant winter wheat early", "Museum opens new wing in Lisbon", "Coach resigns following cup defeat", "Ferry timetable changes announced")):
        room.learn(_h(900 + i, title, "other", -600))
    return room


CYBER = (("cyber", "happened"),)


def test_two_outlets_on_a_large_company_make_one_alert_and_others_join_it():
    room = _room()
    assert room.read(_google(1, "Google confirms hackers stole Gemini code in breach", "bleeping_computer")) is None
    kind, story = room.read(_google(2, "Hackers stole Gemini code, Google confirms", "zerohedge", 20))
    assert kind == bn.NEW and not story.early and story.companies == ["GOOGL"] and story.first.source == "bleeping_computer"
    kind, same = room.read(_google(3, "Google says hackers stole Gemini code", "cnbc_world", 30))
    assert kind == bn.JOINED and same is story and len(story.outlets) == 3
    assert room.read(_google(4, "Google hackers stole Gemini code, company confirms", "cnbc_markets", 31)) is None, "one owner's feeds are one outlet"
    assert len(room.stories) == 1


def test_one_owners_feeds_our_own_summaries_and_late_arrivals_do_not_confirm():
    room = _room()
    room.read(_google(1, "Google confirms hackers stole Gemini code", "cnbc_world"))
    assert room.read(_google(2, "Google confirms hackers stole Gemini code", "cnbc_tech", 5)) is None
    assert room.read(_google(3, "Google confirms hackers stole Gemini code", "telegram", 6)) is None
    assert room.read(_google(4, "Google confirms hackers stole Gemini code", "reuters", 7, late=4 * 3600)) is None


@pytest.mark.parametrize("tags,outlets", [({"exposes:USO"}, 3), (set(), 4), ({"subject:zone:gulf_hormuz"}, 2)])
def test_how_many_outlets_a_story_needs(tags, outlets):
    room, got = _room(), []
    for i in range(5):
        got.append(room.read(_h(i, "Tanker struck near coast, navy confirms", f"paper{i}", i, tags=frozenset(tags))))
    assert [bool(g and g[0] == bn.NEW) for g in got].index(True) == outlets - 1


def test_a_false_ticker_and_an_exchange_are_no_company():
    assert bn.companies(_h(1, "NASA repairs station", "a", named=("NASA",), tags=frozenset({"subject:stock:NASA"})), LISTED) == []
    assert bn.companies(_h(2, "Nasdaq notice received", "a", named=("NDAQ",), tags=frozenset({"subject:stock:NDAQ"})), LISTED | {"NDAQ"}) == []
    assert bn.companies(_h(3, "US strikes Cuba", "a", tags=frozenset({"subject:stock:NVDA", "exposes:NVDA"})), LISTED) == [], "an exposure is not a name"


@pytest.mark.parametrize("title", ["US stocks slip after Fed minutes hint at further rises", "IonQ jumps; Under Armour gains on insider buying", "Why Nvidia fell on Monday",
                                   "U.S. stock futures steady after third decline", "Cathie Wood's weekly trades: buys Taiwan Semiconductor", "Is Nvidia a buy now?",
                                   "Update: US Equities Fall for Second Day as Alphabet Slides", "Wall Street Puts Megacap Tech Stocks Back on Top"])
def test_recaps_and_opinion_are_not_news(title):
    assert not bn.is_news(_h(1, title, "a"))


@pytest.mark.parametrize("title", ["Trump says US launched strike against Cuba", "Oil Prices Jump 4.5% as Trump Weighs New Iran Strikes", "Tanker hit at Saudi Arabian port"])
def test_real_news_counts(title):
    assert bn.is_news(_h(1, title, "a"))


def test_a_further_turn_of_the_story_is_no_second_alert():
    room, tags = _room(), frozenset({"exposes:USO"})
    for i, s in enumerate("abc"):
        room.read(_h(i, "Oil prices jump 4.5% as Trump weighs new Iran strikes", s, i, tags=tags))
    (story,) = room.stories
    for i, s in enumerate("defg"):
        room.read(_h(10 + i, "Trump weighing new round of major strikes against Iran", s, 260 + i, tags=tags))
    assert room.stories == [story] and len(story.outlets) >= 4


def test_an_early_line_shows_one_outlet_and_rises_once():
    room = _room(early=True)
    kind, story = room.read(_google(1, "Google confirms hackers stole Gemini code", "bleeping_computer", facts=CYBER, known="new"))
    assert kind == bn.NEW and story.early and bn.headline_line(story).startswith("One source so far: ")
    assert "counts as confirmed when 2 outlets" in bn.description(story)
    kind, same = room.read(_google(2, "Hackers stole Gemini code, Google confirms", "zerohedge", 21))
    assert kind == bn.CONFIRMED and same is story and not story.early and bn.headline_line(story).startswith("Breaking: ")
    assert room.read(_google(3, "Google confirms: hackers stole Gemini code", "reuters", 30))[0] == bn.JOINED


def test_an_early_line_does_not_rise_on_a_late_echo_but_does_on_a_new_burst():
    room = _room(early=True)
    _, story = room.read(_google(1, "Google confirms hackers stole Gemini code", "a", facts=CYBER, known="new"))
    assert room.read(_google(2, "Google confirms hackers stole Gemini code", "b", 7 * 60))[0] == bn.JOINED and story.early
    assert room.read(_google(3, "Google confirms hackers stole Gemini code", "c", 7 * 60 + 10))[0] == bn.CONFIRMED and not story.early


def test_early_needs_a_clear_new_event():
    company = dict(named=("GOOGL",), tags=frozenset({"subject:stock:GOOGL"}))
    assert bn.clear_event(_h(1, "Google confirms breach", "a", facts=CYBER, known="new", **company), LISTED)
    assert not bn.clear_event(_h(1, "Google confirms breach", "a", facts=CYBER, known="repeat", **company), LISTED)
    assert not bn.clear_event(_h(1, "Google may be breached", "a", facts=(("cyber", "possible"),), **company), LISTED)
    assert bn.clear_event(_h(1, "Gas carrier struck in Strait of Hormuz", "a"), LISTED)
    assert not bn.clear_event(_h(1, "Iran says talks on Hormuz go on", "a"), LISTED)


def test_a_story_survives_a_restart_as_json():
    room = _room()
    room.read(_google(1, "Google confirms hackers stole Gemini code", "a", facts=CYBER))
    _, story = room.read(_google(2, "Hackers stole Gemini code, Google confirms", "b", 5))
    story.move_lines = {"GOOGL": "x"}
    again = bn.Story.restore(json.loads(json.dumps(story.state())))
    assert again == story and bn.description(again) == bn.description(story)


# ── the move after the story ─────────────────────────────────────────────────────────────────────────────────────────────────────────────

def _utc(*a):
    return datetime(*a, tzinfo=timezone.utc)


@pytest.mark.parametrize("told,look,same", [
    (_utc(2026, 12, 29, 15, 0), _utc(2026, 12, 29, 16, 0), True),
    (_utc(2026, 12, 29, 20, 30), _utc(2026, 12, 29, 21, 0), True),          # half an hour before the close
    (_utc(2026, 12, 29, 20, 50), _utc(2026, 12, 30, 14, 45), False),        # too little of the session left
    (_utc(2026, 12, 29, 7, 0), _utc(2026, 12, 29, 14, 45), False),          # before the open
    (_utc(2026, 12, 31, 22, 0), _utc(2027, 1, 4, 14, 45), False),           # New Year and a weekend
    (_utc(2026, 11, 27, 17, 30), _utc(2026, 11, 27, 18, 0), True),          # a half day shuts at one
])
def test_when_the_move_is_read(told, look, same):
    assert story_moves.look_at(told) == (look, same)


def test_a_move_starts_at_the_last_price_before_the_story():
    told = _utc(2026, 12, 29, 15, 0)
    start, end = (told - timedelta(minutes=1), 100.0), (told + timedelta(minutes=59), 98.6)
    assert story_moves.move(start, end, told) == pytest.approx(-1.4)
    assert story_moves.move((told - timedelta(hours=2), 100.0), end, told) is None, "an old price holds what came before the story"
    assert story_moves.move((told - timedelta(minutes=6), 100.0), end, told) is None, "six minutes of it are not the story's"
    assert story_moves.move(start, (told - timedelta(minutes=2), 98.0), told) is None
    assert story_moves.move(start, (end[0], 50.0), told) is None, "a split"
    assert story_moves.move(None, end, told) is None
    assert story_moves.line("GOOGL", -1.4, -0.2, told) == "GOOGL after the story: down 1.4% in 60 minutes, S&P 500 -0.2%."
    assert story_moves.line("GOOGL", 2.0, -0.01, told).endswith("up 2.0% in 60 minutes, S&P 500 flat.")
    assert "15 minutes into the next session" in story_moves.line("NVDA", 0.1, None, _utc(2026, 12, 28, 3, 0))


# ── the service ──────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────

class _Db:
    def __init__(self, news=(), stories=(), prices=None):
        self.news, self.stories, self.prices, self.updates, self.there = list(news), list(stories), prices or {}, [], set()

    async def query(self, sql, *args):
        if sql == bw._NEWS_SQL:
            return [r for r in self.news if r["created_at"] > args[1]]
        if sql == bw._STORIES_SQL:
            return self.stories
        if sql == bw._THERE_SQL:
            return [{"there": 1}] if args[0] in self.there else []
        if sql == bw._PRICE_SQL:
            best = {t: max(((at, p) for at, p in self.prices.get(t, ()) if args[2] < at <= args[1]), default=None) for t in args[0]}
            return [{"ticker": t, "time": b[0].isoformat(), "close": b[1]} for t, b in best.items() if b]
        return [{"ticker": t} for t in LISTED]

    async def execute(self, sql, *args):
        self.updates.append(args)


def _row(n, title, source, minutes, **kw):
    at = T0 + timedelta(minutes=minutes)
    return {"id": f"00000000-0000-0000-0000-{n:012d}", "headline": title, "source": source, "occurred_at": at, "created_at": at + timedelta(seconds=30),
            "primary_entity_id": "GOOGL", "primary_entity_type": "company", "named_entities": ["GOOGL"], "tags": ["subject:stock:GOOGL"],
            "story": json.dumps({"facts": [{"what": "cyber", "status": "happened"}], "memory": {"kind": "new"}}), **kw}


def _watch(db, monkeypatch, early=False, save_ok=True):
    monkeypatch.setenv(switches.BREAKING_NEWS_EARLY, "1" if early else "")
    log = {"saved": [], "sent": [], "shown": []}

    async def save(c):
        log["saved"].append(c)
        return save_ok

    async def send(c):
        log["sent"].append(c)

    async def show(c):
        log["shown"].append(c)
    return bw.BreakingWatch(db, save, send, show), log


def _pass(w, minutes):
    return asyncio.run(w.run_once(T0 + timedelta(minutes=minutes)))


ONE = _row(1, "Google confirms hackers stole Gemini code", "bleeping_computer", 0)
TWO = _row(2, "Hackers stole Gemini code, Google confirms", "zerohedge", 20)


def test_early_is_shown_to_the_site_only_then_raised_in_place_and_sent_once(monkeypatch):
    db = _Db([ONE])
    w, log = _watch(db, monkeypatch, early=True)
    assert _pass(w, 2)["shown"] == 1 and not log["sent"]
    early = log["saved"][0]
    assert early.alert_tier == AlertTier.WATCH and "one_source" in early.tags and early.primary_entity_id.startswith("story:") and early.entity_ids == [early.primary_entity_id]
    db.news.append(TWO)
    assert _pass(w, 21)["sent"] == 1
    assert len(log["saved"]) == 1 and len(log["sent"]) == 1 and log["sent"][0].correlation_id == early.correlation_id and db.updates[0][1] == 2
    assert _pass(w, 22) == {"shown": 0, "sent": 0, "updated": 0, "failed": 0}


def test_an_alert_that_rises_is_new_and_cites_nothing_younger_than_itself(monkeypatch):
    db = _Db([ONE])
    w, log = _watch(db, monkeypatch, early=True)
    _pass(w, 2)
    db.news.append(TWO)
    _pass(w, 21)
    raised = log["sent"][0]
    assert raised.detected_at == TWO["created_at"] == db.updates[0][9] and raised.supporting_event_ids == [TWO["id"]]
    db.news.append(_row(3, "Google says hackers stole Gemini code", "reuters", 30))
    assert _pass(w, 31)["updated"] == 1
    assert db.updates[-1][9] == raised.detected_at and db.updates[-1][4] == [TWO["id"]], "the later outlet came after the alert"
    assert "3 independent outlets" in db.updates[-1][3]


def test_a_start_that_fails_halfway_does_not_split_a_story(monkeypatch):
    first = _Db([ONE, TWO])
    w, log = _watch(first, monkeypatch)
    _pass(w, 21)
    db = _Db([ONE, TWO], stories=[{"story": json.dumps(log["sent"][0].metrics_summary["breaking"])}])
    query, down = db.query, [True]

    async def once_down(sql, *args):
        if sql == bw._NEWS_SQL and down and down.pop():
            raise TimeoutError("busy")
        return await query(sql, *args)
    db.query = once_down
    again, log2 = _watch(db, monkeypatch)
    with pytest.raises(TimeoutError):
        _pass(again, 23)
    _pass(again, 24)
    assert len(again.room.stories) == 1 and again._told[again.room.stories[0].id].story is again.room.stories[0] and not log2["saved"]


def test_a_save_that_was_made_but_not_answered_is_not_lost(monkeypatch):
    db = _Db([ONE, TWO])
    w, log = _watch(db, monkeypatch, save_ok=False)
    assert _pass(w, 21)["failed"] == 1
    db.there.add(log["saved"][0].correlation_id)
    assert _pass(w, 22)["sent"] == 1 and len(log["saved"]) == 1 and len(log["sent"]) == 1


def test_without_the_early_switch_nothing_is_said_of_one_outlet(monkeypatch):
    w, log = _watch(_Db([ONE]), monkeypatch)
    _pass(w, 2)
    assert not log["saved"]


def test_nothing_is_sent_that_was_not_stored_and_it_stops_trying(monkeypatch):
    w, log = _watch(_Db([ONE, TWO]), monkeypatch, save_ok=False)
    for m in (21, 22, 23, 24, 25):
        _pass(w, m)
    assert not log["sent"] and len(log["saved"]) == bw.TRIES


def test_a_restart_tells_no_story_twice(monkeypatch):
    db = _Db([ONE, TWO])
    w, log = _watch(db, monkeypatch)
    _pass(w, 21)
    db.stories = [{"story": json.dumps(log["sent"][0].metrics_summary["breaking"])}]
    again, log2 = _watch(db, monkeypatch)
    _pass(again, 23)
    assert not log2["saved"] and not log2["sent"] and not db.updates
    db.news.append(_row(3, "Google says hackers stole Gemini code", "reuters", 30))
    assert _pass(again, 31)["updated"] == 1 and not log2["sent"]


def test_the_move_is_added_later_without_a_second_message(monkeypatch):
    def bars(before, after):
        return [(T0 - timedelta(minutes=90), 110.0), (T0 - timedelta(minutes=1), before), (T0 + timedelta(minutes=59), after)]
    db = _Db([ONE, TWO], prices={"GOOGL": bars(100.0, 98.6), "SPY": bars(500.0, 499.0)})
    w, log = _watch(db, monkeypatch)
    _pass(w, 21)
    assert "after the story" not in log["sent"][0].description
    assert _pass(w, 70)["updated"] == 1 and len(log["sent"]) == 1
    assert "GOOGL after the story: down 1.4% in 60 minutes, S&P 500 -0.2%." in db.updates[-1][3]
    assert _pass(w, 75)["updated"] == 0


def test_no_price_says_nothing_and_is_given_up(monkeypatch):
    w, _ = _watch(_Db([ONE, TWO]), monkeypatch)
    _pass(w, 21), _pass(w, 70)
    (told,) = w._told.values()
    assert not told.moves_done
    _pass(w, 190)
    assert told.moves_done and not told.story.move_lines


def test_the_old_headline_rules_have_a_switch_of_their_own(monkeypatch):
    for name in (switches.HEADLINE_THEN_MOVE, switches.OLD_HEADLINE_RULES_OFF, switches.BREAKING_NEWS):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv(switches.BREAKING_NEWS, "1")
    assert not news_then_move.REPLACES & correlation._silent_rules()
    monkeypatch.setenv(switches.OLD_HEADLINE_RULES_OFF, "1")
    assert news_then_move.REPLACES | {news_then_move.RULE_ID} <= correlation._silent_rules()
