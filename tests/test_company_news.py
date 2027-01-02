"""The two repaired headline rules: shared/utils/company_news.py and services/correlation/company_news_watch.py."""
from __future__ import annotations

import asyncio
import json
from datetime import datetime, timedelta, timezone

import pytest

from services.correlation import company_news_watch as cw
from services.correlation import main as correlation
from shared.models import AlertTier
from shared.utils import breaking_news as bn
from shared.utils import company_news as cn
from shared.utils import news_then_move, switches
from shared.utils.company_table import build

NAMES = {"Salesforce, Inc.": "CRM", "NVIDIA CORP": "NVDA", "Hershey Co": "HSY", "Oracle Corp": "ORCL", "Target Corp": "TGT", "British American Tobacco p.l.c.": "BTI",
         "Tesla, Inc.": "TSLA", "General Motors Co": "GM", "Coinbase Global, Inc.": "COIN", "Zscaler, Inc.": "ZS", "CrowdStrike Holdings, Inc.": "CRWD",
         "3M CO": "MMM", "JPMORGAN CHASE & CO": "JPM", "Darden Restaurants Inc": "DRI"}
LISTED = frozenset(NAMES.values())
TABLE = build(NAMES, LISTED)
CLOSED = datetime(2026, 12, 2, 21, 3, tzinfo=timezone.utc)       # Wednesday, three minutes after the close
OPEN = datetime(2026, 12, 2, 16, 0, tzinfo=timezone.utc)
EPS = "Salesforce Non-GAAP EPS of $4.14 beats by $0.69, revenue of $11.63B beats by $170M"


def _h(title, told=CLOSED, n=1, **kw):
    return bn.Headline(id=f"00000000-0000-0000-0000-{n:012d}", title=title, source="seekingalpha", at=told.timestamp(), seen=told.timestamp() + 60, **kw)


def _about(title):
    return [(r.ticker, r.events) for r in cn.reports(_h(title), TABLE, LISTED)]


@pytest.mark.parametrize("title,found", [
    (EPS, [("CRM", ("results",))]),
    ("Hershey to buy protein bar maker BUILT Brands for $2.8B", [("HSY", ("deal",))]),
    ("CrowdStrike to buy Zscaler in $44 billion deal as AI supercharges cyberattacks", [("CRWD", ("deal",)), ("ZS", ("deal",))]),
    ("Nvidia reinstates Jensen Huang as chief executive", [("NVDA", ("chief",))]),
    ("Target Reports Strong Third Quarter Results and Raises Full-Year Outlook", [("TGT", ("results", "outlook"))]),
])
def test_a_companys_own_event_is_read(title, found):
    assert _about(title) == found


@pytest.mark.parametrize("title", [
    "Britain cannot support US strike on Cuba, minister says",                          # the theme exposes NVDA; the headline names no company
    "Nvidia chips recovered after high-speed chase in California",                      # named, and nothing the company did
    "Hackers Target Acronis Backup Plugin, FDA approval system hit",                    # a verb
    "British police to acquire new drones",                                             # a nationality
    "Kodiak Sciences to sell 3M shares in underwritten public offering",                # a number
    "Tesla and GM battery supplier LG Energy Solution halts production after cyberattack",
    "Valvoline cut to Sell equivalent at J.P. Morgan as price-driven growth seen moderating",
    "Bronx man charged over hacked accounts in a long running fraud that used the name of Coinbase",
    "Salesforce (CRM) Dips More Than Broader Market after earnings: What You Should Know",
    "Should you buy Oracle after earnings?",
])
def test_what_is_no_news_of_a_company_is_left_alone(title):
    assert _about(title) == []


def test_a_company_that_is_not_large_is_left_alone():
    assert cn.reports(_h(EPS), TABLE, LISTED - {"CRM"}) == []


def test_looks_outside_the_session_are_soon_and_then_at_the_opening():
    looks = cn.looks(CLOSED)
    assert [x.when for x in looks] == [cn.OUTSIDE] * 3 + [cn.OPENING] and looks[0].at == CLOSED + timedelta(minutes=15)
    assert looks[-1].at == datetime(2026, 12, 3, 14, 45, tzinfo=timezone.utc)
    just_before = datetime(2026, 12, 3, 14, 20, tzinfo=timezone.utc)
    assert [x.when for x in cn.looks(just_before)] == [cn.OPENING], "a quarter of an hour later the market is open: one look, past the opening prints"
    assert [x.when for x in cn.looks(OPEN)] == [cn.SESSION] * 3
    friday = datetime(2026, 12, 4, 22, 0, tzinfo=timezone.utc)
    assert cn.looks(friday)[-1].at == datetime(2026, 12, 7, 14, 45, tzinfo=timezone.utc)


def test_the_last_close_before_the_news():
    assert cn.last_close(OPEN) == datetime(2026, 12, 1, 21, 0, tzinfo=timezone.utc)
    assert cn.last_close(CLOSED) == datetime(2026, 12, 2, 21, 0, tzinfo=timezone.utc)
    assert cn.last_close(datetime(2026, 11, 29, 12, 0, tzinfo=timezone.utc)) == datetime(2026, 11, 27, 18, 0, tzinfo=timezone.utc), "a half day"


@pytest.mark.parametrize("pct,market,swing,big", [
    (-8.9, 0.0, 2.4, True), (1.4, 0.0, 1.0, False), (2.0, 1.5, 1.0, False), (2.0, 0.0, 4.0, False), (0.3, -3.0, 1.0, False), (-4.5, 3.1, 3.0, True),
    (5.0, None, 1.0, False), (None, 0.0, 1.0, False), (5.0, 0.0, None, False),
])
def test_a_move_is_large_for_the_stock_and_its_own(pct, market, swing, big):
    assert cn.enough(pct, market, swing, 0.75) is big


def test_the_same_story_by_its_articles_or_its_words():
    h = _h("Moderna lands huge win from federal appeals court over vaccine patents")
    assert cn.same_story(h, [h.id], []) and cn.same_story(h, [], ["Federal appeals court hands Moderna win over vaccine patents"])
    assert not cn.same_story(h, ["x"], ["Moderna names new finance chief"])


def test_the_lines_say_before_or_after():
    r = cn.reports(_h(EPS), TABLE, LISTED)[0]
    assert cn.before_line(r, -8.9, 0.01).startswith("CRM was already down 8.9% since the last close when this news was published, S&P 500 flat: Salesforce")
    looks = cn.looks(r.told)
    assert cn.after_line(r, 4.0, 0.3, looks[1]).startswith("CRM up 4.0% in the 30 minutes after this news outside trading hours, S&P 500 +0.3%: ")
    assert "to 15 minutes into the session" in cn.after_line(r, 4.0, None, looks[-1])


# ── the service ──────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────

class _Db:
    """Headlines, prices as (ticker, time, close) and what was stored."""

    def __init__(self, heads, prices, swing=2.4):
        self.heads, self.prices, self.swing = heads, prices, swing
        self.rows, self.breaking, self.later, self.fail = {}, [], [], set()
        self.now = None

    async def query(self, sql, *a):
        for word in self.fail:
            if word in sql:
                raise RuntimeError(word)
        if "FROM events" in sql:
            return [self._row(h) for h in self.heads if h.seen <= self.now.timestamp() and h.seen > a[1].timestamp() and h.at > a[0].timestamp()]
        if "stddev_samp" in sql:
            return [{"n": 60, "swing": self.swing}]
        if "tradfi_bars" in sql:
            out = []
            for t in a[0]:
                had = [(at, p) for x, at, p in self.prices if x == t and a[2] < at <= min(a[1], self.now)]
                if had:
                    out.append({"ticker": t, "time": max(had)[0], "close": max(had)[1]})
            return out
        if "BREAKING_NEWS" in sql:
            return self.breaking
        if "SELECT 1 FROM correlations" in sql:
            return [{"x": 1}] if a[0] in self.rows else []
        if "SELECT description" in sql:
            return [{"description": self.rows[a[0]].description}]
        if "metrics_summary->'company_news'" in sql:
            return [{"ticker": c.primary_entity_id, "id": i, "told": json.dumps(c.metrics_summary["company_news"])} for i, c in self.rows.items()]
        raise AssertionError(sql)

    async def execute(self, sql, *a):
        self.later.append(a)

    @staticmethod
    def _row(h):
        utc = timezone.utc
        return {"id": h.id, "headline": h.title, "source": h.source, "occurred_at": datetime.fromtimestamp(h.at, utc), "created_at": datetime.fromtimestamp(h.seen, utc),
                "primary_entity_id": "", "primary_entity_type": "", "named_entities": [], "tags": [], "story": None}


def _watch(db, monkeypatch):
    sent, shown = [], []

    async def universe(_):
        return sorted(LISTED)

    async def names(_):
        return NAMES

    async def save(c):
        db.rows[c.correlation_id] = c
        return True

    async def publish(c):
        await save(c)
        if "publish" in db.fail:
            raise RuntimeError("kafka")
        sent.append(c)
        return True

    async def send(c):
        sent.append(c)

    async def show(c):
        shown.append(c)

    monkeypatch.setattr(cw, "load_universe", universe)
    monkeypatch.setattr(cw, "load_aliases", names)
    return cw.CompanyNewsWatch(db, None, publish, send, save, show), sent, shown


def _run(w, db, *times):
    async def go():
        out = []
        for t in times:
            db.now = t
            out.append(await w.run_once(t))
        return out
    return asyncio.run(go())


def _bars(ticker, *points):
    return [(ticker, at, p) for at, p in points]


def _flat():
    return [("SPY", datetime(2026, 12, 1, 14, 30, tzinfo=timezone.utc) + timedelta(minutes=m), 700.0) for m in range(0, 3 * 1440, 1)]


LAST = datetime(2026, 12, 2, 20, 59, tzinfo=timezone.utc)
OPENING = datetime(2026, 12, 3, 14, 44, tzinfo=timezone.utc)


def _m(n):
    return timedelta(minutes=n)


def test_results_that_had_moved_the_stock_go_out_with_the_news_and_get_the_next_opening(monkeypatch):
    db = _Db([_h(EPS)], _flat() + _bars("CRM", (LAST, 100.0), (CLOSED - _m(1), 91.0), (OPENING, 88.0)))
    w, sent, _ = _watch(db, monkeypatch)
    _run(w, db, CLOSED + _m(2))
    assert not sent, "the last bars are still being stored"
    _run(w, db, CLOSED + _m(5), CLOSED + _m(6), OPENING + _m(3))
    assert len(sent) == 1 and not db.later
    c = sent[0]
    assert (c.rule_id, c.alert_tier, c.primary_entity_id, c.trigger_event_id) == (cn.BEFORE_RULE, AlertTier.ALERT, "CRM", _h(EPS).id)
    assert c.summary_headline.startswith("CRM was already down 9.0%") and "moves about 2.4%" in c.description
    _run(w, db, OPENING + _m(7), OPENING + _m(8))
    assert len(db.later) == 1 and "CRM after the story: down 3.3%" in db.later[0][1] and len(sent) == 1


def test_a_move_after_the_news_in_late_trading_need_not_wait_for_the_opening(monkeypatch):
    db = _Db([_h(EPS)], _flat() + _bars("CRM", (LAST, 100.0), (CLOSED + _m(29), 95.0)))
    w, sent, _ = _watch(db, monkeypatch)
    _run(w, db, CLOSED + _m(6), CLOSED + _m(20), CLOSED + _m(35))
    assert [c.rule_id for c in sent] == [cn.AFTER_RULE] and "30 minutes after this news outside trading hours" in sent[0].summary_headline


def test_one_alert_a_stock_and_session_citing_every_report(monkeypatch):
    other = _h("Salesforce raises full-year revenue guidance", CLOSED + _m(3), 2)
    db = _Db([_h(EPS), other], _flat() + _bars("CRM", (LAST, 100.0), (OPENING, 108.0)))
    w, sent, _ = _watch(db, monkeypatch)
    _run(w, db, CLOSED + _m(10), OPENING + _m(7), OPENING + _m(8))
    assert len(sent) == 1 and sent[0].trigger_event_id == _h(EPS).id and sent[0].supporting_event_ids == [other.id]
    assert "Also published: Salesforce raises" in sent[0].description and sent[0].metrics_summary["company_news"]["kind"] == "after"


def test_a_small_move_or_a_market_move_raises_nothing(monkeypatch):
    db = _Db([_h(EPS)], _flat() + _bars("CRM", (LAST, 100.0), (OPENING, 101.6)))
    w, sent, _ = _watch(db, monkeypatch)
    _run(w, db, CLOSED + _m(10), OPENING + _m(7))
    assert not sent and not w._open


def test_what_follows_a_report_of_a_price_move_is_no_reaction(monkeypatch):
    db = _Db([_h("Salesforce shares fall after results miss estimates")], _flat() + _bars("CRM", (LAST, 100.0), (OPENING, 92.0)))
    w, sent, _ = _watch(db, monkeypatch)
    _run(w, db, CLOSED + _m(10), OPENING + _m(7))
    assert not sent


def test_news_already_sent_as_breaking_is_only_shown(monkeypatch):
    db = _Db([_h(EPS)], _flat() + _bars("CRM", (LAST, 100.0), (CLOSED - _m(1), 91.0)))
    db.breaking = [{"trigger": _h(EPS).id, "ids": [], "titles": []}]
    w, sent, shown = _watch(db, monkeypatch)
    _run(w, db, CLOSED + _m(6))
    assert not sent and [c.alert_tier for c in shown] == [AlertTier.WATCH] and len(db.rows) == 1


def test_a_restart_tells_nothing_twice_and_still_adds_the_later_move(monkeypatch):
    db = _Db([_h(EPS)], _flat() + _bars("CRM", (LAST, 100.0), (CLOSED - _m(1), 91.0), (OPENING, 88.0)))
    w, sent, _ = _watch(db, monkeypatch)
    _run(w, db, CLOSED + _m(6))
    again, resent, _ = _watch(db, monkeypatch)
    _run(again, db, CLOSED + _m(30), OPENING + _m(7))
    assert len(sent) == 1 and not resent and len(db.later) == 1


def test_a_restart_overnight_still_reads_the_opening_but_not_an_old_move(monkeypatch):
    db = _Db([_h(EPS)], _flat() + _bars("CRM", (LAST, 100.0), (CLOSED - _m(1), 91.0), (OPENING, 100.0)))
    w, sent, _ = _watch(db, monkeypatch)
    _run(w, db, CLOSED + _m(300), OPENING + _m(7))
    assert [c.rule_id for c in sent] == [cn.AFTER_RULE] and "up 9.9%" in sent[0].summary_headline


def test_a_failed_send_is_tried_again_without_a_second_row(monkeypatch):
    db = _Db([_h(EPS)], _flat() + _bars("CRM", (LAST, 100.0), (CLOSED - _m(1), 91.0)))
    w, sent, _ = _watch(db, monkeypatch)
    db.fail = {"publish"}
    assert _run(w, db, CLOSED + _m(6))[0]["failed"] == 1 and not sent
    db.fail = set()
    _run(w, db, CLOSED + _m(7), CLOSED + _m(8))
    assert len(sent) == 1 and len(db.rows) == 1


def test_a_report_that_keeps_failing_is_let_go(monkeypatch):
    db = _Db([_h(EPS)], _flat() + _bars("CRM", (LAST, 100.0), (CLOSED - _m(1), 91.0)))
    db.fail = {"tradfi_bars"}
    w, sent, _ = _watch(db, monkeypatch)
    out = _run(w, db, *(CLOSED + _m(6 + i) for i in range(5)))
    assert [o["failed"] for o in out] == [1, 1, 1, 0, 0] and not w._open


def test_a_failed_first_read_loses_nothing(monkeypatch):
    db = _Db([_h(EPS)], _flat() + _bars("CRM", (LAST, 100.0), (CLOSED - _m(1), 91.0)))
    w, sent, _ = _watch(db, monkeypatch)
    db.fail = {"FROM events"}
    with pytest.raises(RuntimeError):
        _run(w, db, CLOSED + _m(5))
    db.fail = set()
    _run(w, db, CLOSED + _m(6))
    assert len(sent) == 1


def test_too_few_closes_raise_nothing(monkeypatch):
    db = _Db([_h(EPS)], _flat() + _bars("CRM", (LAST, 100.0), (CLOSED - _m(1), 91.0)), swing=None)
    w, sent, _ = _watch(db, monkeypatch)
    _run(w, db, CLOSED + _m(6))
    assert not sent


def test_the_switch_silences_the_old_rules_and_is_off(monkeypatch):
    monkeypatch.delenv(switches.HEADLINE_RULES_REPAIRED, raising=False)
    monkeypatch.delenv(switches.OLD_HEADLINE_RULES_OFF, raising=False)
    monkeypatch.delenv(switches.HEADLINE_THEN_MOVE, raising=False)
    assert not cn.REPLACES & correlation._silent_rules()
    monkeypatch.setenv(switches.HEADLINE_RULES_REPAIRED, "1")
    assert cn.REPLACES <= correlation._silent_rules() and cn.REPLACES == news_then_move.REPLACES


def test_a_board_approving_a_buyback_is_no_trial_and_quoted_guidance_is_no_outlook():
    def kinds(title: str) -> set:
        return {name for name, pattern in cn._EVENTS.items() if pattern.search(title)}
    assert kinds("Earnings snapshot: Kroger tops Q3 expectations and lifts FY2026 EPS outlook; approves $2B buyback") == {"results", "outlook"}
    assert kinds("Nvidia CEO received White House \u201cguidance\u201d ahead of Congress hearings") == set()
    assert kinds("FDA approves Novo's next-generation obesity injection") == {"trial"} and "outlook" in kinds("NetApp beats Q2 street views, raises guidance")
