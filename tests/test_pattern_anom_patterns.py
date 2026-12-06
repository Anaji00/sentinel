"""The five anomaly-score patterns: each fires on its case, stays quiet beside it, and never reads a dead feed as "nothing happened"."""
from datetime import date, datetime, timedelta, timezone

from shared.patterns import anom_activity_before_news as before_news
from shared.patterns import anom_feed_character as feed
from shared.patterns import anom_loud_but_flat as flat
from shared.patterns import anom_stated_chance as chance
from shared.patterns import anom_unexplained_move as unexplained
from shared.patterns.base import Check, Finding, Inputs
from shared.utils import anom_patterns as ap

DAYS = [d for d in (date(2026, 8, 3) + timedelta(days=i) for i in range(130)) if d.weekday() < 5][:80]
S = DAYS[-1]


def closes(last=0.0, names=("AAA",)):
    out = {"SPY": {d: 500.0 for d in DAYS}}
    for name in names:
        price, series = 100.0, {}
        for i, d in enumerate(DAYS):
            price *= 1 + (0.01 if i % 2 else -0.01) + (last if d == S else 0.0)
            if d == S and last is None:
                price = series[DAYS[-2]]
            series[d] = price
        out[name] = series
    return out


def flat_closes():
    c = closes()
    c["AAA"][S] = c["AAA"][DAYS[-2]] * 1.001
    return c


def at(day, hour=11):
    return datetime(day.year, day.month, day.day, hour, tzinfo=ap.NY)


def feed_rows(day=S, extra=(), hour=10):
    """A news feed that is clearly delivering, about other names."""
    return [{"t": f"Z{i}", "at": at(day, hour), "n": 1} for i in range(ap.MIN_NEWS_ROWS + 5)] + list(extra)


KINDS = {"AAA": "stock", "QQQ": "fund", "BBB": "stock"}


def inputs(rows, c=None, now=None, kinds=None):
    return Inputs(now=now or at(S, 20).astimezone(timezone.utc), closes=c or {}, rows=rows, kinds=KINDS if kinds is None else kinds)


# ---- move with no stored cause --------------------------------------------------------------------------------------------------------

def liquid(*names, ratio=3.0, usd=2e8, day=S, sessions=20):
    return [{"t": n, "day": day, "usd": usd, "volume": ratio * 1000.0, "usual": 1000.0, "sessions": sessions} for n in names]


def _move(c, news=None, events=(), vol=None):
    return unexplained.detect(inputs({"news": feed_rows() if news is None else news, "events": list(events),
                                      "liquid": liquid("AAA", "QQQ") if vol is None else vol}, c))


def test_unexplained_move_fires_and_is_quiet_with_a_cause_a_due_report_or_a_dead_feed():
    big = closes(last=0.12)
    found = _move(big)
    assert [f.subject for f in found] == ["AAA"] and "no news or filing" in found[0].headline and found[0].numbers["volume_ratio"] == 3.0
    assert _move(big, news=feed_rows(extra=[{"t": "AAA", "at": at(S, 9), "n": 1}])) == []
    assert _move(big, events=[{"t": "AAA", "kind": "filing", "at": at(S, 9), "id": "e"}]) == []
    assert _move(big, events=[{"t": "AAA", "kind": "earnings_report", "at": at(DAYS[-5]), "report_date": str(S)}]) == []
    assert _move(big, news=[]) == [], "no feed, so no claim of no cause"
    assert _move(closes()) == []
    penny = {"SPY": big["SPY"], "AAA": {d: v / 50 for d, v in big["AAA"].items()}, "QQQ": big["AAA"]}
    assert _move(penny) == [], "under $5, and an index fund is not a company"


def test_unexplained_move_needs_a_liquid_name_on_heavy_volume():
    big = closes(last=0.12)
    assert _move(big, vol=liquid("AAA", ratio=1.4)) == [], "ordinary volume"
    assert _move(big, vol=liquid("AAA", usd=4e7)) == [], "under $50M traded"
    assert _move(big, vol=liquid("BBB")) == [], "in the runner's closes but not among the liquid names"
    assert _move(big, vol=liquid("AAA", sessions=5)) == [], "too little history to know its usual volume"
    assert _move(big, vol=liquid("AAA", day=DAYS[-2])) == [] and _move(big, vol=[]) == [], "no volumes for the session"


def test_unexplained_move_counts_causes_from_three_days_back():
    big = closes(last=0.12)
    two_days = at(S - timedelta(days=2), 17)
    assert _move(big, news=feed_rows(extra=[{"t": "AAA", "at": two_days, "n": 1}])) == []
    assert _move(big, events=[{"t": "AAA", "kind": "earnings_surprise", "at": two_days, "id": "e"}]) == []
    assert [f.subject for f in _move(big, news=feed_rows(extra=[{"t": "AAA", "at": at(S - timedelta(days=4), 17), "n": 1}]))] == ["AAA"]
    assert unexplained.PATTERN.version == 2 and unexplained.PATTERN.title != "Move With No Stored Cause", "version 1 follow-ups are not pooled"


def test_unexplained_move_follow_up_says_whether_an_explanation_arrived():
    f = Finding(subject="AAA", session=DAYS[-3], headline="x")
    later = at(DAYS[-2])
    check = Check(2, "", {"kind": "explained"})
    rows = {"news": feed_rows(DAYS[-2], [{"t": "AAA", "at": later, "n": 1}]), "events": []}
    assert unexplained.judge(check, f, inputs(rows, closes())).held is True
    assert unexplained.judge(check, f, inputs({"news": feed_rows(DAYS[-2]), "events": []}, closes())).held is False
    assert unexplained.judge(check, f, inputs({"news": [], "events": []}, closes())).held is None
    assert unexplained.judge(Check(2, "", {"kind": "size"}), f, inputs(rows, closes())).held in (True, False)


# ---- loud but flat ------------------------------------------------------------------------------------------------------------------

def test_loud_but_flat_needs_a_company_event_three_kinds_and_a_still_price():
    rows = {"events": [{"t": "AAA", "kind": "filing", "at": at(S, 9), "id": "f"}],
            "blocks": [{"t": "AAA", "kind": "equity_block", "at": at(S, 11), "id": "b"}],
            "news": [{"t": "AAA", "at": at(S, 12), "n": 2}]}
    found = flat.detect(inputs(rows, flat_closes()))
    assert [f.subject for f in found] == ["AAA"] and found[0].numbers["kinds"] == ["equity_block", "filing", "news"]
    assert flat.detect(inputs(rows, closes(last=0.05))) == [], "it moved"
    assert flat.detect(inputs({**rows, "blocks": []}, flat_closes())) == [], "two kinds"
    assert flat.detect(inputs({**rows, "events": [], "news": rows["news"]}, flat_closes())) == [], "no company event"


def test_only_a_confirmed_company_share_passes_the_three_trading_patterns():
    big, trades = closes(last=0.12), {"trades": [TRADE], "news": feed_rows(), "events": []}
    move = {"news": feed_rows(), "events": [], "liquid": liquid("AAA")}
    loud = {"events": [{"t": "AAA", "kind": "filing", "at": at(S, 9), "id": "f"}], "blocks": [{"t": "AAA", "kind": "equity_block", "at": at(S, 11), "id": "b"}],
            "news": [{"t": "AAA", "at": at(S, 12), "n": 2}]}
    for kinds in ({}, {"AAA": "fund"}, {"AAA": "other"}, {"BBB": "stock"}):
        assert unexplained.detect(inputs(move, big, kinds=kinds)) == [], kinds
        assert flat.detect(inputs(loud, flat_closes(), kinds=kinds)) == [], kinds
        assert before_news.detect(inputs(trades, now=NOW, kinds=kinds)) == [], kinds
    assert all(p.PATTERN.needs_kinds and p.PATTERN.version == 2 for p in (unexplained, flat, before_news))


def test_loud_but_flat_states_what_all_stocks_did_over_the_same_sessions():
    c = closes(last=0.12, names=[f"N{i:03d}" for i in range(120)] + ["AAA"])
    v = flat.judge(Check(1, ""), Finding(subject="AAA", session=DAYS[-2], headline="x"), inputs({}, c))
    assert "100% of 121 stored stocks" in v.result and "half" not in v.result
    assert "unknown" in flat.judge(Check(1, ""), Finding(subject="AAA", session=DAYS[-2], headline="x"), inputs({}, closes(last=0.12))).result


def test_loud_but_flat_is_capped_at_five():
    assert flat.PATTERN.daily_cap == 5 and flat.PATTERN.version == 2


def test_loud_but_flat_is_judged_on_size_only():
    f = Finding(subject="AAA", session=DAYS[-2], headline="x")
    v = flat.judge(Check(1, ""), f, inputs({}, closes(last=0.12)))
    assert v.held is True and "times its usual" in v.result
    assert flat.judge(Check(5, ""), f, inputs({}, closes())) is None


# ---- activity before news --------------------------------------------------------------------------------------------------------

NOW = at(S, 15).astimezone(timezone.utc)
TRADE = {"t": "AAA", "kind": "options_flow", "at": at(S, 11), "id": "o", "usd": 600_000.0}


def test_activity_before_news_fires_only_when_the_two_days_before_were_silent():
    quiet = {"trades": [TRADE], "news": feed_rows(), "events": []}
    found = before_news.detect(inputs(quiet, now=NOW))
    assert [f.subject for f in found] == ["AAA"] and found[0].numbers["usd"] == 600_000.0
    told = {**quiet, "news": feed_rows(extra=[{"t": "AAA", "at": at(DAYS[-2], 15), "n": 1}])}
    assert before_news.detect(inputs(told, now=NOW)) == []
    assert before_news.detect(inputs({**quiet, "news": []}, now=NOW)) == []
    assert before_news.detect(inputs({**quiet, "trades": [{**TRADE, "t": "SPY"}]}, now=NOW)) == []


def test_activity_before_news_follow_up_compares_with_a_week_earlier():
    f = Finding(subject="AAA", session=S, headline="x", numbers={"at": at(S, 11).isoformat()})
    later = at(S, 14) + timedelta(hours=1)
    news = feed_rows(S, [{"t": "AAA", "at": later, "n": 1}], hour=13) + feed_rows(S - timedelta(days=7), hour=13)
    v = before_news.judge(Check(1, ""), f, inputs({"news": news, "events": []}, now=at(S, 11) + timedelta(days=2)))
    assert v.held is True and "week earlier: no" in v.result
    assert before_news.judge(Check(1, ""), f, inputs({"news": news, "events": []}, now=at(S, 12))) is None, "the 24 hours are not over"


# ---- a feed changes character ------------------------------------------------------------------------------------------------------

def _feeds(today_n=1000, today_high=20, platform=5000):
    day = date(2026, 12, 3)                                   # Thursday
    rows = []
    for back in range(1, 12):
        d = day - timedelta(days=back)
        rows += [{"type": "headline", "source": "s", "day": d, "n": 300, "high": 6}, {"type": "other", "source": "o", "day": d, "n": 5000, "high": 0}]
    rows += [{"type": "headline", "source": "s", "day": day, "n": today_n, "high": today_high}, {"type": "other", "source": "o", "day": day, "n": platform, "high": 0}]
    return day, rows


def test_a_feed_that_triples_is_found_and_a_quiet_platform_is_not_a_feed_fault():
    day, rows = _feeds()
    now = datetime(2026, 12, 4, 6, tzinfo=timezone.utc)
    found = feed.detect(inputs({"feeds": rows, "top": [{"type": "headline", "source": "s", "day": day, "t": "AAA", "n": 700}]}, now=now))
    assert [f.subject for f in found] == ["headline/s"] and "AAA (700)" in found[0].cause[0] and found[0].numbers["kinds"] == ["count_up"]
    assert feed.detect(inputs({"feeds": _feeds(today_n=310)[1], "top": []}, now=now)) == []
    assert feed.detect(inputs({"feeds": _feeds(today_n=90, platform=300)[1], "top": []}, now=now)) == [], "the host was off"
    shifted = feed.detect(inputs({"feeds": _feeds(today_n=300, today_high=90)[1], "top": []}, now=now))
    assert shifted[0].numbers["kinds"] == ["high_up"]


def test_a_feed_change_follow_up_says_whether_it_persisted():
    day, rows = _feeds()
    f = Finding(subject="headline/s", session=day - timedelta(days=1), headline="x", numbers={"kinds": ["count_up"]})
    now = datetime(2026, 12, 4, 6, tzinfo=timezone.utc)
    assert feed.judge(Check(1, ""), f, inputs({"feeds": rows}, now=now)).held is True
    assert feed.judge(Check(1, ""), f, inputs({"feeds": _feeds(today_n=300)[1]}, now=now)).held is False
    assert feed.judge(Check(1, ""), Finding(subject="headline/s", session=day, headline="x"), inputs({"feeds": rows}, now=now)) is None


# ---- stated chances ------------------------------------------------------------------------------------------------------------------

def _universe(jump_names):
    names = [f"N{i:03d}" for i in range(260)]
    c = closes(names=names)
    for n in names[:jump_names]:
        c[n][S] = c[n][DAYS[-2]] * 1.10
    return names, c


def _chances(names, p):
    return [{"type": "equity_block", "source": "s", "t": n, "day": d, "p": p} for n in names for d in (DAYS[-4], DAYS[-3], DAYS[-2])]


def test_a_chance_that_does_not_come_true_is_reported_with_any_stock_beside_it():
    names, c = _universe(jump_names=0)
    found = chance.detect(inputs({"chances": _chances(names, 0.30)}, c))
    assert found and found[0].subject == "equity_block/s" and found[0].numbers["happened"] == 0.0 and "Any of the same large stocks" in found[0].cause[0]
    assert chance.detect(inputs({"chances": _chances(names, 0.01)}, c)) == [], "the stated chance came true closely enough"
    assert chance.detect(inputs({"chances": _chances(names[:20], 0.30)}, c)) == [], "too few cases"


def test_stated_chance_speaks_once_a_week():
    assert S.weekday() == 4
    names, c = _universe(jump_names=0)
    midweek = {n: {d: v for d, v in series.items() if d <= DAYS[-3]} for n, series in c.items()}
    assert chance.detect(inputs({"chances": _chances(names, 0.30)}, midweek, now=at(DAYS[-3], 20))) == [], "the week is not over"
    assert ap.week_is_done(S, at(S, 20)) and not ap.week_is_done(DAYS[-3], at(DAYS[-2], 9))
    assert ap.week_is_done(DAYS[-2], at(S + timedelta(days=3), 9)), "a Friday with no session: reported once the next week starts"


def test_big_next_session_waits_for_the_next_close_and_the_follow_up_reads_newer_days():
    names, c = _universe(jump_names=260)
    assert ap.big_next_session("N000", DAYS[-2], c) is True and ap.big_next_session("N000", S, c) is None
    f = Finding(subject="equity_block/s", session=DAYS[-3], headline="x", numbers={"gap": -0.3})
    v = chance.judge(Check(5, ""), f, inputs({"chances": _chances(names, 0.30)}, c))
    assert v.held is False and "newer days" in v.result
    assert chance.judge(Check(5, ""), Finding(subject="equity_block/s", session=S, headline="x"), inputs({"chances": _chances(names, 0.3)}, c)) is None
