"""The alternative-data patterns (shared/patterns/alt_*): each fires on its case and stays quiet beside it. Times arrive as text, as stored rows can."""
import math
from datetime import date, datetime, timedelta, timezone

from shared.patterns import alt_category_revenue as cat
from shared.patterns import alt_strait_episodes as strait
from shared.patterns import alt_terminal_heat as heat
from shared.patterns import alt_two_sensors as sensors
from shared.patterns import alt_unexplained_attention as quiet
from shared.patterns.base import Inputs
from shared.utils import alt_episodes as ep

NOW = datetime(2026, 12, 5, 15, tzinfo=timezone.utc)
TODAY = NOW.date()


def _inputs(now=NOW, **rows):
    return Inputs(now=now, closes={}, rows=rows)


def _transits(name="Strait of Hormuz", drop_from=date(2026, 11, 12), level=2.0, last=date(2026, 11, 29)):
    days = [date(2025, 6, 1) + timedelta(days=i) for i in range((last - date(2025, 6, 1)).days + 1)]
    return [{"entity_id": "chokepoint6", "name": name, "obs_date": d.isoformat(), "n_total": level if d >= drop_from else 20.0} for d in days]


def _headline(text, day=TODAY, **extra):
    return {"id": f"e-{abs(hash((text, day)))}", "headline": text, "occurred_at": f"{day.isoformat()}T10:00:00+00:00", **extra}


def test_a_new_strait_episode_is_opened_with_its_headlines_and_two_looks():
    [f] = strait.detect(_inputs(transits=_transits(), headlines=[_headline("Tankers wait outside Hormuz", date(2026, 11, 20))]))
    assert f.subject == "Strait of Hormuz" and f.session >= date(2026, 11, 1) and "-" in f.headline
    assert "Tankers wait" in f.cause[0] and "too few" in f.cause[1] and [c.sessions for c in f.checks] == [15, 30]
    assert strait.judge(f.checks[0], f, _inputs(transits=_transits())).held is True
    assert strait.judge(f.checks[0], f, _inputs(transits=_transits(level=20.0))).held is False      # the history was rewritten


def test_an_old_episode_a_quiet_year_and_an_empty_waterway_are_not_news():
    assert strait.detect(_inputs(transits=_transits(drop_from=date(2026, 8, 1)), headlines=[])) == []
    assert strait.detect(_inputs(transits=_transits(level=19.0), headlines=[])) == []
    tiny = [{**r, "n_total": r["n_total"] / 10} for r in _transits()]
    assert strait.detect(_inputs(transits=tiny, headlines=[])) == []


def test_an_episode_closes_when_the_change_shrinks():
    days = {date(2025, 1, 1) + timedelta(days=i): 20.0 for i in range(700)}
    for d in days:
        if date(2026, 3, 1) <= d < date(2026, 6, 1):
            days[d] = 5.0
    [one] = ep.episodes(days)
    assert all(v is None and ep.change_pct(days, d) is None or abs(v - ep.change_pct(days, d)) < 1e-9 for d, v in ep.changes(days).items())
    assert one.closed is not None and one.pct < -ep.OPEN_PCT + 1 and 60 < one.days(max(days)) < 150


def _counts(recent, usual=40.0, site="iranian_territorial"):
    out = []
    for back in range(1, 36):
        out.append({"site": site, "day": (TODAY - timedelta(days=back)).isoformat(), "value": recent if back <= 7 else usual, "n": 30})
    return out


def test_two_sensors_speak_only_when_our_count_moves_apart():
    [f] = sensors.detect(_inputs(transits=_transits(), counts=_counts(100.0)))
    assert "2.5x" in f.headline and "fewer transits while more ships go dark" in f.cause[0] and "210 observations" in f.cause[1]
    assert sensors.judge(f.checks[0], f, _inputs(counts=_counts(100.0))).held is True
    assert sensors.judge(f.checks[0], f, _inputs(counts=_counts(41.0))).held is False
    assert sensors.detect(_inputs(transits=_transits(), counts=_counts(45.0))) == []
    assert sensors.detect(_inputs(transits=_transits(level=20.0), counts=_counts(100.0))) == []     # no open episode
    assert sensors.detect(_inputs(transits=_transits(), counts=_counts(8.0, usual=2.0))) == []      # too few to compare


def test_hormuz_is_left_out_once_the_emirates_harbours_are_not_called_iranian(monkeypatch):
    monkeypatch.setenv("TERRITORY_OUTLINES", "1")
    assert sensors.detect(_inputs(transits=_transits(), counts=_counts(5.0))) == [], "the count falls because the label was put right"


def _attention(times, ticker="HOOD", article="Robinhood_(company)"):
    return [{"ticker": ticker, "day": "2026-12-04", "value": math.log(times), "article": article}]


def test_attention_with_nothing_behind_it_is_recorded_and_looked_at_again():
    other = _headline("Oil rises", named_entities=["Oil"], primary_entity_id="OIL")
    [f] = quiet.detect(_inputs(attention=_attention(6.4), headlines=[other], filings=[]))
    assert f.subject == "HOOD" and f.session == date(2026, 12, 2) and f.numbers["name"] == "Robinhood"
    later = datetime(2026, 12, 11, 22, tzinfo=timezone.utc)
    assert quiet.judge(f.checks[0], f, _inputs(later, headlines=[other], filings=[])).held is False
    filed = {"ticker": "HOOD", "headline": "SEC Filing: Robinhood (HOOD) filed Form 8-K", "occurred_at": "2026-12-08T12:00:00+00:00"}
    assert quiet.judge(f.checks[0], f, _inputs(later, headlines=[other], filings=[filed])).held is True


def test_explained_or_modest_attention_stays_quiet():
    said = _headline("Robinhood outage angers traders")
    assert quiet.detect(_inputs(attention=_attention(6.4), headlines=[said], filings=[])) == []
    filed = {"ticker": "HOOD", "headline": "8-K", "occurred_at": "2026-12-03T12:00:00+00:00"}
    assert quiet.detect(_inputs(attention=_attention(6.4), headlines=[_headline("x")], filings=[filed])) == []
    assert quiet.detect(_inputs(attention=_attention(2.0), headlines=[_headline("x")], filings=[])) == []
    assert quiet.detect(_inputs(attention=_attention(6.4), headlines=[], filings=[])) == []          # a stopped news feed
    fort = _headline("Fort Hood shooter faces execution", named_entities=["Hood"], primary_entity_id="HOOD")
    assert quiet.mentions("HOOD", "Robinhood", [fort]) == [] and quiet.mentions("HOOD", "Robinhood", [_headline("Why HOOD fell")])
    # 5 Dec 2026: the cashtag's word boundary had been written as a backspace byte, so "$F" matched nothing.
    assert quiet.mentions("F", "Ford Motor", [_headline("Traders pile into $F today")]) and not quiet.mentions("F", "Ford Motor", [_headline("a $FX move")])
    assert quiet.company_name("Macy's,_Inc.") == "Macy's" and quiet.company_name("Take-Two_Interactive") == "Take-Two Interactive"


def _heat(peak, days=60):
    start = date(2026, 12, 1)
    rows = [{"area": "Ras Tanura", "day": (start - timedelta(days=i)).isoformat(), "detections": 0} for i in range(1, days)]
    return rows + [{"area": "Ras Tanura", "day": (start + timedelta(days=i)).isoformat(), "detections": peak if i == 2 else 0} for i in range(6)]


def test_a_reported_strike_is_checked_against_heat_and_silence_refutes_nothing():
    [f] = heat.detect(_inputs(headlines=[_headline("Saudi Arabia downs drones over Ras Tanura", date(2026, 12, 3))]))
    assert f.subject == "Ras Tanura" and f.numbers["reported"] == "2026-12-03"
    assert heat.judge(f.checks[0], f, _inputs(heat=_heat(9))).held is True
    silent = heat.judge(f.checks[0], f, _inputs(heat=_heat(0)))
    assert silent.held is None and "refutes nothing" in silent.result
    assert "needs 40" in heat.judge(f.checks[0], f, _inputs(heat=_heat(9, days=5))).result
    assert heat.judge(f.checks[0], f, _inputs(heat=_heat(9)[:30])) is None                           # the days are not in yet


def test_a_terminal_in_ordinary_news_stays_quiet():
    assert heat.detect(_inputs(headlines=[_headline("Fujairah fuel oil stocks edge up 1% in November", date(2026, 12, 4))])) == []
    assert heat.detect(_inputs(headlines=[_headline("Drones hit Ras Tanura", date(2026, 11, 20))])) == []


def _release(naics, sales, label):
    return {"release_period": "2026-10-01", "naics": naics, "label": label, "period": "2026-10-01", "sales": sales, "sales_year_ago": 100.0,
            "published_at": "2026-12-01"}


def _quarter(ticker, growth, end, filed, sic=5600):
    base = {"ticker": ticker, "sic": sic, "filed": filed.isoformat(), "accn": f"{ticker}-{end}"}
    return [{**base, "period_end": d.isoformat(), "value": v} for d, v in ((end, 100.0 * (1 + growth)), (end - timedelta(days=364), 100.0))]


def test_a_category_far_from_the_total_names_its_companies_and_is_scored_on_their_revenue():
    releases = [_release("TOTAL", 105.0, "Total"), _release("448", 112.0, "Clothing stores")]
    old = [r for t in ("AAA", "BBB", "CCC") for r in _quarter(t, 0.02, date(2026, 7, 31), date(2026, 9, 1))]
    [f] = cat.detect(_inputs(releases=releases, revenue=old))
    assert cat.category_name("999", "Odd stores ………..…:") == "Odd stores" and f.headline.startswith("Clothing and accessories stores:")
    assert "+7.0 points" in f.headline and f.numbers["companies"] == ["AAA", "BBB", "CCC"]
    assert cat.judge(f.checks[0], f, _inputs(revenue=old)) is None                                    # nothing newer filed yet
    new = [r for t, g in (("AAA", 0.12), ("BBB", 0.09), ("CCC", 0.01)) for r in _quarter(t, g, date(2026, 10, 31), date(2027, 1, 5))]
    got = cat.judge(f.checks[0], f, _inputs(revenue=old + new))
    assert got.held is True and got.result.startswith("2 of 3")


def test_a_category_near_the_total_or_with_few_companies_stays_quiet():
    rows = [r for t in ("AAA", "BBB", "CCC") for r in _quarter(t, 0.02, date(2026, 7, 31), date(2026, 9, 1))]
    assert cat.detect(_inputs(releases=[_release("TOTAL", 105.0, "Total"), _release("448", 106.0, "Clothing stores")], revenue=rows)) == []
    assert cat.detect(_inputs(releases=[_release("TOTAL", 105.0, "Total"), _release("448", 112.0, "Clothing stores")], revenue=rows[:4])) == []
