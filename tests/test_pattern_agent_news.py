"""The agent suite's four patterns: each fires on its case and stays quiet otherwise (5 December 2026)."""
import math
from datetime import datetime, timedelta, timezone
from pathlib import Path

from shared.patterns import agent_company_filing as filing
from shared.patterns import agent_disputed as disputed
from shared.patterns import agent_laggard as laggard
from shared.patterns import agent_old_story as old
from shared.patterns import discover
from shared.patterns.base import Check, Finding, Inputs
from shared.utils import themes as th

NOW = datetime(2026, 12, 4, 23, 0, tzinfo=timezone.utc)
DAY = NOW.date()


def _ranked(*tickers):
    return [{"ticker": t} for t in tickers]


def _row(days_ago, text, entity, tags=(), source="wire", hour=12):
    at = datetime(2026, 12, 4, hour, 0, tzinfo=timezone.utc) - timedelta(days=days_ago)
    return {"headline": text, "entity": entity, "tags": list(tags), "score": 0.5, "source": source, "occurred_at": at.isoformat()}


def _background(days=20):
    return [_row(k, f"Coca-Cola opens plant number {k * 100 + j}", "KO", ["exposes:KO"]) for k in range(1, days) for j in range(8)]


def _closes(tickers, loud=(), quiet=(), sessions=70):
    days, d = [], DAY
    while len(days) < sessions:
        if d.weekday() < 5:
            days.append(d)
        d -= timedelta(days=1)
    days = days[::-1]
    out = {th.BENCH: {d: 100.0 for d in days}}
    for k, t in enumerate(tickers):
        price, series = 100.0, {}
        for i, d in enumerate(days):
            move = 0.01 * math.sin(i) + 0.0005 * k * math.cos(3 * i)
            if i == len(days) - 1:
                move = 0.08 if t in loud else 0.0005 if t in quiet else move
            price *= 1 + move
            series[d] = price
        out[t] = series
    return out


def test_every_agent_pattern_is_discovered_and_the_laggard_is_registered():
    found, wrong = discover()
    assert not wrong
    mine = {p.id: p for p in found if p.id.startswith("agent_")}
    assert set(mine) == {"agent_old_story", "agent_disputed", "agent_company_filing", "agent_laggard"}
    assert (Path(__file__).resolve().parents[1] / mine["agent_laggard"].registration).is_file()
    assert all(p.claim in ("size", "context") for p in mine.values())


def _burst(text="Zorbcorp trails its revenue target in report {}", days_ago=0, n=12):
    return [_row(days_ago, text.format(i), "ZORBCORP") for i in range(n)]


def test_old_story_fires_when_the_burst_retells_and_not_when_it_is_new():
    before = [_row(5, "Zorbcorp trails its revenue target in report 0", "ZORBCORP")]
    inputs = Inputs(now=NOW, closes=_closes(["KO"]), rows={"headlines": _background() + before + _burst(), "ranked": _ranked("KO")})
    (found,) = old.detect(inputs)
    assert found.subject == "ZORBCORP" and found.numbers["share"] == 1.0 and found.checks == [] and "Said before" in found.cause[0]
    fresh = [_row(5, "Zorbcorp hires a new chief gardener", "ZORBCORP")]
    assert old.detect(Inputs(now=NOW, closes=_closes(["KO"]), rows={"headlines": _background() + fresh + _burst(), "ranked": _ranked("KO")})) == []


def test_disputed_needs_two_sources_and_later_counts_the_headlines():
    base = _burst(n=10)
    denial = [_row(0, "Zorbcorp denies the revenue report", "ZORBCORP", source="a"), _row(0, "Zorbcorp disputes claims in report", "ZORBCORP", source="b")]
    (found,) = disputed.detect(Inputs(now=NOW, closes={}, rows={"headlines": base + denial}))
    assert found.numbers == {"headlines": 12, "sources": 2}
    assert disputed.detect(Inputs(now=NOW, closes={}, rows={"headlines": base + denial[:1]})) == []
    later = Inputs(now=NOW + timedelta(days=3), closes={}, rows={"headlines": base + denial + [_row(-1, "Zorbcorp update", "ZORBCORP")]})
    verdict = disputed.judge(found.checks[0], found, later)
    assert verdict.held is True and "12 in the day" in verdict.result
    assert disputed.judge(found.checks[0], found, Inputs(now=NOW, closes={}, rows={"headlines": base})) is None


def test_company_filing_fires_only_on_an_8k_after_the_burst():
    heads = _background() + [_row(3, f"ORCL trails its revenue target in report {i}", "ORCL", ["exposes:ORCL"]) for i in range(12)]
    f = {"id": "e1", "t": "ORCL", "summary": "Material 8-K Event for ORCL: 2.02: Results", "occurred_at": (NOW - timedelta(days=1)).isoformat()}
    inputs = Inputs(now=NOW, closes=_closes(["KO", "ORCL"]), rows={"headlines": heads, "filings": [f], "ranked": _ranked("KO", "ORCL")})
    (found,) = filing.detect(inputs)
    assert found.subject == "ORCL" and found.session == DAY - timedelta(days=1) and found.evidence_ids == ["e1"] and len(found.checks) == 2
    early = {**f, "occurred_at": (NOW - timedelta(days=4)).isoformat()}
    assert filing.detect(Inputs(now=NOW, closes=_closes(["KO", "ORCL"]), rows={"headlines": heads, "filings": [early], "ranked": _ranked("KO", "ORCL")})) == []


def test_laggard_names_the_stock_that_did_not_move_and_stays_quiet_when_all_did():
    names = ["ORCL", "MSFT", "AMDX", "NVDA", "AVGO", "LAGG"]      # no bystander: every made-up path moves together
    heads = _background(30) + [_row(k, f"OpenAI cloud agreement {k}", "OPENAI", ["orcl", "msft", "amdx"]) for k in range(1, 20)]
    heads += [_row(0, f"OpenAI trails revenue target, report {i}", "OPENAI") for i in range(14)]
    moved = ("ORCL", "MSFT", "AMDX", "NVDA", "AVGO")

    def run(quiet, loud):
        closes = _closes(names, loud=loud, quiet=quiet)
        return laggard.detect(Inputs(now=NOW, closes=closes, rows={"headlines": heads, "customers": [], "ranked": _ranked(*names)}))

    found = run(("LAGG",), moved)
    assert [f.subject for f in found] == ["LAGG"] and found[0].numbers["anchor"] == "OPENAI" and found[0].numbers["others_size"] > laggard.LOUD
    assert run((), moved + ("LAGG",)) == []
    assert run(tuple(names), ()) == []


def test_size_judging_waits_for_the_sessions():
    finding = Finding(subject="MU", session=DAY, headline="x", stocks=["MU"], checks=[Check(1, "w")])
    assert filing.judge(finding.checks[0], finding, Inputs(now=NOW, closes=_closes(["MU"]), rows={})) is None
    earlier = Finding(subject="MU", session=DAY - timedelta(days=7), headline="x", stocks=["MU"])
    assert filing.judge(Check(1, "w"), earlier, Inputs(now=NOW, closes=_closes(["MU"]), rows={})) is not None
    assert old.judge(Check(1, "w"), Finding(subject="Z", session=DAY, headline="x"), Inputs(now=NOW, closes={}, rows={})) is None


def test_without_a_ranking_nothing_counts_as_a_stock():
    inputs = Inputs(now=NOW, closes=_closes(["SOXX"]), rows={"headlines": []})
    from shared.utils import agent_patterns as ap

    assert ap.stocks_of(inputs) == set()
    assert ap.stocks_of(Inputs(now=NOW, closes={}, rows={"ranked": _ranked("mu", "SPY")})) == {"MU"}
