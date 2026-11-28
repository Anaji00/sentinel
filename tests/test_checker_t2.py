"""The Checker's free layer and the T2 planted-error harness, on made-up filings only: the stored facts T2 will be judged on are not used here, so the rules
cannot be fitted to them (27 Nov 2026)."""
from datetime import date, timedelta

import pytest

from shared.utils import checker as ck
from shared.utils import planted_errors as pe

DAY = date(2026, 11, 20)
RAISED = "The company is raising its full-year revenue guidance to $2.5 billion from $2.4 billion."


def _fact(**kw):
    base = dict(fact_id="f1", ticker="ACME", cik="0000123", kind="guidance", direction="raised", values=[2.5e9, 2.4e9], quote=RAISED, published=DAY)
    return ck.Fact(**{**base, **kw})


def _source(text=f"Results were strong. {RAISED} We thank our staff.", cik="123"):
    return ck.Source(cik=cik, text=text)


def _step(fact, source=None, history=()):
    return ck.check(fact, source or _source(), history).failed_step


def test_a_true_fact_passes_with_spacing_case_and_invisible_characters_ignored():
    assert ck.check(_fact(), _source()).passed
    messy = _source(text=RAISED.upper().replace(" ", "  \n").replace("GUIDANCE", "GUID​ANCE"))
    assert ck.check(_fact(), messy).passed


def test_each_rule_catches_its_own_error_in_order():
    assert _step(_fact(quote="The company is cutting its full-year revenue guidance sharply.", values=[])) == "quote"
    assert _step(_fact(quote="guidance up", values=[])) == "quote"
    assert _step(_fact(cik="999")) == "company"
    assert _step(_fact(values=[2.7e9, 2.4e9])) == "numbers"
    assert _step(_fact(direction="lowered")) == "label"
    assert _step(_fact(direction="maintained")) == "label"
    assert _step(_fact(direction=None)) == "label"


def test_scale_words_are_read_in_code():
    assert ck.numbers_in("revenue of $2.5 billion, 1,250 stores, 40 million shares and 3.5% growth") == [2.5e9, 1250.0, 4e7, 3.5]
    assert _step(_fact(values=[2.5e6])) == "numbers" and _step(_fact(values=[2.5])) == "numbers"


def test_other_kinds_need_their_own_words_and_debt_is_not_an_equity_sale():
    def fact(kind, quote):
        return _fact(kind=kind, direction=None, values=[], quote=quote)

    ok = {"delisting": "Nasdaq notified the company it is not in compliance with the minimum bid price rule.",
          "non_reliance": "The 2025 financial statements should no longer be relied upon by investors.",
          "equity_offering": "The company sold 4,000,000 shares of common stock in a private placement."}
    for kind, quote in ok.items():
        assert ck.check(fact(kind, quote), _source(text=quote)).passed, kind
    debt = "The company issued $500 million of senior unsecured notes due 2031 in an offering."
    assert _step(fact("equity_offering", debt), _source(text=debt)) == "label"
    plain = "The board of directors appointed a new member to the audit committee."
    for kind in ok:
        assert _step(fact(kind, plain), _source(text=plain)) == "label", kind


def test_a_fact_already_stated_within_ninety_days_is_a_repeat():
    first = _fact(fact_id="f0", published=DAY - timedelta(days=30))
    assert _step(_fact(), history=[first]) == "repeat"
    assert ck.check(_fact(), _source(), [_fact(fact_id="f0", published=DAY - timedelta(days=ck.REPEAT_DAYS + 1))]).passed
    assert ck.check(_fact(), _source(), [_fact(fact_id="f0", cik="999", published=DAY)]).passed
    assert ck.check(_fact(), _source(), [_fact()]).passed          # itself


def _pool(n):
    words = ("alpha", "bravo", "carbon", "delta", "ember", "falcon", "granite", "harbor", "indigo", "juniper")
    out = []
    for i in range(n):
        unit = f"{words[i % 10]}{i} {words[(i // 10) % 10]}{i * 7}"
        quote = f"The {unit} segment is raising its full-year outlook to ${1000 + i} million for the year."
        out.append(pe.Example(fact=_fact(fact_id=f"f{i}", cik=str(5000 + i), ticker=f"T{i}", quote=quote, values=[(1000 + i) * 1e6]),
                              source=ck.Source(cik=str(5000 + i), text=f"Release. {quote} End.")))
    return out


def test_the_set_is_the_registered_size_repeatable_and_uses_no_fact_twice():
    cases = pe.build_cases(_pool(400), seed=7)
    kinds = [c.kind for c in cases]
    assert kinds.count("intact") == pe.INTACT and all(kinds.count(k) == pe.PER_KIND for k in pe.KINDS)
    assert len({c.fact.fact_id for c in cases}) == len(cases) == 400
    assert [c.model_dump() for c in pe.build_cases(_pool(400), seed=7)] == [c.model_dump() for c in cases]


def test_too_few_facts_stops_the_test_instead_of_shrinking_it():
    with pytest.raises(pe.NotEnoughFacts, match="short by"):
        pe.build_cases(_pool(300), seed=7)


def test_the_wired_checker_catches_every_plant_on_clean_made_up_facts():
    report = pe.score(pe.run(pe.build_cases(_pool(400), seed=11)))
    assert report["full_size"] and report["passed"], report
    assert report["intact"]["rejected"] == 0 and report["corrupted"]["rejected"] == 200


def test_the_registered_verdict():
    def results(caught_per_kind, false, missed_quote=0):
        out = [("intact", i < false) for i in range(pe.INTACT)]
        for kind in pe.KINDS:
            hit = pe.PER_KIND - missed_quote if kind == "quote_not_in_source" else caught_per_kind
            if kind == "number_altered":
                hit = pe.PER_KIND
            out += [(kind, i < hit) for i in range(pe.PER_KIND)]
        return out

    assert pe.score(results(32, 10))["passed"]
    assert not pe.score(results(32, 11))["passed"]                 # more than 5% of intact facts rejected
    assert not pe.score(results(20, 0))["passed"]                  # under 80% caught
    assert not pe.score(results(40, 0, missed_quote=1))["passed"]  # a fabricated quote got through
    assert not pe.score(results(40, 0)[:300])["passed"]            # not the registered size
    extra = pe.score(results(32, 0) + [("scale_changed", False)] * 40)
    assert extra["passed"] and extra["corrupted"]["n"] == 200 and extra["kinds"]["scale_changed"]["rejected"] == 0


def test_the_interval_matches_the_figures_in_the_plan():
    assert round(pe.wilson(160, 200)[0], 2) == 0.74 and round(pe.wilson(32, 40)[0], 2) == 0.65 and round(pe.wilson(10, 200)[1], 2) == 0.09
