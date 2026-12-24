"""
tests/test_scenario_short_tickers_and_units.py

Two checks on a finished draft (24 Dec 2026). One threw away every scenario about a company with a one or two letter ticker, after the
model had been paid for it. The other accepts about a quarter of made-up figures; its stricter reading is counted here and decides nothing.
"""
from types import SimpleNamespace

import pytest

from services.reasoning import scenario_generator as sg
from shared.utils import fact_check as fc


def _cluster(ids, names=()):
    return SimpleNamespace(entity_ids=list(ids), entity_names=list(names), primary_entity_id=ids[0], primary_entity_name=None)


def _output(entity):
    sig = SimpleNamespace(entity=entity, observable="recall widens")
    return SimpleNamespace(hypotheses=[SimpleNamespace(watch_signals=[sig], deny_signals=[])])


@pytest.mark.parametrize("ticker", ["F", "T", "GM", "BA"])
def test_a_signal_about_a_short_ticker_is_kept(ticker):
    known = sg._known_entity_tokens(_cluster([ticker]), [{"primary_entity_id": ticker}])
    assert sg._prune_unresolvable_signals(_output(ticker), known) == 0


def test_a_short_ticker_does_not_vouch_for_a_word_that_contains_it():
    known = sg._known_entity_tokens(_cluster(["AS"]), [])
    assert sg._prune_unresolvable_signals(_output("Atlas"), known) == 1


@pytest.mark.parametrize("headline, ids, names, ok", [
    ("F: recall costs rise", ["F"], [], True),
    ("Ford Motor Recall Widens", ["F"], [], True),
    ("Ford Recall Widens", ["F"], ["Ford Motor Co"], True),
    ("General Motors Halts Output", ["GM"], [], True),
    ("Shift Linked to President Trump", ["F"], [], False),       # "f" is in "shift"
    ("Sector volatility rises", ["F"], [], True),                # names no one, which is not naming the wrong one
])
def test_the_subject_check_reads_short_tickers_as_words(headline, ids, names, ok):
    assert sg._subject_is_in_evidence(SimpleNamespace(headline=headline), _cluster(ids, names)) is ok


@pytest.mark.parametrize("claim, source, ok", [
    ("a $4.2M sweep", "premium $4,217,000", True),
    ("a $4.2 million sweep", "premium 4217000", True),
    ("a $4,200,000 sweep", "premium $4,217,000", True),
    ("a $4.5M sweep", "premium $4,217,000", False),
    ("up 3.1%", "usual_daily_move: 0.031", True),
    ("up 3%", "rose 3.1%", True),
    ("up 27.4%", "rose 27%", False),                             # more precise than its source
    ("up 27%", "closed at $27.00", False),
    ("3.1x volume", "volume 3.1 times its average", True),
    ("3.1x volume", "rose 3.1%", False),
])
def test_a_figure_is_read_with_its_unit_and_precision(claim, source, ok):
    checked, wrong = fc.check_units(claim, source)
    assert checked == 1 and (not wrong) is ok


def test_small_counts_years_and_minutes_are_not_claims_of_size():
    assert fc.check_units("3 alerts in 2026", "")[0] == 0
    assert fc.figures("within 5m")[0].value == 5


def test_one_invented_figure_is_reported_where_the_loose_check_passes():
    text, source = "Short interest stands at 27.4% of the float.", "volume 3.1x, premium $4.2M"
    assert fc.check(text, source).ok and fc.check_units(text, source) == (1, ["27.4%"])
