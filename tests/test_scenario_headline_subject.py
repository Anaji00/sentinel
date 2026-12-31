"""The company a scenario headline is put under (output check of 31 Dec 2026)."""
from services.reasoning import scenario_generator as sg
from shared.utils import scenario_sources as src


def test_another_companys_news_is_not_put_under_a_ticker_from_the_body():
    text = "Tesla prediction market surge coincides with mixed trading, sparking sector rally"
    assert sg._ground_headline(text, ["tsla-above-375-week-january-1-2027", "RBRK", "S"], "RBRK and S rose with it.") == text


def test_a_headline_that_names_nobody_still_gets_its_subject():
    assert sg._ground_headline("Unusual options flow ahead of a filing", ["RBRK"], "RBRK calls were bought.").startswith("RBRK: ")


def test_sources_about_several_subjects_are_marked():
    assert {src.SCOUT_RULE_ID, src.SUPPLY_RULE_ID, src.PEERS_RULE_ID, src.FOLLOWUP_RULE_ID} == src.SEVERAL_SUBJECTS
    assert src.BOARD_RULE_ID not in src.SEVERAL_SUBJECTS and src.CONVERGENCE_RULE_ID not in src.SEVERAL_SUBJECTS
