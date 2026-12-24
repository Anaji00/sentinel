"""shared/utils/named_catalysts.py and the 17 Dec 2026 crisis-gap rules (N5): narrow headline kinds, the block-size tag, the 5-8%
band, and pass marks written before the rules (reports/Crisis gap rules pre-registration - 17 Dec.md)."""
import pathlib

import pytest

from shared.models.correlation_rules import TEMPORAL_JOIN_MAX_MINUTES
from shared.utils import named_catalysts as nc, trial_register

ROOT = pathlib.Path(__file__).resolve().parents[1]


@pytest.mark.parametrize("title,kinds", [
    ("Morgan Stanley downgrades Tesla to underweight", ["catalyst:rating"]),
    ("Tesla downgraded by Goldman on demand worries", ["catalyst:rating"]),
    ("Moody's downgrades Boeing to Baa3", ["catalyst:rating"]),
    ("Elliott builds $4 billion stake in PepsiCo", ["catalyst:stake"]),
    ("Activist investor pushes Disney for board seats", ["catalyst:stake"]),
    ("Boeing machinists vote to strike, halting 737 production", ["catalyst:strike"]),
    ("UAW workers go on strike at three plants", ["catalyst:strike"]),
    # Collisions the tags must not take.
    ("Ford upgrades its software platform", []),
    # "to a" is an article, not grade A (code review, 17 Dec 2026); a grade in capitals still reads.
    ("Apple upgrades its software to a new version", []),
    ("Ford upgrades F-150 lineup to a hybrid", []),
    ("S&P upgrades Italy to A-", ["catalyst:rating"]),
    ("Netflix upgrade to premium plans lifts revenue", []),
    ("Analysts lift price target on gold to $5,000", []),
    ("Israel launches air strike on Gaza", []),
    ("Call buyers pile into $200 strike", []),
    ("Fed official warns on strike risk", []),
    ("Merck agrees to buy Verona Pharma for $10 billion", []),
])
def test_kinds(title: str, kinds: list) -> None:
    assert nc.tags(title) == kinds


def _rules() -> dict:
    from services.correlation.main import RULE_DEFINITION_VERSION, SHIPPED_RULES
    assert RULE_DEFINITION_VERSION >= 13
    return {r["rule_id"]: r for r in SHIPPED_RULES}


def test_rules_are_trials_the_analyst_skips() -> None:
    rules = _rules()
    for rid in ("rule_trial_block_then_fall", "rule_trial_story_then_move", "rule_trial_release_then_market_day"):
        r = rules[rid]
        assert r["trial"] and r["ungraded"] and r["alert_tier"] == "WATCH" and rid in trial_register.BY_RULE, rid


def test_story_rule_is_a_band_below_the_8pct_rules() -> None:
    r = _rules()["rule_trial_story_then_move"]
    assert r["conditions"]["min_abs_move_pct"] == 5.0 and r["conditions"]["max_abs_move_pct"] == 8.0
    assert set(r["correlations"][0]["tags"]) == set(nc.TAGS) and r["correlations"][0]["exclude_tags"] == ["move_recap"]


def test_release_rule_joins_on_a_tight_directed_window() -> None:
    clause = _rules()["rule_trial_release_then_market_day"]["correlations"][0]
    assert clause["precedes_trigger"] and clause["within_minutes"] <= TEMPORAL_JOIN_MAX_MINUTES


def test_block_rule_needs_a_fall_and_the_size_tag() -> None:
    r = _rules()["rule_trial_block_then_fall"]
    assert r["conditions"]["move_down"] and r["correlations"][0]["tags"] == ["block_250m"]
    src = (ROOT / "services/enrichment/enrichers/tradfi.py").read_text(encoding="utf-8")
    assert "LARGE_BLOCK_USD = 250_000_000.0" in src and 'LARGE_BLOCK_TAG = "block_250m"' in src


def test_news_enricher_tags_the_title() -> None:
    assert "named_catalysts.tags(title)" in (ROOT / "services/enrichment/enrichers/news.py").read_text(encoding="utf-8")


def test_pass_marks_were_written_down() -> None:
    text = (ROOT / "reports/Crisis gap rules pre-registration - 17 Dec.md").read_text(encoding="utf-8")
    for rid in ("rule_trial_block_then_fall", "rule_trial_story_then_move", "rule_trial_release_then_market_day"):
        assert rid in text
