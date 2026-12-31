"""LONG_ANSWERS_KEPT: a sentence over its length is shortened, not the whole answer refused (31 Dec 2026)."""
from typing import Any, Dict, Type

import pytest
from pydantic import BaseModel, ValidationError

from shared.utils import activist_13d, alert_read, comment_letters, investigation, researcher, ripple, switches, thesis

LONG = "The Reporting Persons intend to seek representation on the Board and " * 12
CASES = [
    (activist_13d.Intent, {"quote": LONG, "activist": True}, "quote", 400),
    (comment_letters.Reading, {"quote": LONG}, "quote", 500),
    (alert_read.Read, {"what": LONG, "matters": LONG, "check": LONG, "facts": [1]}, "check", 240),
    (investigation.Claim, {"text": LONG}, "text", 400),
    (ripple.Proposal, {"quote": "q", "ticker": "A", "relation": "supplier", "effect": "hurt", "mechanism": LONG}, "mechanism", 300),
    (thesis.ThesisPoint, {"point": LONG}, "point", 240),
    (thesis.ThesisView, {"would_change_it": LONG}, "would_change_it", 300),
    (researcher.Idea, {"rationale": LONG, "op": "diff", "a": "x", "b": "y"}, "rationale", 300),
]


@pytest.mark.parametrize("model,answer,field,limit", CASES)
def test_a_long_sentence_keeps_the_answer(monkeypatch: pytest.MonkeyPatch, model: Type[BaseModel], answer: Dict[str, Any], field: str, limit: int) -> None:
    monkeypatch.delenv(switches.LONG_ANSWERS_KEPT, raising=False)
    with pytest.raises(ValidationError):
        model(**answer)
    monkeypatch.setenv(switches.LONG_ANSWERS_KEPT, "1")
    kept = getattr(model(**answer), field)
    assert limit - 40 < len(kept) <= limit and (field == "quote" or kept.endswith("\u2026"))
    assert f'"maxLength": {limit}' in __import__("json").dumps(model.model_json_schema())          # the model is still told the limit


def test_a_shortened_quote_still_stands_in_its_source(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(switches.LONG_ANSWERS_KEPT, "1")
    assert activist_13d.grounded(activist_13d.Intent(quote=LONG, activist=True), "Item 4. " + LONG)
    assert comment_letters.grounded(comment_letters.Reading(quote=LONG), "Dear staff. " + LONG)
    assert not activist_13d.grounded(activist_13d.Intent(quote=LONG, activist=True), "Shares were acquired for investment.")


def test_a_short_sentence_is_untouched(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(switches.LONG_ANSWERS_KEPT, "1")
    exact = "a" * 400
    assert activist_13d.Intent(quote=exact, activist=True).quote == exact
    assert len(activist_13d.Intent(quote="a" * 401, activist=True).quote) == 400
