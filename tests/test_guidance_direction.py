"""GUIDANCE_DIRECTION_FIXED: a pattern may only settle guidance that is itself what was raised, cut or kept (31 Dec 2026)."""
import pytest

from shared.utils import filing_extract as fx
from shared.utils import switches

MISREAD = [
    ("We are not raising our guidance.", "raised"),
    ("Operating costs were reduced by 3%, consistent with our prior outlook.", "lowered"),
    ("The company maintained strong margins and will provide guidance next quarter.", "maintained"),
    ("We don\u2019t expect to increase our outlook until the second half.", None),
    ("Analysts raised their guidance estimates after the call.", "raised"),
    ("We lowered our capex forecast.", "lowered"),
    ("Sales increased and beat our guidance.", "raised"),
]
PLAIN = [
    ("Sales grew. The Company raises full-year guidance on demand.", "raised"),
    ("We reaffirm our 2026 outlook.", "maintained"),
    ("Acme raised its fiscal year 2026 revenue and adjusted EPS guidance to $3.10.", "raised"),
    ("The company is lowering its full-year 2026 adjusted EBITDA outlook.", "lowered"),
    ("Acme reiterates its previous guidance for the fourth quarter.", "maintained"),
    ("We raised the low end of our revenue guidance range.", "raised"),
]


@pytest.mark.parametrize("text,before", MISREAD)
def test_a_sentence_that_is_not_plain_goes_to_the_model(monkeypatch: pytest.MonkeyPatch, text: str, before: str) -> None:
    monkeypatch.delenv(switches.GUIDANCE_DIRECTION_FIXED, raising=False)
    assert (fx.clear_direction(text) or (None,))[0] == before          # off: as it was
    monkeypatch.setenv(switches.GUIDANCE_DIRECTION_FIXED, "1")
    assert fx.clear_direction(text) is None


@pytest.mark.parametrize("text,direction", PLAIN)
def test_plain_guidance_still_needs_no_model(monkeypatch: pytest.MonkeyPatch, text: str, direction: str) -> None:
    monkeypatch.setenv(switches.GUIDANCE_DIRECTION_FIXED, "1")
    assert fx.clear_direction(text)[0] == direction


def test_a_mixed_release_goes_to_the_model(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(switches.GUIDANCE_DIRECTION_FIXED, "1")
    assert fx.clear_direction("We raised our outlook. We lowered our capex forecast.") is None
    assert fx.clear_direction("We raised our revenue guidance. We lowered our EPS guidance.") is None
