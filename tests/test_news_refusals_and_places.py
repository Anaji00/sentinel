"""Two stress-harness defects of 18 Dec 2026 in the news enricher (tests/stress/round2_enrichment.py).

- "Acme Corp denied approval" scored +0.33, the same as "wins approval": a refusal was no word at all.
- "A look at what comes next for the US dollar" made a company called US when NEWS_PRIMARY_V2 was unset: P7 ran live but was off
  by default in the code."""
import asyncio

import pytest

from services.enrichment.enrichers import news as N


@pytest.mark.parametrize("won, refused", [
    ("Acme Corp wins approval as quarter ends", "Acme Corp denied approval as quarter ends"),
    ("Regulator approves Acme drug", "Regulator rejects Acme drug"),
    ("Acme wins approval", "Acme fails to win approval"),
    ("Board approves the merger", "Board refuses the merger"),
])
def test_a_refusal_reads_below_its_opposite(won, refused) -> None:
    assert N._sentiment(refused) < 0 < N._sentiment(won)


def test_not_refused_is_not_negative() -> None:
    assert N._sentiment("Court did not reject the deal") >= 0


@pytest.mark.skipif(N.nlp is None, reason="spaCy model not installed")
def test_a_place_is_a_country_by_default(monkeypatch) -> None:
    from tests.stress.round2_enrichment import Scorer, _raw

    monkeypatch.delenv("NEWS_PRIMARY_V2", raising=False)
    enr = N.NewsEnricher(Scorer(), None, None)
    e = asyncio.run(enr.enrich(_raw({"title": "A look at what comes next for the US dollar", "summary": "", "reliability": 0.9},
                                    source="bbc_world")))
    assert e.primary_entity.id == "US" and e.primary_entity.type.value == "country"
