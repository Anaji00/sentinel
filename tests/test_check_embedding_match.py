"""scripts/check_embedding_match.py: the text it rebuilds, the points it picks and what it concludes."""
from __future__ import annotations

import asyncio
from datetime import datetime
from types import SimpleNamespace

import numpy as np

from scripts import check_embedding_match as cem

CUTOFF = datetime.fromisoformat(cem.UPGRADED)
OLD = "2026-12-20T10:00:00+00:00"


def test_the_text_is_the_one_the_correlator_embeds() -> None:
    from services.correlation.soft_correlator import SoftCorrelator

    event = SimpleNamespace(headline="Port closed", region="Red Sea", primary_entity=SimpleNamespace(name="Maersk", flags=[]))
    payload = {"headline": "Port closed", "region": "Red Sea", "entity_name": "Maersk"}
    assert cem.stored_text(payload) == SoftCorrelator._describe(None, event)
    assert cem.stored_text({"headline": "x" * 160}) is None and cem.stored_text({}) is None      # cut when stored, or absent


def test_only_points_from_before_the_upgrade_are_sampled_and_nothing_is_written() -> None:
    def point(headline, at):
        return SimpleNamespace(payload={"headline": headline, "occurred_at": at}, vector=[1.0, 0.0])

    pages = {None: ([point("a", OLD), point("new", "2026-12-24T00:00:00+00:00"), point("a", OLD)], 1),
             1: ([point("b", OLD), point("undated", None), point("no zone", "2026-12-20T10:00:00")], None)}

    class ReadOnly:                                             # any other call on the client fails
        async def scroll(self, offset=None, **kw):
            return pages[offset]

    assert [t for t, _ in asyncio.run(cem.sample_points(ReadOnly(), "c", CUTOFF, 10))] == ["a", "b"]


def test_the_verdict_allows_odd_points_but_not_a_shift_of_all() -> None:
    assert cem.verdict([1.0] * 30 + [0.8] * 10)[0] == 0
    assert cem.verdict([0.99] * 40)[0] == 1
    assert cem.verdict([1.0] * 5)[0] == 2
    assert np.allclose(cem.cosines([[1, 0], [1, 1]], [[2, 0], [1, 0]]), [1.0, 0.5 ** 0.5])
