"""29 Nov 2026: a few graph links store their update time as a Neo4j DateTime. `value > 1e11` raised on it, and the whole answer was dropped: the
links list showed 202 for NVDA and opening it showed none; the reasoning context lost its relationships the same way."""
import math
from datetime import datetime, timezone
from pathlib import Path

from shared.utils.graph_lookup import edge_epoch_seconds

WHEN = datetime(2026, 11, 20, 12, 0, tzinfo=timezone.utc)


class _GraphDateTime:                      # what the Neo4j driver returns
    def to_native(self):
        return WHEN


def test_every_stored_form_reads_as_epoch_seconds():
    s = WHEN.timestamp()
    for value in (s, int(s), int(s * 1000), WHEN, WHEN.replace(tzinfo=None), _GraphDateTime(), "2026-11-20T12:00:00Z"):
        assert edge_epoch_seconds(value) == s, value


def test_missing_or_unreadable_is_zero_not_an_error():
    for value in (None, 0, -5, "", "yesterday", True, math.nan, math.inf, object()):
        assert edge_epoch_seconds(value) == 0.0, value


def test_both_readers_use_the_helper():
    for path in ("services/api_gateway/routes/graph.py", "services/reasoning/context_builder.py"):
        src = Path(path).read_text(encoding="utf-8")
        assert 'edge_epoch_seconds(r.get("last_updated"))' in src and "raw_updated" not in src, path
