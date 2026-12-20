"""Peer tags on stock moves and the peer link the contagion rule reads (17 Dec 2026; shared/utils/peer_links.py,
services/enrichment/main.py add_peer_tags; reports/Horizon crisis replays pre-registration - 17 Dec.md)."""
from __future__ import annotations

import asyncio
import json
from datetime import datetime, timezone

from shared.models.events import Entity, EntityType, EventType, FinancialData, NormalizedEvent
from shared.utils import peer_links as P


def test_parse_reads_the_stored_list_and_tells_missing_from_empty() -> None:
    assert P.parse(json.dumps(["pnfp", " WTFC ", "", 3])) == ["PNFP", "WTFC"]
    assert P.parse(json.dumps([]).encode()) == []
    assert P.parse(None) is None
    assert P.parse("not json") is None
    assert P.parse(json.dumps({"a": 1})) is None


def test_tags_skip_the_stock_itself_and_repeats_and_stop_at_ten() -> None:
    assert P.tags("zion", ["ZION", "WAL", "wal", "PNFP"]) == ["peer:WAL", "peer:PNFP"]
    assert len(P.tags("X", [f"T{i}" for i in range(30)])) == P.MAX_TAGS
    assert P.tags("X", []) == []


def test_a_link_runs_either_way_and_never_to_the_same_stock() -> None:
    frc_tags = ["tradfi", "frc", "peer:SIVB", "peer:WAL"]
    assert P.linked("FRC", frc_tags, {"entity_id": "SIVB", "tags": []})
    # SVB's list may stop before First Republic's: the hit's own list counts too.
    assert P.linked("PACW", ["peer:ZION"], {"entity_id": "FRC", "tags": ["peer:PACW"]})
    assert not P.linked("FRC", frc_tags, {"entity_id": "FRC", "tags": ["peer:FRC"]})
    assert not P.linked("FRC", frc_tags, {"entity_id": "TGT", "tags": ["peer:WMT"]})
    assert not P.linked("UNKNOWN", ["peer:TGT"], {"entity_id": "TGT", "tags": []})
    assert not P.linked("FRC", None, {"entity_id": None, "tags": None})


def test_query_tags_select_both_directions() -> None:
    # Its own peers by their ticker tag, and any stock listing it by `peer:<it>`.
    assert P.query_tags("frc", ["peer:WAL", "peer:SIVB", "peer:FRC"]) == ["peer:FRC", "sivb", "wal"]
    assert P.query_tags(None, ["peer:WAL"]) == ["wal"]


def test_only_single_stock_moves_want_tags() -> None:
    assert P.wants_tags("market_anomaly", "equity", -9.0, "FRC")
    assert not P.wants_tags("market_anomaly", "crypto", -9.0, "BTCUSDT")
    assert not P.wants_tags("market_anomaly", "equity", None, "FRC")
    assert not P.wants_tags("headline", "equity", -9.0, "FRC")
    assert not P.wants_tags("market_anomaly", "equity", -9.0, "")


# ── The enricher ────────────────────────────────────────────────────────────────────────────────────────────────────────

def _move(ticker: str, pct: float, instrument: str = "equity") -> NormalizedEvent:
    return NormalizedEvent(type=EventType.MARKET_ANOMALY, source="alpaca_day_move", occurred_at=datetime.now(timezone.utc),
                           primary_entity=Entity(id=ticker, type=EntityType.INSTRUMENT, name=ticker), tags=["tradfi", ticker.lower()],
                           financial_data=FinancialData(ticker=ticker, instrument_type=instrument, change_pct_bar=pct))


class _Raw:
    def __init__(self, store: dict, fail: bool = False) -> None:
        self.store, self.fail, self.calls = store, fail, []

    async def mget(self, keys):
        self.calls.append(list(keys))
        if self.fail:
            raise ConnectionError("redis down")
        return [self.store.get(k) for k in keys]


def _redis(raw: _Raw):
    return type("R", (), {"raw": raw})()


def test_moves_get_their_stored_peers_in_one_read_per_batch(monkeypatch) -> None:
    import services.enrichment.main as em
    monkeypatch.setattr(em, "_peer_cache", {})
    monkeypatch.setattr(em, "PEER_TAGS", True)
    raw = _Raw({"sentinel:peers:FRC": json.dumps(["SIVB", "WAL"]), "sentinel:peers:WAL": json.dumps(["ZION"])})
    frc, wal, other, btc = _move("FRC", -17.0), _move("WAL", -12.0), _move("TGT", -9.0), _move("BTCUSDT", -8.0, "crypto")
    asyncio.run(em.add_peer_tags([frc, wal, other, btc], _redis(raw)))
    assert [t for t in frc.tags if t.startswith("peer:")] == ["peer:SIVB", "peer:WAL"]
    assert [t for t in wal.tags if t.startswith("peer:")] == ["peer:ZION"]
    assert not [t for t in other.tags if t.startswith("peer:")]          # no stored list: no tags, not an error
    assert not [t for t in btc.tags if t.startswith("peer:")]            # a coin is not a stock
    assert raw.calls == [["sentinel:peers:FRC", "sentinel:peers:TGT", "sentinel:peers:WAL"]]
    # Read again inside six hours: from the cache, no second read, and no duplicate tags on an event seen twice.
    asyncio.run(em.add_peer_tags([frc], _redis(raw)))
    assert len(raw.calls) == 1 and frc.tags.count("peer:SIVB") == 1


def test_a_failed_read_is_counted_cached_never_and_the_event_still_goes(monkeypatch) -> None:
    import services.enrichment.main as em
    monkeypatch.setattr(em, "_peer_cache", {})
    monkeypatch.setattr(em, "PEER_TAGS", True)
    counted = []
    monkeypatch.setattr(em, "swallowed", lambda where, exc, log, *a, **k: counted.append(where))
    raw = _Raw({"sentinel:peers:FRC": json.dumps(["SIVB"])}, fail=True)
    frc = _move("FRC", -17.0)
    asyncio.run(em.add_peer_tags([frc], _redis(raw)))
    assert counted == ["enrichment.peer_tags"] and not em._peer_cache
    assert not [t for t in frc.tags if t.startswith("peer:")]
    raw.fail = False
    asyncio.run(em.add_peer_tags([frc], _redis(raw)))                   # the next batch reads again
    assert "peer:SIVB" in frc.tags


def test_switched_off_reads_nothing(monkeypatch) -> None:
    import services.enrichment.main as em
    monkeypatch.setattr(em, "PEER_TAGS", False)
    raw = _Raw({})
    asyncio.run(em.add_peer_tags([_move("FRC", -17.0)], _redis(raw)))
    assert raw.calls == []
