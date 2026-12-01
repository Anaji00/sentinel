"""What an event would otherwise lose when it is stored (30 Nov 2026)."""
from __future__ import annotations

import re
from pathlib import Path

from shared.models.events import NormalizedEvent
from shared.utils import source_details as sd

ROOT = Path(__file__).resolve().parents[1]

# Fields of the event model that are deliberately not stored from the writer, each with its reason.
NOT_STORED_HERE = {
    "primary_entity": "written as primary_entity_id, _type, _name and _flags",
    "latitude": "written as latitude and in coordinates",
    "longitude": "written as longitude and in coordinates",
    "source_fields": "written inside source_details",
}


def _columns() -> set:
    writer = (ROOT / "services/enrichment/db_writer.py").read_text(encoding="utf-8")
    block = writer[writer.index("INSERT INTO events ("):writer.index(") VALUES (")]
    return set(re.findall(r"[a-z_0-9]+", block.split("(", 1)[1]))


def test_every_part_of_the_event_model_is_stored_somewhere_or_says_why_not() -> None:
    """The tenth payload had a model field and no column, then the 13F one, then three more. A new field must now be placed."""
    columns = _columns()
    lost = [f for f in NormalizedEvent.model_fields if f not in columns and f not in sd.MODEL_PARTS and f not in NOT_STORED_HERE]
    assert not lost, lost
    assert "source_details" in columns


def test_only_the_listed_readings_are_kept_and_only_small_ones() -> None:
    payload = {"day_pct": -4.2, "prev_close": 10.5, "gap_pct": float("nan"), "day_open": None, "intraday_pct": 1.0, "huge": "x" * 5000}
    assert sd.keep_source_fields("alpaca_quant_radar", payload) == {"day_pct": -4.2, "prev_close": 10.5, "intraday_pct": 1.0}
    assert sd.keep_source_fields("Polymarket", {"side": "BUY", "raw_book": {"a": 1}, "event_title": "t" * 900}) == {
        "side": "BUY", "event_title": "t" * sd.MAX_TEXT}
    assert sd.keep_source_fields("bbc_world", payload) is None and sd.keep_source_fields("kalshi", None) is None


def test_a_satellite_reading_keeps_its_numbers_and_not_a_nested_block() -> None:
    got = sd.keep_source_fields("copernicus_sentinel1", {"target_pixels": 19010, "water_pixels": 19231473, "target_density": 0.00098848,
                                                         "method": "VV sigma0 > 1 linear", "bbox": [1, 2, 3, 4]})
    assert got == {"target_pixels": 19010, "water_pixels": 19231473, "target_density": 0.00098848, "method": "VV sigma0 > 1 linear"}


def test_the_stored_block_holds_the_source_s_readings_and_is_empty_when_there_are_none() -> None:
    from types import SimpleNamespace

    event = SimpleNamespace(source_fields={"day_pct": 1.0}, regulatory_data=None, market_microstructure=None, cross_domain_signals=[])
    assert sd.stored_details(event) == {"source": {"day_pct": 1.0}}
    assert sd.stored_details(SimpleNamespace()) is None
    assert sd.stored_details(SimpleNamespace(language="en", altitude_ft=0.0)) == {"altitude_ft": 0.0}
    assert sd.stored_details(SimpleNamespace(language="ru", related_entities=[])) == {"language": "ru"}


def test_the_processing_step_attaches_each_message_s_readings_to_its_event() -> None:
    main = (ROOT / "services/enrichment/main.py").read_text(encoding="utf-8")
    assert "enriched.source_fields = keep_source_fields(came_from.source, came_from.raw_payload)" in main


def test_a_temporary_outage_is_retried_and_a_broken_message_is_not() -> None:
    """30 Nov 2026: every failure of the processing step starts "... enrichment error", which was read as a broken message, so a cache
    restart dropped its messages for good."""
    import importlib.util

    spec = importlib.util.spec_from_file_location("dlq_main_for_test", ROOT / "services/dlq-worker/main.py")
    worker = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(worker)
    raw = {"event_id": "x"}
    for transient in ("Batch enrichment error: Redis is loading the dataset in memory", "Batch enrichment error: Error 111 connecting to redis:6379.",
                      "Item enrichment error: CannotConnectNowError: the database system is shutting down", "UnhandledException: ServiceUnavailable"):
        assert worker.is_poison_pill(transient, raw) is False, transient
    for broken in ("Batch enrichment error: IndexError: deque already at its maximum size", "Invalid RawEvent: field required",
                   "1 validation error for NormalizedEvent: timed out"):
        assert worker.is_poison_pill(broken, raw) is True, broken
    assert worker.is_poison_pill("connection refused", "not a message") is True
