"""A radar reading carries the day the satellite looked, not the day we asked."""
import asyncio
import importlib.util
import sys
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SAR = ROOT / "services" / "collector-sar"
sys.path.insert(0, str(SAR))
_spec = importlib.util.spec_from_file_location("sar_main_reading_date", SAR / "main.py")
sar = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(sar)

from shared.utils.radar_passes import CopernicusUnavailable, RadarPass  # noqa: E402

BOX = {"south": 26.1, "west": 55.8, "north": 27.1, "east": 56.9}


def _day(monkeypatch, answer):
    async def passes(_session, _login, box, _since, _now):
        assert box == (26.1, 55.8, 27.1, 56.9)
        if isinstance(answer, Exception):
            raise answer
        return answer

    monkeypatch.setattr(sar, "list_passes", passes)
    return asyncio.run(sar.pass_day(None, object(), BOX))


def test_the_newest_pass_dates_the_reading(monkeypatch):
    at = [datetime(2026, 12, d, 2, 20, tzinfo=timezone.utc) for d in (19, 22)]
    assert _day(monkeypatch, [RadarPass("a", at[0], at[0]), RadarPass("b", at[1], at[1])]) == "2026-12-22"


def test_without_an_answer_it_is_the_day_asked_as_before(monkeypatch):
    asked = sar.observation_window()[1]
    assert _day(monkeypatch, []) == asked and _day(monkeypatch, CopernicusUnavailable("refused")) == asked
    assert asyncio.run(sar.pass_day(None, None, BOX)) == asked
