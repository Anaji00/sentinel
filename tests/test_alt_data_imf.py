"""IMF monthly commodity prices: parsing, the off-by-default switch and the stored round trip."""
import asyncio
import importlib.util
from datetime import date, datetime, timezone
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

import pytest

from shared.utils import altdata_health as health
from shared.utils import altdata_imf as imf
from shared.utils import altdata_view as view

ROOT = Path(__file__).resolve().parents[1]

PRICES = b"""<?xml version="1.0"?><m:Data xmlns:m="urn:m"><m:DataSet>
<Series COUNTRY="G001" INDICATOR="POILBRE" DATA_TRANSFORMATION="USD" FREQUENCY="M">
 <Obs TIME_PERIOD="2025-M10" OBS_VALUE="64.0"/><Obs TIME_PERIOD="2026-M10" OBS_VALUE="108.4"/><Obs TIME_PERIOD="2026-M11"/>
</Series>
<Series COUNTRY="G001" INDICATOR="POILBRE" DATA_TRANSFORMATION="INDEX" FREQUENCY="M"><Obs TIME_PERIOD="2026-M10" OBS_VALUE="240"/></Series>
</m:DataSet></m:Data>"""


def test_only_the_published_form_of_each_wanted_series_is_read_and_a_blank_month_is_counted():
    points, unread = imf.parse(PRICES)
    assert unread == 1
    assert {(p.series, p.obs_date, p.value) for p in points} == {
        ("price:POILBRE", date(2025, 10, 1), 64.0), ("price:POILBRE", date(2026, 10, 1), 108.4)}


def test_an_answer_that_is_not_data_is_refused():
    with pytest.raises(ValueError):
        imf.parse(b'<!DOCTYPE html><html></html>')
    with pytest.raises(ValueError):
        imf.parse(b"x" * (imf.MAX_BYTES + 1))


def test_dashboard_lines_compare_with_a_year_earlier():
    rows = [{"series": p.series, "obs_date": p.obs_date, "value": p.value} for p in imf.parse(PRICES)[0]]
    lines = {line.key: line for line in view.world(rows)}
    assert round(lines["price:POILBRE"].change, 1) == 69.4 and lines["price:POILBRE"].change_unit == "%"


def test_the_scheduled_read_is_off_unless_switched_on(monkeypatch):
    monkeypatch.delenv(imf.ENABLE_ENV, raising=False)
    assert not imf.enabled()
    monkeypatch.setenv(imf.ENABLE_ENV, "1")
    assert imf.enabled()
    assert health.assess("imf", datetime(2026, 12, 5, tzinfo=timezone.utc), datetime(2026, 12, 5, tzinfo=timezone.utc),
                         date(2026, 10, 1)).status == "ok"


def test_a_missing_series_is_a_failure_after_what_arrived_is_stored(monkeypatch):
    spec = importlib.util.spec_from_file_location("alt_series_imf", ROOT / "services/collector-macro/alt_series.py")
    job = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(job)
    monkeypatch.setattr(job, "REQUEST_PAUSE_SEC", 0)
    response = MagicMock(status=200)
    response.read = AsyncMock(return_value=PRICES)
    session = MagicMock()
    session.get.return_value.__aenter__ = AsyncMock(return_value=response)
    session.get.return_value.__aexit__ = AsyncMock(return_value=False)
    db = MagicMock()
    db.query = AsyncMock(return_value=[])
    db.execute_many = AsyncMock()
    with pytest.raises(RuntimeError, match="series missing"):
        asyncio.run(job.sync_imf(session, db, date(2026, 12, 5)))
    assert db.execute_many.await_count == 1
    assert "imf" not in job.FEEDS
