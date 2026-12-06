"""BIS central bank policy rates and inflation abroad: parsing, the stored round trip and the dashboard lines."""
import asyncio
import importlib.util
from datetime import date
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

import pytest

from shared.utils import altdata_bis as bis
from shared.utils import altdata_view as view

ROOT = Path(__file__).resolve().parents[1]
TABLE = ("FREQ,REF_AREA,TITLE,TIME_PERIOD,OBS_VALUE\n"
         'M,BR,"Rates, Brazil",2025-11,15\n'
         'M,BR,"Rates, Brazil",2026-11,13.75\n'
         'M,BR,"Rates, Brazil",2026-12,NaN\n'
         'M,ZZ,"Rates, elsewhere",2026-11,1\n')


def test_wanted_areas_are_read_and_an_empty_rate_is_counted():
    points, unread = bis.parse(TABLE, "rate", bis.AREAS)
    assert unread == 1
    assert [(p.series, p.obs_date, p.value) for p in points] == [("rate:BR", date(2025, 11, 1), 15.0), ("rate:BR", date(2026, 11, 1), 13.75)]
    with pytest.raises(ValueError):
        bis.parse("<html></html>", "rate", bis.AREAS)


def test_dashboard_line_shows_the_change_in_points():
    rows = [{"series": p.series, "obs_date": p.obs_date, "value": p.value}
            for prefix in ("rate", "cpi") for p in bis.parse(TABLE, prefix, bis.AREAS if prefix == "rate" else bis.INFLATION)[0]]
    lines = {line.key: line for line in view.rates(rows)}
    assert set(lines) == {"rate:BR", "cpi:BR"}
    assert lines["rate:BR"].value == 13.75 and lines["rate:BR"].change == -1.25 and lines["rate:BR"].change_unit == "pts"


def test_a_missing_area_is_a_failure_after_what_arrived_is_stored():
    spec = importlib.util.spec_from_file_location("alt_series_bis", ROOT / "services/collector-macro/alt_series.py")
    job = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(job)
    job.REQUEST_PAUSE_SEC = 0
    response = MagicMock(status=200)
    response.text = AsyncMock(return_value=TABLE)
    session = MagicMock()
    session.get.return_value.__aenter__ = AsyncMock(return_value=response)
    session.get.return_value.__aexit__ = AsyncMock(return_value=False)
    db = MagicMock()
    db.query = AsyncMock(return_value=[])
    db.execute_many = AsyncMock()
    with pytest.raises(RuntimeError, match="series missing"):
        asyncio.run(job.sync_bis(session, db, date(2026, 12, 5)))
    assert db.execute_many.await_count == 1 and "bis" in job.FEEDS
