"""Attack reports and daily crossings from hormuz.data-tracking.net: the coded table, unfinished days, days with no reception, and the switch."""
from __future__ import annotations

import asyncio
import importlib.util
import sys
from datetime import date
from pathlib import Path
from typing import Any

import pytest

from shared.utils import eia
from shared.utils import ship_incidents as si

ROOT = Path(__file__).resolve().parents[1]
COLUMNS = ["id", "type", "lat", "lon", "ts", "vessel_type", "place", "fire", "sunk", "abandoned", "casualty", "time_late", "text"]
# The live layout, read 25 Dec 2026. The report's words are shortened.
INCIDENTS = {"v": 1, "t": {"c": COLUMNS, "k": [0, 1, 5, 6, 12], "r": [
    [0, 1, 26.4, 56.533, 1798133700, 2, 3, 0, 0, 0, 0, 0, 4], [5, 1, 24.767, 56.5, 1798105920, 6, 7, 0, 0, 0, 1, 0, 8]]},
    "s": ["UKMTO-269", "Attack", "Cargo", "Strait of Hormuz", "Struck on the outbound lane.", "UKMTO-267", "Tug", "Gulf of Oman", "Hit."]}
TODAY = date(2026, 12, 25)


def test_the_coded_table_is_read_into_words() -> None:
    first, second = si.parse_incidents(INCIDENTS)
    assert (first.incident_id, first.kind, first.vessel_type, first.place) == ("UKMTO-269/2026", "Attack", "Cargo", "Strait of Hormuz")
    assert first.report == "Struck on the outbound lane." and first.occurred_at.isoformat() == "2026-12-24T17:35:00+00:00"
    assert second.casualty and not first.casualty


@pytest.mark.parametrize("broken", [{}, {"t": {"c": COLUMNS[:5], "k": [], "r": []}, "s": []}, {**INCIDENTS, "t": {**INCIDENTS["t"], "r": []}}])
def test_a_changed_or_empty_table_raises_instead_of_reading_as_no_attacks(broken: dict) -> None:
    with pytest.raises(ValueError):
        si.parse_incidents(broken)


def test_ships_named_in_notices_are_kept_once_and_unreadable_rows_are_counted() -> None:
    named = {"name": "Lucia", "flag": None, "mmsi": 538002222, "date": "2026-07-22", "area": "Red Sea", "what": "Struck", "source": "https://example.org"}
    notices, unread = si.parse_notices({**INCIDENTS, "vessels": [named, dict(named), {"name": "X"}]})
    assert [(n.name, n.mmsi, n.date) for n in notices] == [("Lucia", "538002222", "2026-07-22")] and unread == 1
    assert si.parse_notices(INCIDENTS) == ([], 0)


def test_daily_crossings_leave_out_today_and_ships_only_present() -> None:
    rows = [{"day": "2026-12-24", "direction": d, "count": n} for d, n in (("in_strait", 10), ("inbound", 14), ("outbound", 15))]
    rows.append({"day": "2026-12-25", "direction": "inbound", "count": 13})
    assert [(p.series, p.value) for p in si.parse_hormuz_daily(rows, TODAY)] == [("hormuz_in", 14.0), ("hormuz_out", 15.0)]
    with pytest.raises(ValueError):
        si.parse_hormuz_daily(rows[-1:], TODAY)


def test_a_day_the_site_could_not_see_bab_el_mandeb_is_not_zero_ships() -> None:
    days = [{"day": "2026-11-24", "ships": 41, "northbound": 0, "southbound": 0}, {"day": "2026-12-24", "ships": 1172, "northbound": 16, "southbound": 22}]
    assert [(p.obs_date.day, p.value) for p in si.parse_bab_daily({"days": days}, TODAY)] == [(24, 16.0), (24, 22.0)]
    with pytest.raises(ValueError):
        si.parse_bab_daily({"days": days[:1]}, TODAY)


def _collector() -> Any:
    folder = str(ROOT / "services/collector-macro")
    if folder not in sys.path:
        sys.path.insert(0, folder)
    spec = importlib.util.spec_from_file_location("strait_reports_test", f"{folder}/strait_reports.py")
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_nothing_is_asked_of_the_site_until_the_owner_turns_it_on(monkeypatch: pytest.MonkeyPatch) -> None:
    mod = _collector()
    monkeypatch.delenv(si.SWITCH, raising=False)
    assert not mod.enabled()
    asyncio.run(asyncio.wait_for(mod.run_forever(), timeout=2))           # returns at once instead of polling
    monkeypatch.setenv(si.SWITCH, "1")
    assert mod.enabled()


def test_the_gasoline_page_keeps_its_cents_and_the_stock_pages_their_thousands() -> None:
    page = ("<tr><td class='B6'>&nbsp;&nbsp;{ym}</td><td class='B5'>{d}&nbsp;</td><td class='B3'>{v}&nbsp;</td></tr>")
    assert eia.parse_history(page.format(ym="2026-Mar", d="03/09", v="3.502")) == [(date(2026, 3, 9), 3.502)]
    assert eia.parse_history(page.format(ym="2026-Mar", d="03/06", v="439,280")) == [(date(2026, 3, 6), 439280.0)]
    assert not set(eia.PRICES) & set(eia.SERIES)
