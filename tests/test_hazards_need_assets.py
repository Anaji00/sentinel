"""HAZARDS_NEED_ASSETS: a disaster counts for a company only where it has something, and only while it is recent. Off until the owner approves it."""
import importlib.util
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from shared.utils import stock_signals as ss, switches
from shared.utils.user_intel import compute_physical_disruption_beta

NOW = datetime(2026, 12, 25, 21, tzinfo=timezone.utc)


def _quake(country: str, ended: str) -> dict:
    return {"name": f"Earthquake in {country}", "iso3": country, "to_date": ended}


# GDACS's own answer on 25 Dec 2026.
FEED = [_quake("IDN", "2026-08-14T21:58:21"), _quake("COL", "2026-08-10T12:34:28"),
        _quake("VEN", "2026-06-24T22:05:12"), _quake("VEN", "2026-06-24T22:04:32")]


def _score(ticker: str, feed: list, needs: bool, *isos: str) -> float:
    return compute_physical_disruption_beta(ticker, assets=[{"iso3": i} for i in isos], gdacs_disasters=feed, hazards_need_assets=needs,
                                            now=NOW)["disruption_score"]


def test_the_switch_is_off_unless_set(monkeypatch):
    monkeypatch.delenv(switches.HAZARDS_NEED_ASSETS, raising=False)
    assert not switches.set_on(switches.HAZARDS_NEED_ASSETS)


def test_a_company_with_nothing_mapped_is_not_charged_with_the_world():
    assert _score("KO", FEED, False) == 80.0
    assert _score("KO", FEED, True) == 0.0


def test_a_recent_disaster_where_the_company_has_a_plant_still_counts():
    fresh = [_quake("TWN", "2026-12-20T01:00:00"), _quake("JPN", "2026-12-20T01:00:00")]
    assert _score("TSM", fresh, True, "TWN") == _score("TSM", fresh, False, "TWN") == 20.0


def test_an_old_one_stops_counting_and_an_undated_one_does_not():
    assert _score("FCX", FEED, True, "IDN") == 0.0 and _score("FCX", FEED, False, "IDN") == 20.0
    assert _score("FCX", [_quake("IDN", "")], True, "IDN") == 20.0
    assert _score("FCX", [_quake("IDN", "2026-11-25T22:00:00")], True, "IDN") == 20.0
    assert _score("FCX", [_quake("IDN", "2026-11-25T20:00:00")], True, "IDN") == 0.0


def test_what_the_old_charge_does_to_a_stock_with_no_other_signal():
    def page(needs: bool) -> dict:
        beta = compute_physical_disruption_beta("KO", gdacs_disasters=FEED, hazards_need_assets=needs, now=NOW)
        return ss.synthesize_stock_conviction("KO", physical_beta=beta)

    assert (page(False)["conviction_score"], page(True)["conviction_score"]) == (-14.0, 0.0)


def _script() -> Any:
    path = Path(__file__).parents[1] / "scripts" / "hazard_match_effect.py"
    spec = importlib.util.spec_from_file_location("hazard_match_effect", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_the_measurement_reads_the_page_and_counts_what_moved():
    m = _script()

    def page(disruption: float, conviction: float, direction: str) -> dict:
        return {"physical_disruption": {"disruption_score": disruption}, "conviction": {"conviction_score": conviction, "direction": direction},
                "early_warning": {"lead_score": 20.0, "warning_level": "quiet"}}

    rows = [("KO", m.reading(page(80, -20, "bearish")), m.reading(page(0, -6, "neutral"))),
            ("TSM", m.reading(page(20, 5, "neutral")), m.reading(page(20, 5, "neutral")))]
    out = "\n".join(m.summary(rows))
    assert "disruption: 1 changed, by -80.0 to -80.0" in out and "bearish -> neutral: 1" in out and "warning_level: 0 changed" in out
    assert not hasattr(m.ReadOnly(None), "set")
