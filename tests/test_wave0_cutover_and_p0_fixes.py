"""Wave 0 regression tests: Open Waters cutover, collector/ship guards, and safe P0 quant fixes."""
from __future__ import annotations

import asyncio
import importlib.util
import pathlib
from datetime import date, datetime, timezone

from shared.utils import recommendations as rc
from shared.utils import rule_probation as rp
from shared.utils import ship_detectors as sd
from shared.utils import signal_matrix as sm
from shared.utils import trial_progress as tp

ROOT = pathlib.Path(__file__).resolve().parents[1]


def test_rule_probation_prevents_synth_rule_name_spoofing() -> None:
    synth = {
        "rule_id": "syn_deadbeef01",
        "rule_name": "Peer Decoupling",
        "probation": True,
    }
    # Matching a graded shipped family's rule_name must NOT clear a syn_ rule.
    assert rp.on_probation(synth, {"Peer Decoupling"}) is True
    # Only clearing by its own rule_id releases probation.
    assert rp.on_probation(synth, {"syn_deadbeef01"}) is False


def test_insider_open_market_net_dollars_do_not_trigger_count_multiplier() -> None:
    m = sm.Matrix("ACME")
    sm.insider_signals(m, buys_usd=500_000.0, sells_usd=0.0, buyers=2, sellers=0, clusters=0, as_of="2026-12-27")
    bal = rc.evidence_balance([s.as_dict() for s in m.signals])
    # Single published open-market net buy ($500k) must weigh 1.0, not 2.0.
    assert bal["bull"] == 1.0
    # Count-valued insider clusters still scale normally when >= 5 or >= 10.
    m2 = sm.Matrix("ACME")
    sm.insider_signals(m2, buys_usd=0.0, sells_usd=0.0, buyers=0, sellers=0, clusters=10, as_of="2026-12-27")
    assert rc.evidence_balance([s.as_dict() for s in m2.signals])["bull"] == 2.0


def test_signal_matrix_shadow_status_does_not_leak_to_published() -> None:
    m = sm.Matrix("ACME")
    sm.event_signals(m, {"factors": [
        {
            "family": "8k_dilution",
            "source": "filings",
            "direction": -1,
            "events": 2,
            "last_seen": "2026-12-27",
            "status": "shadow",
            "study": {"verdict": "shadow", "units": 50},
        },
    ]})
    assert m.signals[0].status == "context"
    assert m.tally()["weighted_votes"] == 0


def test_trial_progress_paired_by_day_uses_positive_multiplicative_ratio() -> None:
    # Stock with high headline baseline (3.0) and quiet alerts (0.5): additive 1 + 0.5 - 3.0 = -1.5;
    # multiplicative 0.5 / 3.0 = 0.167 stays non-negative and fails properly.
    base = [(f"S{k}", 3.0 + 0.01 * j) for k in range(12) for j in range(3)]
    days = tp.sessions_since(date(2027, 1, 4), date(2027, 4, 1))[:40]
    rows = [(f"S{k}", datetime(d.year, d.month, d.day, 16, tzinfo=timezone.utc), 0.5) for d in days for k in range(2)]
    got = tp.price_reading(rows, base, need_days=40, paired_by_day=True)
    assert got["complete"] is True and got["passed"] is False


def test_ship_detectors_unknown_speed_in_harbour_not_coerced_to_stopped() -> None:
    heard = sd.Heard([(24.4, 54.5)] * 5)
    assert sd.dark_reason(24.4, 54.5, None, 13, heard, False) is None
    assert sd.dark_reason(24.4, 54.5, 0.2, 13, heard, False) == sd.IN_HARBOUR


def test_ship_store_recount_sql_guards_cloudy_and_low_coverage_passes() -> None:
    src = (ROOT / "services" / "collector-ships" / "ship_store.py").read_text(encoding="utf-8")
    assert "CASE WHEN p.status = 'done' AND COALESCE(p.searched, 0) >= 0.8" in src


def test_collector_adsb_disabled_mil_v2_returns_none(monkeypatch) -> None:
    monkeypatch.setenv("ADSB_MIL_V2_ENABLED", "0")
    spec = importlib.util.spec_from_file_location("collector_adsb_main_w0", ROOT / "services" / "collector-adsb" / "main.py")
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    assert asyncio.run(mod.poll_military_v2(None, None)) is None  # type: ignore[arg-type]


def test_collector_tradfi_cancels_all_spawned_background_tasks() -> None:
    src = (ROOT / "services" / "collector-tradfi" / "main.py").read_text(encoding="utf-8")
    tail = src[src.rfind("finally:"):]
    for name in ("_bar_hole_task.cancel()", "_aggregate_refresh_task.cancel()", "_baseline_task.cancel()"):
        assert name in tail, f"missing {name} in collector-tradfi finally block"


def test_sovereignty_and_public_data_wave0_fixes() -> None:
    sov = (ROOT / "services" / "api_gateway" / "routes" / "sovereignty.py").read_text(encoding="utf-8")
    assert "Open Waters AIS (Maritime VHF)" in sov and "OPEN_WATERS_AIS" in sov
    pub = (ROOT / "services" / "api_gateway" / "routes" / "public_data.py").read_text(encoding="utf-8")
    assert "WHERE source = 'nhc_hurricane'" not in pub
