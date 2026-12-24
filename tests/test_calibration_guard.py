"""The threshold calibration may only replace the defaults when it beats the
trivial answer (reports/Threshold calibration pre-registration - 16 Dec.md)."""

import asyncio
import uuid
from datetime import datetime, timezone

from services.reasoning.calibration_harness import ThresholdCalibrationHarness
from shared.utils import calibration_guard


def _o(status, sim, anomaly=0.8):
    return {"status": status, "similarity": sim, "payload": {"anomaly_score": anomaly}}


def test_always_yes_f1_counts_only_scoreable_outcomes():
    rows = [_o("confirmed", 0.9), _o("denied", 0.9), _o("denied", 0.9), _o("denied", 0.9), _o("confirmed", None)]
    # 1 of 4 scoreable confirmed: precision 0.25, recall 1, F1 0.4.
    assert abs(calibration_guard.always_yes_f1(rows) - 0.4) < 1e-9
    assert calibration_guard.always_yes_f1([]) == 0.0


def test_verdict_needs_lift_and_agreeing_halves():
    assert calibration_guard.verdict(0.231, 0.285, (1.75, 0.65), (1.75, 0.65)) == "no_lift_over_base_rate"
    assert calibration_guard.verdict(0.60, 0.30, (1.0, 0.65), (1.5, 0.75)) == "unstable_across_halves"
    assert calibration_guard.verdict(0.60, 0.30, (1.0, 0.65), None) == "unstable_across_halves"
    assert calibration_guard.verdict(0.60, 0.30, (1.0, 0.75), (1.0, 0.75)) == "measured"


class _DB:
    """Answers the two-step fetch: scenarios first, then trigger events by id."""

    def __init__(self, rows, events, fail=False):
        self.rows, self.events, self.fail, self.calls = rows, events, fail, []

    async def query(self, sql, *params):
        self.calls.append((sql, params))
        if self.fail:
            raise asyncio.TimeoutError()
        if "FROM events" in sql:
            return self.events
        return self.rows


def _rows(statuses_sims):
    now = datetime(2026, 12, 16, tzinfo=timezone.utc)
    out = []
    for i, (status, sim) in enumerate(statuses_sims):
        out.append({"scenario_id": f"s{i}", "status": status, "confidence_overall": 50,
                    "trigger_event_id": str(uuid.uuid4()), "detected_at": now, "similarity": sim})
    return out


def test_a_grid_no_better_than_calling_everything_confirmed_keeps_the_defaults(monkeypatch):
    monkeypatch.setenv("SCENARIO_LABELS_TEACH", "1")      # off by default since 24 Dec 2026: this covers the path behind the switch
    # Confirmed and denied look identical, as on 16 Dec: the loosest cell wins
    # on F1 but cannot beat the base-rate answer, so 0.65 must stay.
    rows = _rows([("confirmed", 0.9), ("denied", 0.9), ("denied", 0.9), ("denied", 0.9),
                  ("confirmed", 0.5), ("denied", 0.5), ("denied", 0.5), ("denied", 0.5)] * 10)
    h = ThresholdCalibrationHarness(db_client=_DB(rows, []))
    cfg = asyncio.run(h.calibrate_optimal_thresholds())
    assert cfg["min_correlation_coef"] == 0.65
    assert cfg["calibration_status"] in ("no_lift_over_base_rate", "unstable_across_halves")
    assert cfg["sample_count"] == 80


def test_the_events_lookup_is_by_id_inside_a_time_window(monkeypatch):
    monkeypatch.setenv("SCENARIO_LABELS_TEACH", "1")      # off by default since 24 Dec 2026: this covers the path behind the switch
    rows = _rows([("confirmed", 0.9), ("denied", 0.4)])
    ev = [{"event_id": rows[0]["trigger_event_id"], "anomaly_score": 0.9}]
    db = _DB(rows, ev)
    outcomes = asyncio.run(ThresholdCalibrationHarness(db_client=db).fetch_historical_outcomes())
    sql, params = db.calls[1]
    assert "ANY($1::uuid[])" in sql and "occurred_at >= $2" in sql and "occurred_at <= $3" in sql
    assert len(params[0]) == 2 and params[1] < params[2]
    assert "JOIN events" not in db.calls[0][0]
    assert outcomes[0]["payload"]["anomaly_score"] == 0.9
    # A trigger event not found keeps the existing stand-in.
    assert outcomes[1]["payload"]["anomaly_score"] == 0.5


def test_a_failed_fetch_is_counted_and_reported_as_such(monkeypatch):
    monkeypatch.setenv("SCENARIO_LABELS_TEACH", "1")      # off by default since 24 Dec 2026: this covers the path behind the switch
    h = ThresholdCalibrationHarness(db_client=_DB([], [], fail=True))
    cfg = asyncio.run(h.calibrate_optimal_thresholds())
    assert h.fetch_failed is True
    assert cfg["calibration_status"] == "fetch_failed"
    assert cfg["min_correlation_coef"] == 0.65
