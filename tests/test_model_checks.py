import json

from shared.utils.model_checks import build

MOVE = json.dumps({"alerts": 23094, "weeks": 11, "mean_ic": -0.0334, "t": -1.0, "baseline_ic": -0.0225, "share_positive": 0.455,
                   "validated": False, "generated_at": "2026-11-30T02:49:36+00:00"})
AUDIT = json.dumps({"generated_at": "2026-11-30T02:49:08+00:00", "auditor": "gemini/x", "examples": {"guidance": []},
                    "headline_read": {"n": 20, "agree": 0.9, "kappa": 0.848}, "guidance": {"n": 0, "agree": None, "kappa": None}})
GPR = json.dumps({"as_of": "2026-12-01", "ma7": 141.7, "year_mean": 177.7, "z": -0.6, "elevated": False})


def test_stored_reports_become_typed_checks():
    out = build(MOVE.encode(), AUDIT, GPR)
    assert out.unreadable == []
    assert out.alert_move is not None and out.alert_move.validated is False and out.alert_move.weeks == 11
    assert out.extraction is not None
    assert [(c.key, c.n) for c in out.extraction.checks] == [("headline_read", 20), ("guidance", 0)]
    assert out.geopolitical is not None and out.geopolitical.ma7 == 141.7


def test_a_thin_report_keeps_its_reason():
    out = build(json.dumps({"alerts": 3, "weeks": 0, "validated": False, "reason": "too few alerts"}), None, None)
    assert out.alert_move is not None and out.alert_move.reason == "too few alerts" and out.alert_move.mean_ic is None


def test_missing_is_none_and_broken_is_named():
    out = build(None, "not json", json.dumps({"as_of": "2026-12-01"}))
    assert out.alert_move is None and out.extraction is None and out.geopolitical is None
    assert out.unreadable == ["extraction", "geopolitical"]
