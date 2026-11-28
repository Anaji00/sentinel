"""Read-only verification tools for the first trade day and the 10-day shadow analysis (22 Nov 2026), tested against fixtures."""
from shared.utils import shadow_analysis as sa
from shared.utils import trade_day_check as td

RUN = {"day": "2026-11-23", "orders_submitted": "93", "skip_reason": "", "scores_sessions_behind": "0", "halted": "0"}
SHADOW = {"day": "2026-11-23", "orders": 10, "unknown": 1, "would_veto": 1, "bars_scale": 0.33, "quoted_names": 55, "rows": [
    {"symbol": "A", "spread_source": "iex_quote", "cost_bps": 50.0, "would_pass": False},
    {"symbol": "B", "spread_source": "iex_quote", "cost_bps": 5.0, "would_pass": True},
    {"symbol": "C", "spread_source": "bars_scaled", "cost_bps": 12.0, "would_pass": True},
    {"symbol": "D", "spread_source": "none", "cost_bps": None, "would_pass": False}]}
ORDERS = [{"status": "submitted", "fill_status": "filled", "n": 90}, {"status": "submitted", "fill_status": None, "n": 3}]


def _flags(**kw):
    args = dict(day="2026-11-23", run=RUN, shadow=SHADOW, orders=ORDERS, rejected_424b2=120, nothing_lines=0)
    args.update(kw)
    return td.evaluate(**args)[1]


def test_a_healthy_day_has_no_flags():
    assert _flags() == []


def test_a_missing_run_record_is_flagged_and_a_skip_reason_is_surfaced():
    assert any("run record" in f for f in _flags(run=None))
    flags = _flags(run={**RUN, "orders_submitted": "0", "skip_reason": "scores are 4 completed sessions behind", "halted": "1"}, orders=[])
    assert any("skip_reason" in f for f in flags)


def test_zero_orders_without_a_reason_and_stale_scores_are_flagged():
    assert any("no orders" in f for f in _flags(run={**RUN, "orders_submitted": "0"}, orders=[]))
    assert any("scores" in f for f in _flags(run={**RUN, "scores_sessions_behind": "3"}))


def test_a_run_record_that_disagrees_with_the_db_is_flagged():
    assert any("DB has" in f for f in _flags(run={**RUN, "orders_submitted": "50"}))


def test_rejected_unknown_and_duplicate_rows_are_not_counted_as_submitted():
    rows = [{"status": "submitted", "fill_status": "filled", "n": 90, "distinct_ids": 90},
            {"status": "submitted", "fill_status": None, "n": 3, "distinct_ids": 3},
            {"status": "rejected", "fill_status": None, "n": 2, "distinct_ids": 2},
            {"status": "unknown", "fill_status": "unknown", "n": 1, "distinct_ids": 1},
            {"status": "duplicate", "fill_status": None, "n": 4, "distinct_ids": 1}]
    c = td.order_counts(rows)
    assert c == {"submitted": 93, "filled": 90, "rejected": 2, "unknown": 1, "duplicate": 1}
    lines, flags = td.evaluate("2026-11-23", RUN, SHADOW, rows, 5, 0)
    assert not any("DB has" in f for f in flags), "run record 93 equals submitted 93: rejected/unknown rows must not inflate the DB side"
    assert any("2 rejected" in x and "1 unknown" in x for x in lines), "they are shown separately, not flagged"


def test_a_resent_order_counts_once_by_client_order_id():
    rows = [{"status": "submitted", "fill_status": None, "n": 6, "distinct_ids": 3}]
    assert td.order_counts(rows)["submitted"] == 3


def test_missing_shadow_a_dead_424b2_counter_and_radar_noise_are_flagged():
    assert any("shadow" in f for f in _flags(shadow=None))
    assert any("424b2" in f.lower() for f in _flags(rejected_424b2=0))
    assert any("produced nothing" in f for f in _flags(nothing_lines=5))
    assert any("not checked" in f for f in _flags(nothing_lines=None))


def test_shadow_veto_counts_by_source_and_truncation_is_stated():
    by = td.veto_by_source(SHADOW)
    assert by["iex_quote"] == {"rows": 2, "vetoed": 1} and by["none"] == {"rows": 1, "vetoed": 1}
    lines, _ = td.evaluate("2026-11-23", RUN, {**SHADOW, "orders": 481}, ORDERS, 1, 0)
    assert any("partial" in x for x in lines)


def test_spearman_handles_ties_and_too_few_points():
    assert abs(sa.spearman([1, 2, 3, 4], [10, 20, 30, 40]) - 1.0) < 1e-9
    assert abs(sa.spearman([1, 2, 3, 4], [4, 3, 2, 1]) + 1.0) < 1e-9
    assert sa.spearman([1, 1, 1], [1, 2, 3]) is None and sa.spearman([1, 2], [2, 3]) is None


def test_binding_names_count_days_and_keep_mean_cost():
    top = sa.binding_names([SHADOW, {**SHADOW, "day": "2026-11-24"}])
    assert top[0]["symbol"] == "A" and top[0]["days_vetoed"] == 2 and top[0]["mean_cost_bps"] == 50.0


def test_veto_share_by_source_over_days():
    share = sa.veto_share_by_source([SHADOW, SHADOW])
    assert share["iex_quote"]["rows"] == 4 and abs(share["iex_quote"]["share"] - 0.5) < 1e-9


def test_predicted_against_realised_cost_signs_slippage_by_side():
    fills = [{"day": "2026-11-23", "symbol": "B", "side": "buy", "ref_price": 100.0, "fill_price": 100.10},
             {"day": "2026-11-23", "symbol": "C", "side": "sell", "ref_price": 100.0, "fill_price": 99.95},
             {"day": "2026-11-23", "symbol": "ZZ", "side": "buy", "ref_price": 100.0, "fill_price": 100.0},
             {"day": "2026-11-23", "symbol": "A", "side": "buy", "ref_price": None, "fill_price": 100.0}]
    out = sa.predicted_vs_realised([SHADOW], fills)
    assert out["n"] == 2 and abs(out["mean_realised_bps"] - 7.5) < 1e-6 and abs(out["mean_predicted_bps"] - 8.5) < 1e-6
    assert sa.predicted_vs_realised([SHADOW], [])["n"] == 0
