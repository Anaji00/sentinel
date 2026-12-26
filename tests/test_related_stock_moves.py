"""The stock page's related stocks show their own 5-day move, and only when it was read (26 Dec 2026)."""
import inspect

from services.api_gateway.routes import intel_hub
from shared.utils import stock_signals as ss
from shared.utils import user_intel as ui

ROWS = [{"peer": "TSM", "corr": 0.85, "n": 120}, {"peer": "AMD", "corr": 0.88, "n": 120}]


def test_a_peer_with_no_move_read_is_left_out_not_called_a_laggard():
    assert ss.scan_leader_sympathy_shocks("NVDA", 9.5, sympathy_peer_rows=ROWS)["opportunities"] == []
    only = ss.scan_leader_sympathy_shocks("NVDA", 9.5, sympathy_peer_rows=ROWS, peer_moves_pct={"TSM": 1.2, "AMD": None})
    assert [o["ticker"] for o in only["opportunities"]] == ["TSM"]


def test_a_peer_that_did_not_move_still_counts():
    flat = ss.scan_leader_sympathy_shocks("NVDA", 9.5, sympathy_peer_rows=ROWS, peer_moves_pct={"TSM": 0.0})
    assert flat["opportunities"][0]["actual_move_pct"] == 0.0


def test_the_page_is_given_the_peers_own_move():
    shocks = ss.scan_leader_sympathy_shocks("NVDA", 9.5, sympathy_peer_rows=ROWS, peer_moves_pct={"TSM": -1.2, "AMD": 2.0})
    ripples = {r["ticker"]: r["move_pct"] for r in ui.build_causal_intelligence_brief("NVDA", sympathy_shocks=shocks)["watchlist_ripples"]}
    assert ripples == {"TSM": -1.2, "AMD": 2.0}


def test_the_route_passes_the_peers_moves():
    assert "peer_moves_pct=" in inspect.getsource(intel_hub)


def test_a_quarter_with_no_realised_move_is_skipped():
    crush = ss.compute_earnings_vol_crush("X", quarters=[{"implied_move_pct": 6.0, "realized_1d_pct": None}, {"implied_move_pct": 5.0, "realized_1d_pct": -5.0}])
    assert crush["quarters_analyzed"] == 1 and crush["regime"] == "fair"
