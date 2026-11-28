"""Frontend F8 (22 Nov 2026): the recommendations pulse and /quotes disagreed on SPY after hours (694.3 / +0.65% against 697.49 / +1.11%). The route now overlays the pulse
from the same quote logic."""
import pathlib

from shared.utils.market_quotes import overlay_pulse

ROOT = pathlib.Path(__file__).resolve().parents[1]


def test_the_pulse_takes_spy_from_the_quote_and_gains_its_session_and_time():
    stored = {"regime": "calm", "spy": 694.3, "spy_change_pct": 0.65, "sizing_scale": 0.8}
    quote = {"price": 697.4871, "change_pct": 1.11, "session": "after_hours", "as_of": "2026-11-21T23:50:00+00:00", "change_base_date": "2026-11-20"}
    out = overlay_pulse(stored, quote)
    assert out["spy"] == 697.49 and out["spy_change_pct"] == 1.11 and out["spy_session"] == "after_hours"
    assert out["spy_as_of"] == "2026-11-21T23:50:00+00:00" and out["spy_change_base_date"] == "2026-11-20"
    assert out["regime"] == "calm" and out["sizing_scale"] == 0.8 and stored["spy"] == 694.3        # nothing else moves; the input is not mutated


def test_a_missing_or_priceless_quote_leaves_the_pulse_as_stored():
    stored = {"spy": 694.3, "spy_change_pct": 0.65}
    assert overlay_pulse(stored, None) == stored
    assert overlay_pulse(stored, {"price": None, "change_pct": None}) == stored
    assert overlay_pulse({}, {"price": 1.0, "change_pct": 0.0})["spy"] == 1.0


def test_the_route_overlays_and_counts_a_failure():
    src = (ROOT / "services/api_gateway/routes/predictions.py").read_text(encoding="utf-8")
    i = src.index("async def recommendations(")
    body = src[i:i + 2200]
    assert "overlay_pulse(data[\"pulse\"], quote)" in body and "swallowed(\"api_gateway.predictions.pulse_overlay\"" in body
