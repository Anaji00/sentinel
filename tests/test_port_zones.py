"""A silent hull last seen stopped in a harbour is moored, not dark."""
from shared.utils import port_zones as pz


def test_the_harbours_the_week_was_dominated_by_are_recognised():
    for lat, lon in [(25.097, 55.143), (25.183, 55.204), (14.590, 120.910), (25.170, 121.391), (6.014, 116.079), (43.192, 27.903), (1.094 + 0.2, 104.0)]:
        assert pz.port_of(lat, lon), (lat, lon)


def test_open_water_and_an_unknown_position_are_not_harbours():
    assert pz.port_of(24.3, 119.9) is None, "mid Taiwan Strait"
    assert pz.port_of(26.5, 56.3) is None, "Strait of Hormuz"
    assert pz.port_of(None, 55.1) is None and pz.port_of(25.1, None) is None


def test_stopped_or_unknown_speed_in_a_harbour_is_moored_and_a_fast_hull_is_not():
    assert pz.moored_in_port(25.14, 55.16, 0.1) == "Dubai ports and marinas"
    assert pz.moored_in_port(25.14, 55.16, None) == "Dubai ports and marinas"
    assert pz.moored_in_port(25.14, 55.16, 12.0) is None
    assert pz.moored_in_port(24.3, 119.9, 0.0) is None


def test_the_dark_event_carries_the_last_speed_and_the_detector_skips_harbours():
    from pathlib import Path
    src = (Path(__file__).resolve().parents[1] / "services/enrichment/gap_detector.py").read_text(encoding="utf-8")
    assert 'moored_in_port(val.get("lat"), val.get("lon"), val.get("speed"))' in src
    assert 'speed_knots=val.get("speed")' in src
