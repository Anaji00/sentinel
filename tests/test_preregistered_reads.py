"""The two reads registered on 4 December 2026 judge only a full sample, and only the sample that was registered."""
from datetime import date, timedelta

from shared.utils import preregistered_reads as pr

DAYS = [pr.PEER_FIRST_SESSION + timedelta(days=i) for i in range(30)]


def _units(days, a, b):
    return [(d, g, v + 0.01 * (i % 3)) for i, d in enumerate(days) for g, v in (("A", a), ("B", b)) for _ in range(pr.PEER_MIN_PER_GROUP)
            if True] + [(d, "A", a + 0.02 * (i % 2)) for i, d in enumerate(days)]


def test_groups_need_both_figures():
    assert pr.peer_group({"peer_count": 2, "sharpe_ratio": 0.5}) == "A"
    assert pr.peer_group({"peer_count": 1, "sharpe_ratio": 0.5}) == "B"
    assert pr.peer_group({"peer_count": 4, "sharpe_ratio": -2.4}) == "B"
    assert pr.peer_group({"peer_count": 4}) is None and pr.peer_group(None) is None
    assert pr.peer_group({"peer_count": 4, "sharpe_ratio": float("nan")}) is None


def test_the_peer_test_gives_no_difference_before_twenty_sessions():
    out = pr.peer_verdict(_units(DAYS[:19], 1.6, 1.2))
    assert out["sessions"] == 19 and out["verdict"].startswith("not judged") and "mean_difference" not in out


def test_the_peer_sample_is_the_first_twenty_sessions_from_the_registered_date():
    early = _units([pr.PEER_FIRST_SESSION - timedelta(days=3)], 9.0, 0.0)
    out = pr.peer_verdict(early + _units(DAYS[:20], 1.6, 1.2) + _units(DAYS[20:], 0.0, 9.0))
    assert out["first"] == DAYS[0].isoformat() and out["last"] == DAYS[19].isoformat()
    assert out["verdict"] == "tier supported" and out["mean_difference"] > 0.3
    assert pr.peer_verdict(_units(DAYS[:20], 1.2, 1.6))["verdict"] == "tier not supported"


def _calls(n, excess, direction="down"):
    return [("macro", date(2026, 11, 27) + timedelta(days=i), direction, excess + 0.0001 * (i % 3)) for i in range(n)]


def test_the_agent_read_waits_for_the_date_and_the_sessions_and_signs_by_direction():
    before = pr.agent_read(_calls(25, -0.01), pr.AGENT_READ_NOT_BEFORE - timedelta(days=1))[0]
    assert before["verdict"] == "not judged yet" and "mean_bps" not in before
    assert pr.agent_read(_calls(19, -0.01), pr.AGENT_READ_NOT_BEFORE)[0]["verdict"] == "not judged yet"
    after = pr.agent_read(_calls(25, -0.01), pr.AGENT_READ_NOT_BEFORE)[0]
    assert after["sessions"] == 20 and after["mean_bps"] > 90 and after["verdict"] == "beats the market"
    assert pr.agent_read(_calls(25, -0.01, "up"), pr.AGENT_READ_NOT_BEFORE)[0]["verdict"] == "trails the market"
