"""R4 own-move-matched control (shared/utils/matched_control.py)."""
import random
from datetime import date, datetime, timedelta, timezone

from shared.utils import matched_control as mc

DAYS = [date(2026, 9, 1) + timedelta(days=i) for i in range(10)]
AT = datetime(2026, 9, 6, 20, 30, tzinfo=timezone.utc)                     # after the 6 Sep open: the entry session is 7 Sep


def _series(move: float):
    closes = [100.0] * 10
    closes[5] = 100.0 * (1 + move)                                            # the last completed session before entry (6 Sep)
    return (DAYS, [100.0] * 10, closes)


SPY = {d: 100.0 for d in DAYS}


def test_own_move_is_the_last_session_before_entry_net_of_spy():
    assert abs(mc.own_move(_series(0.04), SPY, AT) - 0.04) < 1e-12
    assert mc.own_move(([date(2026, 9, 7)], [1.0], [1.0]), SPY, AT) is None   # no bar before the entry session
    assert mc.own_move(_series(-0.04), SPY, AT) > 0                           # absolute


def test_matches_stay_inside_the_band_and_exclude_the_unit():
    moves = {"A": 0.040, "B": 0.044, "C": 0.052, "D": 0.001, "E": 0.036, "ME": 0.040}
    got = mc.matches(0.040, moves, "ME", random.Random(1))
    assert sorted(got) == ["A", "B", "E"]                                     # band 0.01: C and D are outside
    assert len(mc.matches(0.001, {f"x{i}": 0.002 for i in range(50)}, "z", random.Random(1))) == mc.MAX_MATCHES
    assert mc.matches(0.001, {"y": 0.0055}, "z", random.Random(1)) == ["y"]   # the 0.005 floor for tiny moves


def test_excess_needs_enough_matched_controls():
    bars = {f"S{i}": _series(0.04) for i in range(8)}
    bars["ME"] = _series(0.04)
    moves = {t: mc.own_move(s, SPY, AT) for t, s in bars.items()}
    spy_by_day = {d: (100.0, 100.0) for d in DAYS}

    def ratio(days, opens, closes, spy, at, k):
        return (2.0, 0.0) if closes is bars["ME"][2] else (1.5, 0.0)

    x = mc.excess_for_unit("ME", AT, 1, bars, spy_by_day, SPY, moves, random.Random(1), ratio=ratio)
    assert abs(x - 0.5) < 1e-12
    few = {k: v for k, v in moves.items() if k in ("ME", "S0", "S1")}
    assert mc.excess_for_unit("ME", AT, 1, bars, spy_by_day, SPY, few, random.Random(1), ratio=ratio) is None
    assert mc.excess_for_unit("NOBARS", AT, 1, bars, spy_by_day, SPY, moves, random.Random(1), ratio=ratio) is None


def test_halves_split_by_date():
    per = {date(2026, 9, 1) + timedelta(days=i): float(i) for i in range(4)}
    assert mc.halves(per) == (0.5, 2.5)
