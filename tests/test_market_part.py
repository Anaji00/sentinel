"""The practice account's result with the market's part taken out (26 Dec 2026)."""
import asyncio
import random
import re
from datetime import date, timedelta
from pathlib import Path

import pytest

from shared.utils import market_part as mp


def _rows(moves, start=date(2026, 12, 2)):
    rows = [{"day": start, "net_equity": 100_000.0, "spy_at_equity": 700.0, "complete": True}]
    for i, (market, account) in enumerate(moves):
        last = rows[-1]
        rows.append({"day": start + timedelta(days=i + 1), "net_equity": last["net_equity"] * (1 + account),
                     "spy_at_equity": last["spy_at_equity"] * (1 + market), "complete": True})
    return rows


def _days(n, seed, follows=0.7, extra=0.0, noise=0.006):
    rng = random.Random(seed)
    return [(m := rng.gauss(0.0004, 0.01), follows * m + extra + rng.gauss(0, noise)) for _ in range(n)]


def test_an_account_that_only_follows_the_market_has_nothing_left() -> None:
    got = mp.market_part(_rows([(m, 0.7 * m) for m, _ in _days(30, 1)]))
    assert got["follows"] == pytest.approx(0.7, abs=0.005) and got["rest_pct"] == pytest.approx(0, abs=0.1)
    assert got["account_pct"] == pytest.approx(got["market_part_pct"] + got["rest_pct"], abs=0.011)


def test_the_range_holds_the_truth_about_95_times_in_100() -> None:
    extra, n = 0.0005, 18
    held = 0
    for seed in range(1500):
        got = mp.market_part(_rows(_days(n, seed, extra=extra)))
        held += got["rest_low_pct"] <= 100 * n * extra <= got["rest_high_pct"]
    assert 0.93 <= held / 1500 <= 0.97


def test_a_month_of_ordinary_results_is_not_called_beyond_luck_but_a_large_steady_gain_is() -> None:
    assert mp.market_part(_rows(_days(20, 3, extra=0.0002)))["beyond_luck"] is False
    assert mp.market_part(_rows(_days(20, 3, extra=0.02)))["beyond_luck"] is True


def test_too_few_days_give_counts_and_no_estimate() -> None:
    assert mp.market_part([]) == {"status": "too_few", "moves": 0, "needed": mp.MIN_MOVES, "first_day": None, "last_day": None}
    got = mp.market_part(_rows(_days(mp.MIN_MOVES - 1, 1)))
    assert got["status"] == "too_few" and got["moves"] == mp.MIN_MOVES - 1 and "rest_pct" not in got
    flat = mp.market_part(_rows([(0.0, 0.01)] * 30))
    assert flat["status"] == "too_few"


def test_a_day_without_a_market_reading_joins_the_next_move() -> None:
    rows = _rows(_days(25, 4))
    whole = mp.market_part(rows)
    rows[7]["spy_at_equity"] = None
    rows[9]["net_equity"] = float("nan")
    got = mp.market_part(rows)
    assert got["moves"] == whole["moves"] - 2 and (got["account_pct"], got["market_pct"]) == (whole["account_pct"], whole["market_pct"])


def test_costs_that_could_not_be_measured_are_said() -> None:
    rows = _rows(_days(20, 5))
    assert mp.market_part(rows)["costs_complete"] is True
    rows[3]["complete"] = False
    assert mp.market_part(rows)["costs_complete"] is False


@pytest.mark.parametrize("df, exact", [(13, 2.1604), (20, 2.0860), (60, 2.0003)])
def test_the_t_quantile(df, exact) -> None:
    assert mp.t_quantile_975(df) == pytest.approx(exact, abs=0.002)


def test_the_route_returns_it_and_a_failed_read_is_null() -> None:
    from services.api_gateway.routes import predictions

    class Db:
        def __init__(self, broken):
            self.broken = broken

        async def query(self, sql, *args):
            if "spy_at_equity" not in sql:
                return []
            if self.broken:
                raise RuntimeError("down")
            assert args[1] == mp.SIZES_SINCE
            return _rows(_days(20, 6))

    assert asyncio.run(predictions.trade_record(db=Db(False), user={}))["market_part"]["status"] == "ok"
    broken = asyncio.run(predictions.trade_record(db=Db(True), user={}))
    assert broken["market_part"] is None and broken["net_equity"] == []


def test_only_the_api_reads_it() -> None:
    root = Path(__file__).resolve().parents[1]
    readers = {p.relative_to(root).as_posix() for d in ("services", "shared") for p in (root / d).rglob("*.py")
               if re.search(r"\bmarket_part\b", p.read_text(encoding="utf-8", errors="ignore"))}
    assert readers == {"shared/utils/market_part.py", "services/api_gateway/routes/predictions.py"}
