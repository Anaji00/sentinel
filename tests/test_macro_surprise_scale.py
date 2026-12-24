"""24 Dec 2026: one absolute cut-off scored a one-person miss on jobless claims as significant."""
import pytest

from shared.utils import macro_surprise as ms
from tests.collection_fakes import load

cal = load("services/collector-macro/economic_calendar.py", "economic_calendar_scale_test")
fred = cal.fred


def _score(indicator, actual, forecast, scale):
    return cal.EconomicCalendarCollector().compute_surprise(indicator, actual, forecast, None, scale)[3]


def test_the_size_is_judged_in_the_indicators_own_units():
    assert _score("JOBLESS_CLAIMS", 220_001, 220_000, 8_000) == ms.IN_LINE_SCORE
    assert _score("JOBLESS_CLAIMS", 245_000, 220_000, 8_000) == 0.90
    assert _score("NFP", 120, 115, 70) == ms.IN_LINE_SCORE
    assert _score("UNEMPLOYMENT", 4.6, 4.3, 0.1) == 0.90


def test_nothing_is_significant_without_a_scale():
    assert _score("NFP", 300, 100, None) < 0.70
    assert _score("JOBLESS_CLAIMS", 220_001, 220_000, None) == ms.IN_LINE_SCORE


def test_a_change_from_zero_is_still_a_change():
    assert _score("CURVE_10Y2Y", 0.30, 0.0, 0.15) == 0.75


def test_the_scale_comes_from_past_releases_and_leaves_out_the_one_measured():
    claims = next(s for s in fred.FRED_SERIES if s.indicator == "JOBLESS_CLAIMS")
    values = [400_000] + [220_000 + (4_000 if i % 2 else 0) for i in range(20)]
    obs = [{"date": f"2026-{12 - i // 4:02d}-{28 - 7 * (i % 4):02d}", "value": str(v)} for i, v in enumerate(values)]
    assert fred.release_scale(claims, obs) == pytest.approx(4_000 * ms.MAD_TO_SIGMA)
    assert fred.release_scale(claims, obs[:6]) is None


def test_a_rounded_series_that_often_does_not_move_still_has_a_scale():
    assert ms.typical_change([0.0] * 8 + [0.1] * 4) == pytest.approx(0.4 / 12)
    assert ms.typical_change([0.0] * 12) is None


def test_a_quarter_point_policy_change_is_significant():
    target = next(s for s in fred.FRED_SERIES if s.series_id == "DFEDTARU")
    assert _score("FOMC_RATE_DECISION", 3.75, 4.0, fred.release_scale(target, [])) == 0.75


@pytest.mark.parametrize("series", fred.FRED_CONTEXT_SERIES, ids=lambda s: s.indicator)
def test_an_announced_market_move_stays_significant(series):
    assert _score(series.indicator, 1.0 + series.move, 1.0, series.move / fred.NOTABLE_SIGMAS) >= 0.75
