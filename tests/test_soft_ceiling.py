"""The soft ceiling: ranks the extremes without moving any event across an alert cut."""
from pathlib import Path

from services.enrichment.enrichers.tradfi import _options_premium_score, OPTIONS_PREMIUM_REFERENCE_USD
from shared.utils.score_resolution import ALERT_CUTS
from shared.utils.soft_ceiling import KNEE, TOP, soft_ceiling

ROOT = Path(__file__).resolve().parents[1]
GRID = [i / 1000 for i in range(0, 1601)]


def test_unchanged_below_the_knee_and_increasing_above_it():
    assert all(soft_ceiling(v) == v for v in GRID if v <= KNEE)
    values = [soft_ceiling(v) for v in GRID]
    assert all(b > a for a, b in zip(values, values[1:]))
    assert max(values) < TOP
    assert soft_ceiling(float("inf")) == TOP and soft_ceiling(float("nan")) == 0.0


def test_no_event_crosses_a_cut_against_the_old_hard_ceiling():
    for v in GRID:
        old, new = min(TOP, v), soft_ceiling(v)
        assert new <= old + 1e-12
        assert all((old >= c) == (new >= c) for c in ALERT_CUTS)


def test_larger_premiums_past_the_reference_still_rank():
    a, b, c = (_options_premium_score(OPTIONS_PREMIUM_REFERENCE_USD * k) for k in (1, 2, 5))
    assert KNEE <= a < b < c < TOP


def test_the_headline_floors_use_it_and_no_longer_hard_cut():
    news = (ROOT / "services/enrichment/enrichers/news.py").read_text(encoding="utf-8")
    assert "soft_ceiling(max(0.85, anomaly + 0.40))" in news and "soft_ceiling(max(0.80, anomaly + 0.35))" in news
    assert "min(FALLBACK_MAX_SCORE, max(0.8" not in news


def test_sanctions_and_threat_keep_their_floors_and_order():
    def sanctions(a):
        return soft_ceiling(max(0.85, a + 0.40))

    def threat(a):
        return soft_ceiling(max(0.80, a + 0.35))

    assert sanctions(0.1) == 0.85 and threat(0.1) == 0.80
    assert threat(0.65) < threat(0.8) < threat(0.99)
    assert threat(sanctions(0.3)) < threat(sanctions(0.9))
