"""Build list B1, B2 and B6 (27 Nov 2026): collection gaps, the week by sector, and how widely a story is carried."""

from datetime import date, datetime, timedelta, timezone
from pathlib import Path

from shared.utils.collection_gaps import gaps
from shared.utils.news_corroboration import also_reported_by
from shared.utils.sector_week import sector_week

ROOT = Path(__file__).resolve().parents[1]
T0 = datetime(2026, 11, 26, 0, 0, tzinfo=timezone.utc)


def _at(minute: int) -> datetime:
    return T0 + timedelta(minutes=minute)


def test_a_gap_is_ten_empty_minutes_or_more():
    seen = [_at(m) for m in range(0, 60) if not (10 <= m < 19 or 30 <= m < 45)]
    assert gaps(seen, _at(0), _at(60)) == [(_at(30), _at(45))]


def test_gaps_reach_both_ends_and_an_empty_window_is_one_gap():
    assert gaps([_at(30)], _at(0), _at(60)) == [(_at(0), _at(30)), (_at(31), _at(60))]
    assert gaps([], _at(0), _at(60)) == [(_at(0), _at(60))]


def test_gaps_read_the_text_times_the_database_helper_returns():
    # 27 Nov 2026: the live route answered 503 because every row's time arrived as a string.
    seen = [_at(m).isoformat() for m in range(0, 60) if not 30 <= m < 45]
    assert gaps(seen, _at(0), _at(60)) == [(_at(30), _at(45))]


def test_sector_week_weighs_by_value_and_skips_a_partly_loaded_day():
    d = [date(2026, 11, n) for n in (23, 24, 25)]
    daily = {t: [(d[0], 100.0), (d[1], 100.0 + up)] for t, up in (("A", 1.0), ("B", 1.0), ("C", 5.0), ("D", 0.0))}
    daily["A"].append((d[2], 200.0))
    out = sector_week(daily, {"A": 1e9, "B": 1e9, "C": 2e9, "D": 1e9}, {"A": "Energy", "B": "Energy", "C": "Energy", "D": None})
    assert out == {"days": ["2026-11-24"], "sectors": {"Energy": [3.0]}}
    assert sector_week({}, {}, {}) == {"days": [], "sectors": {}}


def test_similar_headlines_from_other_feeds_are_counted_once_each():
    rows = [
        {"source": "bbc", "headline": "Tanker seized near Strait of Hormuz by Iranian forces"},
        {"source": "reuters", "headline": "Iranian forces seized a tanker near the Strait of Hormuz"},
        {"source": "reuters", "headline": "Iranian forces seize tanker near Strait of Hormuz, seized crew held"},
        {"source": "bbc", "headline": "Central bank holds rates steady as inflation cools"},
        {"source": "ap", "headline": "Storm warning"},
    ]
    got = also_reported_by(rows)
    assert got[0] == ["reuters"] and got[1] == ["bbc"]
    assert got[3] == [] and got[4] == []


def test_the_routes_are_wired_and_gaps_is_not_swallowed_by_a_wildcard():
    api = ROOT / "services" / "api_gateway" / "routes"
    assert "app.include_router(sector_week.router)" in (api / "main.py").read_text(encoding="utf-8")
    assert '@router.get("/gaps")' in (api / "signals.py").read_text(encoding="utf-8")
    assert 'item["also_reported_by"]' in (api / "events.py").read_text(encoding="utf-8")
