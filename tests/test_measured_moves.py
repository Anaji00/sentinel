"""The stock page's sentences on what followed moves like the latest one: the figures are the report's, and a gap in the data gives no sentence."""
import re
from datetime import date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest

from shared.db import TimescaleClient
from shared.utils import measured_moves as mm
from shared.utils import stock_signals as ss
from shared.utils import user_intel as ui

NY = ZoneInfo("America/New_York")
REPORT = Path(__file__).parents[1] / "reports" / "Price pattern base rates pre-registration - 26 Dec.md"
LAST = date(2026, 12, 24)


def _rows() -> dict:
    out = {}
    for line in REPORT.read_text(encoding="utf-8").splitlines():
        cells = [c.strip() for c in line.strip("|").split("|")]
        if len(cells) >= 5 and re.fullmatch(r"[\d,]+", cells[1]):
            out.setdefault(cells[0], (int(cells[1].replace(",", "")), float(cells[2].rstrip("%")), float(cells[3].rstrip("%"))))
    return out


def test_every_figure_is_the_one_in_the_report() -> None:
    rows = _rows()
    names = {"up, earnings": "Gap up 5%+, earnings", "up, other filing": "Gap up 5%+, other 8-K", "up, no filing": "Gap up 5%+, no 8-K",
             "down, earnings": "Gap down 5%+, earnings", "down, other filing": "Gap down 5%+, other 8-K", "down, no filing": "Gap down 5%+, no 8-K"}
    pairs = [(mm.GAPS[k], rows[v]) for k, v in names.items()]
    pairs += [(mm.DAYS["up"], rows["Day up 15%+"]), (mm.DAYS["down"], rows["Day down 15%+"]), (mm.SHARE_SALE, rows["3.02 unregistered share sale"])]
    assert set(names) == set(mm.GAPS)
    for rate, row in pairs:
        assert tuple(rate[:3]) == row
    assert f"| Any stock | 5.85M | {mm.ANY_FELL}% |" in REPORT.read_text(encoding="utf-8")


def _bars(opened: float = 100.0, closed: float = 100.0, price: float = 100.0, volume: float = 1e6, n: int = 30, later: int = 0) -> list:
    days, d = [], LAST
    while len(days) < n:
        if d.weekday() < 5:
            days.append(d)
        d -= timedelta(days=1)
    days.reverse()
    bars = [{"day": d, "open": price, "close": price, "volume": volume} for d in days]
    bars[-1 - later].update(open=opened, close=closed)
    for b in bars[n - later:]:
        b.update(open=closed, close=closed)
    return bars


def _filed(hour: int, items: list, day: date = LAST) -> dict:
    return {"filed_at": datetime(day.year, day.month, day.day, hour, tzinfo=NY), "items": items}


READ = datetime(2026, 12, 24, 18, tzinfo=NY)


def test_a_gap_is_told_by_its_cause() -> None:
    bars = _bars(110, 112)
    none = mm.big_move(bars, [], READ)
    assert "Opened 10% higher on 24 December, with no company filing" in none and "36,710" in none and "trailed" in none and "2.5%" in none
    earned = mm.big_move(bars, [_filed(8, ["2.02", "9.01"])], READ)
    assert "earnings release" in earned and "no better or worse" in earned
    assert "other than earnings" in mm.big_move(bars, [_filed(8, ["1.01"])], READ)
    assert "Opened 10% lower" in mm.big_move(_bars(90, 91), [], READ)


def test_a_filing_belongs_to_the_first_session_that_closes_after_it() -> None:
    bars = _bars(110, 112)
    assert "earnings release" in mm.big_move(bars, [_filed(17, ["2.02"], date(2026, 12, 23))], READ), "after the close before"
    assert "no company filing" in mm.big_move(bars, [_filed(17, ["2.02"])], READ), "after this close: it did not cause this gap"


def test_filings_not_read_are_not_no_filing() -> None:
    assert mm.big_move(_bars(110, 112), [], None) is None
    assert mm.big_move(_bars(110, 112), [], datetime(2026, 12, 24, 12, tzinfo=NY)) is None
    assert "Rose 20%" in mm.big_move(_bars(110, 120), [], None), "the day's move needs no cause"


def test_only_what_the_study_counted_gets_a_figure() -> None:
    assert mm.big_move(_bars(103, 104), [], READ) is None
    assert mm.big_move(_bars(4.4, 4.5, price=4.0, volume=1e8), [], READ) is None, "under $5"
    assert mm.big_move(_bars(110, 112, volume=1e4), [], READ) is None, "too little trading"
    assert mm.big_move(_bars(50, 50), [], READ) is None, "a 2-for-1 split the prices were not corrected for"
    assert mm.big_move(_bars(110, 112, later=4), [], READ)
    assert mm.big_move(_bars(110, 112, later=5), [], READ) is None, "older than a week"
    assert mm.big_move([{"close": 1.0, "volume": 1.0}] * 30, [], READ) is None and mm.big_move([], [], READ) is None


def test_a_private_share_sale_warns_for_twenty_sessions() -> None:
    today = LAST
    said = mm.share_sale([_filed(9, ["3.02"], date(2026, 12, 10))], today)
    assert "10 December" in said and "3,179" in said and "2.1%" in said
    assert mm.share_sale([_filed(9, ["3.02"], date(2026, 11, 20))], today) is None
    assert mm.share_sale([_filed(9, ["3.02", "2.02"])], today) is None, "left out of the count"
    assert mm.share_sale([_filed(9, ["1.01"])], today) is None


def test_a_late_notice_says_whether_there_were_others() -> None:
    row = lambda *d: {"filed_date": date(*d)}  # noqa: E731
    assert "No earlier notice is in our records" in mm.late_notice([row(2026, 12, 1)], LAST)
    again = mm.late_notice([row(2026, 12, 1), row(2025, 5, 16), row(2024, 3, 1), row(2024, 3, 1)], LAST)
    assert "notice number 3" in again and "March 2024" in again
    assert mm.late_notice([row(2026, 5, 16)], LAST) is None and mm.late_notice([], LAST) is None


def test_only_the_wildest_stocks_have_their_swing_cut() -> None:
    wild = [100.0 * (1.1 if i % 2 else 1.0) for i in range(65)]
    assert mm.daily_volatility(wild) > 0.08 and mm.swing_multiple(mm.daily_volatility(wild)) == 0.68
    assert mm.swing_multiple(mm.daily_volatility([100.0 + i % 2 for i in range(65)])) == 1.0
    assert mm.daily_volatility(wild[:40]) is None and mm.swing_multiple(None) == 1.0
    full, cut = (ss.compute_regime_conditioned_move_band("X", realized_vol_pct=150.0, past_multiple=m) for m in (1.0, 0.68))
    assert cut["expected_upside_pct"] == pytest.approx(full["expected_upside_pct"] * 0.68, abs=0.01) and cut["drivers"] and not full["drivers"]
    options_only = [ss.compute_regime_conditioned_move_band("X", atm_iv_pct=150.0, past_multiple=m)["expected_upside_pct"] for m in (1.0, 0.68)]
    assert options_only[0] == options_only[1], "the options' own part is not measured"


def test_past_crises_carry_no_unsourced_returns_and_reach_the_digest() -> None:
    found = ui.match_historical_precedents(active_playbook_ids=["hormuz_maritime_escalation"])
    assert found and all("%" not in item["historical_pattern"] for item in ui._HISTORICAL_PRECEDENTS)
    assert all(p["basis"] == ui.PRECEDENT_BASIS for p in found)
    top = ui.synthesize_intelligence_digest(historical_precedents=found)["top_historical_analog"]
    assert top["event"] and top["historical_outcome"], "the digest read keys the match never wrote"


class _Db:
    def __init__(self, bars: list, filed: list) -> None:
        self.bars, self.filed = bars, filed

    async def query(self, sql: str, *args: object) -> list:
        if "FROM daily_bars WHERE ticker = $1" in sql:
            return list(reversed(self.bars))
        if "eight_k_filings" in sql:
            return [TimescaleClient._sanitize_row(None, r) for r in self.filed]          # times as text, as the live database layer returns them
        return []


class _Redis:
    async def get(self, _key: str) -> None:
        return None


@pytest.mark.asyncio
async def test_the_page_carries_them_for_companies_only(monkeypatch: pytest.MonkeyPatch) -> None:
    from services.api_gateway.routes import intel_hub

    kinds = {"ACME": "stock", "FUND": "fund"}

    async def _kinds(_raw: object) -> dict:
        return kinds

    monkeypatch.setattr(intel_hub, "load_asset_kinds", _kinds)
    db = _Db(_bars(110, 112), [{"newest": READ, "filed_at": READ.replace(hour=8), "items": ["Item 2.02"]}])

    async def notes(ticker: str, using: object = db) -> list:
        return (await intel_hub.get_stock_signals(ticker, db=using, redis=_Redis(), _user={}))["measured_notes"]

    assert len(await notes("ACME")) == 1 and "earnings release" in (await notes("ACME"))[0]
    just_sold = datetime.now(NY) - timedelta(days=2)
    sale = _Db(_bars(100, 100), [{"newest": just_sold, "filed_at": just_sold, "items": ["Item 3.02"]}])
    assert "selling new shares privately" in (await notes("ACME", sale))[0]
    assert await notes("FUND") == []
    assert await notes("ACME", _Db(_bars(110, 112), [])) == [], "the filings could not be read"
    kinds.clear()
    assert await notes("ACME") == [], "no asset list, so a fund could not be told from a company"
