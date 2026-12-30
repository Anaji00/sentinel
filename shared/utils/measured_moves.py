"""What followed moves and filings like the one a stock just had, from the platform's own prices. No I/O.

Every figure is from `scripts/study_price_base_rates.py`, run 26 Dec 2026 over 7,531 stocks from 2016 to 24 Dec 2026, and is printed in
"reports/Price pattern base rates pre-registration - 26 Dec.md"; tests/test_measured_moves.py holds the two together. The figures are averages over
the next 20 sessions, so they describe a group and are no forecast for one stock. Shown on the stock page only: no score, alert or prompt reads them."""
from __future__ import annotations

import bisect
import math
from datetime import date, datetime, timedelta
from typing import Any, Dict, List, Mapping, NamedTuple, Optional, Sequence
from zoneinfo import ZoneInfo

_NY = ZoneInfo("America/New_York")

ANY_FELL = 46.8                         # % of all stock-days that were lower 20 sessions later
MIN_PRICE, MIN_DOLLARS = 5.0, 5e6       # the floors the study counted above; a smaller stock gets no figure
GAP, DAY_MOVE = 0.05, 0.15
RECENT_SESSIONS = 5
SALE_DAYS = 30                          # calendar days that cover the 20 sessions measured
# The longest a notice comes after the end of the period its report covers: due in at most 45 or 90 days, plus the day the notice has. The
# next older report's period ends at least 90 days earlier.
OLDEST_PERIOD = {"10-Q": 75, "10-K": 120}
WILD_DAILY_VOL, WILD_MULTIPLE = 0.08, 0.68


class Rate(NamedTuple):
    cases: int
    fell: float                         # % lower 20 sessions later
    against_alike: float                # mean % against stocks that had been as volatile
    reliable: bool                      # passed the bar registered before the count


GAPS: Dict[str, Rate] = {
    "up, earnings": Rate(10_669, 45.1, 0.19, False),
    "up, other filing": Rate(2_776, 52.8, -2.78, True),
    "up, no filing": Rate(36_710, 50.5, -2.47, True),
    "down, earnings": Rate(10_048, 50.3, -0.03, False),
    "down, other filing": Rate(2_541, 53.7, -3.31, True),
    "down, no filing": Rate(34_365, 48.1, -3.55, True),
}
DAYS: Dict[str, Rate] = {"up": Rate(15_219, 54.4, -4.85, True), "down": Rate(13_051, 53.3, -5.28, True)}
SHARE_SALE = Rate(3_179, 55.3, -2.09, True)

_CAUSE = {"earnings": "with an earnings release", "other filing": "with a company filing other than earnings", "no filing": "with no company filing"}


def _num(value: Any) -> float:
    try:
        return float(value) if value is not None and not isinstance(value, bool) else math.nan
    except (TypeError, ValueError):
        return math.nan


def _day(value: Any) -> Optional[date]:
    if isinstance(value, datetime):
        return value.date()
    return value if isinstance(value, date) else None


def _on(day: date) -> str:
    return f"{day.day} {day:%B}"


def _outcome(rate: Rate) -> str:
    lower = f"{rate.fell:.0f}% of the time the stock was lower 20 trading days later, against {ANY_FELL:.0f}% for any stock"
    if not rate.reliable:
        return f"{lower}, and on average it did no better or worse than stocks that swing as much."
    return f"{lower}, and on average it trailed stocks that swing as much by {abs(rate.against_alike):.1f}%."


def move_cause(day: date, sessions: Sequence[date], filings: Sequence[Mapping[str, Any]], read_until: Optional[datetime]) -> Optional[str]:
    """earnings, other filing or no filing, for the session `day`; None when the filings were not read up to its close. A filing belongs to the first
    session whose close comes after it, as in the study."""
    found: set = set()
    for f in filings:
        at = f.get("filed_at")
        if not isinstance(at, datetime):
            continue
        ny = at.astimezone(_NY)
        filed = ny.date() if ny.hour < 16 else ny.date() + timedelta(days=1)
        i = bisect.bisect_left(sessions, filed)
        if i < len(sessions) and sessions[i] == day:
            found |= {str(x) for x in f.get("items") or ()} or {"other"}
    if found:
        return "earnings" if "2.02" in found else "other filing"
    if read_until is None or read_until < datetime(day.year, day.month, day.day, 16, tzinfo=_NY):
        return None
    return "no filing"


def _tradable(bars: Sequence[Mapping[str, Any]], i: int) -> bool:
    dollars = [_num(b.get("close")) * _num(b.get("volume")) for b in bars[max(0, i - 20):i]]
    return len(dollars) == 20 and _num(bars[i - 1].get("close")) >= MIN_PRICE and sum(dollars) / 20.0 >= MIN_DOLLARS


def _split_like(ratio: float) -> bool:
    """An open almost exactly a split multiple away from the close before it is a split the prices have not been corrected for."""
    r = ratio if ratio >= 1.0 else 1.0 / ratio
    return r > 1.25 and any(abs(r / m - 1.0) < 0.01 for m in (1.5, 2, 3, 4, 5, 6, 7, 8, 10, 12, 15, 20, 25, 30, 40, 50, 100))


def big_move(bars: Sequence[Mapping[str, Any]], filings: Sequence[Mapping[str, Any]] = (), read_until: Optional[datetime] = None) -> Optional[str]:
    """The newest large move of the last RECENT_SESSIONS sessions and what usually followed such moves, or None. `bars` are oldest first;
    `read_until` is when the platform last read any company's filing."""
    days = [_day(b.get("day")) for b in bars]
    if any(d is None for d in days):
        return None
    sessions: List[date] = [d for d in days if d is not None]
    for i in range(len(bars) - 1, max(20, len(bars) - 1 - RECENT_SESSIONS), -1):
        before, opened, closed = _num(bars[i - 1].get("close")), _num(bars[i].get("open")), _num(bars[i].get("close"))
        if not (before > 0 and opened > 0 and closed > 0) or not _tradable(bars, i) or (sessions[i] - sessions[i - 1]).days > 5:
            continue
        if opened / before > 4.0 or _split_like(opened / before):
            continue
        gap, moved = opened / before - 1.0, closed / before - 1.0
        cause = move_cause(sessions[i], sessions, filings, read_until)
        if abs(gap) >= GAP and cause is not None:
            side = "up" if gap > 0 else "down"
            rate = GAPS[f"{side}, {cause}"]
            return (f"Opened {abs(gap) * 100:.0f}% {'higher' if gap > 0 else 'lower'} on {_on(sessions[i])}, {_CAUSE[cause]}. After {rate.cases:,} such "
                    f"openings since 2016, {_outcome(rate)}")
        if abs(moved) >= DAY_MOVE:
            side = "up" if moved > 0 else "down"
            rate = DAYS[side]
            return (f"{'Rose' if moved > 0 else 'Fell'} {abs(moved) * 100:.0f}% on {_on(sessions[i])}. After {rate.cases:,} days this large since 2016, "
                    f"{_outcome(rate)}")
    return None


def share_sale(filings: Sequence[Mapping[str, Any]], today: date, bars: Sequence[Mapping[str, Any]] = ()) -> Optional[str]:
    """A warning when the company reported selling shares privately (8-K item 3.02) in the last 20 sessions or so, or None. One filed with an
    earnings release is left out, as in the study. A stock under the study's floors, or without prices, gets the fact and no figure."""
    dates = [f["filed_at"].astimezone(_NY).date() for f in filings
             if isinstance(f.get("filed_at"), datetime) and "3.02" in (f.get("items") or ()) and "2.02" not in (f.get("items") or ())]
    recent = [d for d in dates if 0 <= (today - d).days <= SALE_DAYS]
    if not recent:
        return None
    said = f"The company reported selling new shares privately on {_on(max(recent))}."
    if not bars or not _tradable(bars, len(bars)):
        return f"{said} The stock is too small, or its prices are missing, to say what usually follows."
    return f"{said} After {SHARE_SALE.cases:,} such filings, {_outcome(SHARE_SALE)}"


def _report_after(notice: date, form: str, reports: Sequence[Mapping[str, Any]]) -> Optional[date]:
    """When the report a notice was about came in, from `reports` (form, filed, period_end), or None if it was not read. The period says which
    report it is, so an older one that comes in late, or an amendment of it, is not taken for this one."""
    kind = form.upper().removeprefix("NT ").strip()
    longest = OLDEST_PERIOD.get(kind)
    if longest is None:
        return None
    filed = [f for r in reports if str(r.get("form") or "").upper() in (kind, f"{kind}T") and (f := _day(r.get("filed"))) is not None
             and (end := _day(r.get("period_end"))) is not None and f >= notice and 0 < (notice - end).days <= longest]
    return min(filed, default=None)


def late_notice(notices: Sequence[Mapping[str, Any]], today: date, reports: Sequence[Mapping[str, Any]] = ()) -> Optional[str]:
    """Whether a company that just said its report will be late has said so before, from the stored notices, and whether the report has come since.
    None without a notice in 90 days."""
    forms = {d: str(n.get("form") or "") for n in notices if (d := _day(n.get("filed_date"))) is not None and d <= today}
    dates = sorted(forms)
    if not dates or (today - dates[-1]).days > 90:
        return None
    said = f"The company told the SEC on {_on(dates[-1])} that a report would be late."
    came = _report_after(dates[-1], forms[dates[-1]], reports)
    said += f" It filed the report on {_on(came)}." if came else " We have no record of it being filed since, which can take a few days to reach us."
    if len(dates) == 1:
        return f"{said} No earlier notice is in our records."
    return f"{said} That was notice number {len(dates)} in our records, which go back to {dates[0]:%B %Y} for this company."


def daily_volatility(closes: Sequence[Any]) -> Optional[float]:
    """Standard deviation of the last 60 daily log returns, the measure the swing was graded by, or None with fewer."""
    prices = [_num(c) for c in closes][-61:]
    if len(prices) < 61 or not all(p > 0 for p in prices):
        return None
    r = [math.log(b / a) for a, b in zip(prices, prices[1:])]
    mean = sum(r) / len(r)
    return math.sqrt(sum((x - mean) ** 2 for x in r) / (len(r) - 1))


def swing_multiple(daily_vol: Optional[float]) -> float:
    """What to multiply a five-day swing worked out from past prices by. Only stocks moving over 8% a day needed one: 81.5% of their closes
    ended inside the raw swing, where 68% should."""
    return WILD_MULTIPLE if daily_vol is not None and daily_vol > WILD_DAILY_VOL else 1.0
