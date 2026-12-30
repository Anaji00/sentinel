"""
shared/utils/yardstick.py

What the practice account should be judged against since it went to 100% buys and 40% shorts (owner, 1 Dec 2026). The book now moves with the
market, so a gain in a rising market is mostly the market. Two benchmarks carry that risk: SPY times the book's net dollar size (about 0.6), and
SPY times the beta the replay fitted for 100/40 (0.72, reports/Decision - 100-40 sizing - 1 Dec.md). Only what is left over either is the picks.

A benchmark here is that share of SPY's move each session with the rest in cash earning nothing. Dividends, borrow and fees are not adjusted.

A third benchmark (4 Dec 2026) uses the beta the account was expected to carry over each interval, because that beta moves with the picks
(1.22 for the 29 Oct picks at these sizes, 0.61 for the 1 Dec ones): the positions recorded as filled up to the interval's first day, priced
and measured against SPY on bars strictly before that day, so nothing from the interval itself is used. Positions are rebuilt from the order
record, so a split or a trade made outside the trader is not seen.

Pure: the trader's daily (day, equity, SPY close) records, its fills and daily closes in; totals out.
"""
from __future__ import annotations

from datetime import date, timedelta
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

from shared.utils.book_exposure import beta_and_vol, daily_returns

SINCE = date(2026, 12, 1)            # the first session at 100/40
REPLAY_BETA = 0.72
# spy_at_equity on rows up to this day was filled afterwards from SPY's stored minute bars (code reviewer, approved by the owner, 4 Dec 2026): close
# to the moment the account was read, not the same read. Rows from 7 Dec are real reads.
SPY_BACKFILLED_THROUGH = date(2026, 12, 4)
# A handful of sessions cannot separate skill from luck; below this the page says so.
READABLE_SESSIONS = 63
BETA_WINDOW_DAYS = 260               # calendar days of closes behind each beta, as the exposure report
MIN_BETA_COVERAGE = 0.95             # share of held names that must have a price and a beta, else the interval has no expected beta
FILLS_SQL = "SELECT day, symbol, side, filled_qty FROM auto_trade_orders WHERE portfolio = $1 AND filled_qty > 0 AND status <> 'duplicate' ORDER BY day"
CLOSES_SQL = "SELECT ticker, day, close FROM daily_bars WHERE ticker = ANY($1::text[]) AND day >= $2::date AND close > 0"

# The last record before `since` is the starting point, and every record from `since` on is a session. spy_at_equity (SPY's latest trade read by
# the same run that read the account, agreed with the code reviewer 4 Dec) is read through to_jsonb, so the query also works before the column exists.
EQUITY_SQL = """
    SELECT day, equity, spy_close, (to_jsonb(t) ->> 'spy_at_equity')::float8 AS spy_at_equity FROM auto_trade_equity t
    WHERE portfolio = $1 AND day >= COALESCE((SELECT max(day) FROM auto_trade_equity WHERE portfolio = $1 AND day < $2::date), $2::date)
    ORDER BY day
"""


def _day(value: Any) -> date:
    return value if isinstance(value, date) else date.fromisoformat(str(value)[:10])


Record = Tuple[date, float, float, Optional[float]]      # day, equity, SPY previous close, SPY when the equity was read


def _good(rows: Sequence[Sequence[Any]]) -> Tuple[List[Record], int]:
    good: List[Record] = []
    skipped = 0
    for row in rows:
        day, equity, spy = row[0], row[1], row[2]
        at_equity = row[3] if len(row) > 3 else None
        if equity and spy and float(equity) > 0 and float(spy) > 0:
            good.append((_day(day), float(equity), float(spy), float(at_equity) if at_equity and float(at_equity) > 0 else None))
        else:
            skipped += 1
    return good, skipped


def positions_after(
    fills: Sequence[Tuple[Any, str, str, float]],
    day: date,
    splits: Optional[Mapping[str, Sequence[Tuple[Any, float]]]] = None,
    *,
    retroactive: bool = False,
) -> Dict[str, float]:
    """Signed shares per name from every recorded fill up to and including `day`, adjusted for splits; names that net to nothing are dropped."""
    held: Dict[str, float] = {}
    for d, symbol, side, qty in fills:
        fill_day = _day(d)
        if fill_day <= day and qty:
            sym = str(symbol).upper()
            q = float(qty) if str(side).lower() == "buy" else -float(qty)
            if splits:
                for ex, ratio in splits.get(sym, ()):
                    ex_day = _day(ex)
                    if ratio and float(ratio) > 0 and fill_day < ex_day and (retroactive or ex_day <= day):
                        q *= float(ratio)
            held[sym] = held.get(sym, 0.0) + q
    return {s: q for s, q in held.items() if abs(q) > 1e-3}


def expected_beta(positions: Mapping[str, float], closes: Mapping[str, Mapping[date, float]], equity: float, day: date) -> Dict[str, Any]:
    """The account's expected beta as it stood on `day`: the sum over held names of (shares x last close / equity) x the name's beta, from
    closes strictly before `day`. None when fewer than MIN_BETA_COVERAGE of the names have a price and a beta. No position is a beta of 0."""
    if not positions:
        return {"beta": 0.0, "names": 0, "measured": 0}
    start = day - timedelta(days=BETA_WINDOW_DAYS)

    def before(ticker: str) -> Dict[date, float]:
        return {d: c for d, c in closes.get(ticker, {}).items() if start <= d < day}

    spy = daily_returns(before("SPY"))
    total, measured = 0.0, 0
    for symbol, qty in positions.items():
        own = before(symbol)
        beta, _ = beta_and_vol(daily_returns(own), spy)
        if beta is None or equity <= 0:
            continue
        total += qty * own[max(own)] / equity * beta
        measured += 1
    ok = measured / len(positions) >= MIN_BETA_COVERAGE
    return {"beta": round(total, 4) if ok else None, "names": len(positions), "measured": measured}


def interval_betas(
    rows: Sequence[Sequence[Any]],
    fills: Sequence[Tuple[Any, str, str, float]],
    closes: Mapping[str, Mapping[date, float]],
    since: date,
    splits: Optional[Mapping[str, Sequence[Tuple[Any, float]]]] = None,
) -> Dict[date, Optional[float]]:
    """{the interval's last day: the beta expected at its first day} for every pair of good records ending on or after `since`."""
    good, _ = _good(rows)
    return {end[0]: expected_beta(positions_after(fills, start[0], splits=splits, retroactive=True), closes, start[1], start[0])["beta"]
            for start, end in zip(good, good[1:]) if end[0] >= since}


def compare(rows: Sequence[Sequence[Any]], since: date, net: float, replay_beta: float = REPLAY_BETA,
            betas: Optional[Mapping[date, Optional[float]]] = None) -> Dict[str, Any]:
    """Totals from the record before `since` to the newest. A session without both an account value and a SPY close is skipped and counted;
    the next good session is measured from the last good one, so no move is lost. The expected-beta benchmark and the account beside it
    cover only the intervals that have a beta; the others are counted in `beta_missing`.

    SPY's move over an interval is taken from the readings made with the account value when both ends have one, else from the stored previous
    closes (which lag the account value by most of a session); the two are counted in `spy_timed` and `spy_from_close`. `spy_approximate` is how
    many of the timed intervals start on a backfilled row."""
    good, skipped = _good(rows)
    out: Dict[str, Any] = {"since": since.isoformat(), "net_size": round(float(net), 4), "replay_beta": replay_beta, "sessions": 0,
                           "skipped": skipped, "readable_after": READABLE_SESSIONS, "account": None, "spy": None, "matched": None,
                           "replay_matched": None, "over_matched": None, "over_replay_matched": None, "last_day": None, "series": [],
                           "expected_beta": None, "beta_sessions": 0, "beta_missing": 0, "beta_matched": None, "beta_account": None,
                           "over_beta_matched": None, "spy_timed": 0, "spy_from_close": 0, "spy_approximate": 0}
    if len(good) < 2 or good[0][0] >= since:
        return out                      # no starting point from before the change, or nothing after it
    account = market = matched = fitted = by_beta = beside = 1.0
    used = missing = timed = approximate = 0
    latest: Optional[float] = None
    series: List[Dict[str, Any]] = []
    for (first, e0, s0, a0), (day, e1, s1, a1) in zip(good, good[1:]):
        if day < since:
            continue
        if a0 is not None and a1 is not None:
            move, timed = a1 / a0 - 1.0, timed + 1
            approximate += first <= SPY_BACKFILLED_THROUGH
        else:
            move = s1 / s0 - 1.0
        account *= e1 / e0
        market *= 1.0 + move
        matched *= 1.0 + net * move
        fitted *= 1.0 + replay_beta * move
        beta = (betas or {}).get(day)
        if beta is None:
            missing += 1
        else:
            used, latest = used + 1, beta
            by_beta *= 1.0 + beta * move
            beside *= e1 / e0
        series.append({"day": day.isoformat(), "account": account - 1.0, "matched": matched - 1.0, "replay_matched": fitted - 1.0,
                       "beta": beta, "beta_matched": None if beta is None else by_beta - 1.0})
    if series:
        out.update(sessions=len(series), account=account - 1.0, spy=market - 1.0, matched=matched - 1.0, replay_matched=fitted - 1.0,
                   over_matched=account - matched, over_replay_matched=account - fitted, last_day=series[-1]["day"], series=series,
                   beta_sessions=used, beta_missing=missing, spy_timed=timed, spy_from_close=len(series) - timed, spy_approximate=approximate)
        if used:
            out.update(expected_beta=latest, beta_matched=by_beta - 1.0, beta_account=beside - 1.0, over_beta_matched=beside - by_beta)
    return out


__all__ = ["BETA_WINDOW_DAYS", "CLOSES_SQL", "EQUITY_SQL", "FILLS_SQL", "MIN_BETA_COVERAGE", "READABLE_SESSIONS", "REPLAY_BETA", "SINCE",
           "compare", "expected_beta", "interval_betas", "positions_after"]
