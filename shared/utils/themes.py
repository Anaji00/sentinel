"""Themes: baskets that move together for one reason, how unusual today's move is for each, and what followed such moves before.

Built 5 December 2026 after a day the correlation layer said nothing about: semiconductors fell 6% and technology 4% on a report that OpenAI's revenue
had stalled, while gold, healthcare and staples rose, and every alert was about one stock's micro-structure. Pure; no I/O.

A move is measured against the S&P 500 (SPY) and sized in the basket's own usual swing over the past year. The odds are counts of what followed
comparable moves in the stored history, never a model's guess.
"""
from __future__ import annotations

import math
from dataclasses import dataclass
from datetime import date
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

from shared.utils.commodity_links import BARRICK

BENCH = "SPY"


@dataclass(frozen=True)
class Theme:
    key: str
    name: str
    proxy: str                      # the instrument an alert is filed under and graded on
    members: Tuple[str, ...]
    keywords: Tuple[str, ...]       # lower-case words or phrases that tie a headline to the theme


THEMES: Tuple[Theme, ...] = (
    Theme("semis", "AI and semiconductors", "SMH", ("NVDA", "AMD", "AVGO", "TSM", "MU", "ASML", "ARM", "INTC", "SMH"),
          ("openai", "anthropic", "nvidia", "semiconductor", "chip", "chips", "chipmaker", "gpu", "ai spending", "ai trade", "ai stocks",
           "data center", "jensen huang", "tsmc", "broadcom", "micron", "hyperscaler", "ai capex", "ai bubble")),
    Theme("megacap", "Big technology and software", "XLK", ("MSFT", "AAPL", "GOOGL", "AMZN", "META", "ORCL", "CRM", "XLK"),
          ("microsoft", "apple", "google", "alphabet", "amazon", "meta platforms", "oracle", "software", "cloud", "big tech", "mega-cap",
           "openai", "antitrust")),
    Theme("energy", "Oil and energy", "XLE", ("XOM", "CVX", "COP", "OXY", "SLB", "XLE", "USO"),
          ("oil", "crude", "opec", "brent", "refinery", "natural gas", "lng", "hormuz", "pipeline", "energy stocks", "sanctions on russia")),
    Theme("gold", "Gold and precious metals", "GLD", ("GLD", "SLV", "NEM", "AEM", BARRICK),
          ("gold", "silver", "bullion", "precious metals", "safe haven", "central bank buying")),
    Theme("dividend", "Dividend and defensive shares", "SCHD", ("SCHD", "NOBL", "XLP", "PG", "KO", "PEP", "WMT"),
          ("dividend", "consumer staples", "defensive", "payout", "income stocks", "rotation")),
    Theme("health", "Healthcare", "XLV", ("XLV", "LLY", "UNH", "JNJ", "MRK", "ABBV", "PFE"),
          ("drugmaker", "pharma", "fda", "healthcare", "medicare", "obesity drug", "biotech")),
    Theme("banks", "Banks and lenders", "XLF", ("XLF", "JPM", "BAC", "WFC", "C", "GS", "KRE"),
          ("bank", "banks", "lender", "private credit", "loan", "deposit", "credit losses")),
    Theme("rates", "Long government bonds", "TLT", ("TLT", "IEF"),
          ("treasury", "yields", "bond", "rate hike", "rate cut", "federal reserve", "inflation", "fomc")),
    Theme("utilities", "Power and utilities", "XLU", ("XLU", "NEE", "SO", "DUK", "CEG", "VST"),
          ("utility", "utilities", "power demand", "grid", "nuclear", "electricity")),
    Theme("small", "Small companies", "IWM", ("IWM",), ("small caps", "small-cap", "russell 2000")),
    Theme("crypto", "Crypto and crypto shares", "IBIT", ("IBIT", "COIN", "MSTR", "MARA", "RIOT"),
          ("bitcoin", "crypto", "ethereum", "stablecoin", "coinbase", "strategy buys")),
    Theme("defence", "Defence and aerospace", "ITA", ("ITA", "LMT", "RTX", "NOC", "GD", "BA"),
          ("defense", "defence", "pentagon", "missile", "military contract", "nato", "boeing")),
    Theme("travel", "Airlines and travel", "JETS", ("JETS", "DAL", "UAL", "AAL", "LUV"),
          ("airline", "airlines", "travel demand", "jet fuel", "bookings")),
    Theme("housing", "Home builders", "XHB", ("XHB", "DHI", "LEN", "PHM"),
          ("housing", "home builder", "homebuilder", "mortgage rates", "home sales")),
    Theme("shipping", "Shipping and tankers", "FRO", ("FRO", "STNG", "DHT", "TNK", "INSW", "NAT", "SBLK", "GNK", "ZIM"),
          ("shipping", "tanker", "tankers", "freight rates", "red sea", "suez", "panama canal", "strait", "dry bulk")),
    Theme("retail", "Retailers", "XRT", ("XRT", "WMT", "TGT", "COST", "HD", "LOW"),
          ("retail sales", "retailer", "retailers", "consumer spending", "holiday shopping", "tariff")),
)
BY_KEY: Dict[str, Theme] = {t.key: t for t in THEMES}

# An alert needs one of these: a day, or a week, far outside the basket's own habit and large enough to matter; or a very large gap that is unusual
# without being extreme, because a volatile month raises a basket's usual size and would hide a 5% day (semiconductors, 4 Dec 2026: 1.9 times usual).
# Fourteen themes over two horizons are 28 looks a day, so the five-day bar is higher: at 2.0 and a 3% gap a quiet random week cleared it (seen in test).
DAY_Z, DAY_REL = 2.0, 0.015
WEEK_Z, WEEK_REL = 2.5, 0.04
BIG_Z, BIG_DAY_REL, BIG_WEEK_REL = 1.5, 0.035, 0.07
SIDE_Z = 1.5                        # the quieter bar for the other side of a rotation
USUAL_SESSIONS = 252
MIN_SESSIONS = 120
MIN_MEMBERS = 3                     # a basket with fewer priced members than this (or all of a smaller basket) says nothing

Closes = Mapping[str, Mapping[date, float]]


def sessions_of(closes: Closes) -> List[date]:
    return sorted(closes.get(BENCH, {}))


def _ret(series: Mapping[date, float], a: date, b: date) -> Optional[float]:
    x, y = series.get(a), series.get(b)
    return y / x - 1.0 if x and y and x > 0 else None


def _basket(theme: Theme, closes: Closes, a: date, b: date) -> Optional[Tuple[float, List[Tuple[str, float]]]]:
    rets = [(m, r) for m in theme.members for r in [_ret(closes.get(m, {}), a, b)] if r is not None]
    if len(rets) < min(MIN_MEMBERS, len(theme.members)):
        return None
    return sum(r for _, r in rets) / len(rets), rets


def relative_series(theme: Theme, closes: Closes, days: Sequence[date], horizon: int) -> List[Tuple[int, float]]:
    """(index into days, basket minus S&P 500 over `horizon` sessions ending there)."""
    out: List[Tuple[int, float]] = []
    for i in range(horizon, len(days)):
        got = _basket(theme, closes, days[i - horizon], days[i])
        bench = _ret(closes.get(BENCH, {}), days[i - horizon], days[i])
        if got is not None and bench is not None:
            out.append((i, got[0] - bench))
    return out


def _usual(values: Sequence[float]) -> Optional[float]:
    """Root mean square: the size of a usual relative move, around zero."""
    if len(values) < MIN_SESSIONS:
        return None
    v = math.sqrt(sum(x * x for x in values) / len(values))
    return v if v > 0 else None


@dataclass(frozen=True)
class Move:
    theme: str
    session: date
    horizon: int
    rel: float                      # basket minus S&P 500
    own: float                      # the basket alone
    bench: float
    z: float
    breadth: float                  # share of members moving the same way against the S&P 500
    leaders: Tuple[Tuple[str, float], ...]


def latest_move(theme: Theme, closes: Closes, horizon: int) -> Optional[Move]:
    days = sessions_of(closes)
    series = relative_series(theme, closes, days, horizon)
    if not series or series[-1][0] != len(days) - 1:
        return None
    i, rel = series[-1]
    usual = _usual([v for j, v in series[:-1] if j > i - horizon - USUAL_SESSIONS and j <= i - horizon])
    got = _basket(theme, closes, days[i - horizon], days[i])
    bench = _ret(closes[BENCH], days[i - horizon], days[i])
    if usual is None or got is None or bench is None:
        return None
    own, rets = got
    sign = 1.0 if rel >= 0 else -1.0
    ordered = sorted(rets, key=lambda kv: sign * (kv[1] - bench), reverse=True)
    return Move(theme.key, days[i], horizon, rel, own, bench, rel / usual,
                sum(1 for _, r in rets if sign * (r - bench) > 0) / len(rets), tuple(ordered[:4]))


def is_alert(move: Move) -> bool:
    z, rel, big = (DAY_Z, DAY_REL, BIG_DAY_REL) if move.horizon == 1 else (WEEK_Z, WEEK_REL, BIG_WEEK_REL)
    return (abs(move.z) >= z and abs(move.rel) >= rel) or (abs(move.z) >= BIG_Z and abs(move.rel) >= big)


def scan(closes: Closes, themes: Sequence[Theme] = THEMES) -> Tuple[List[Move], List[Move]]:
    """(every theme's latest one-day and five-day moves, those that clear the alert bar: one per theme, the more unusual horizon)."""
    moves = [m for t in themes for h in (1, 5) for m in [latest_move(t, closes, h)] if m is not None]
    best: Dict[str, Move] = {}
    for m in moves:
        if is_alert(m) and (m.theme not in best or abs(m.z) > abs(best[m.theme].z)):
            best[m.theme] = m
    return moves, sorted(best.values(), key=lambda m: -abs(m.z))


def rotation(moves: Sequence[Move]) -> Optional[Dict[str, List[Move]]]:
    """Money moving between themes on the latest session: at least one basket clearly down and one clearly up, one of them past the alert bar."""
    day = [m for m in moves if m.horizon == 1 and abs(m.z) >= SIDE_Z and abs(m.rel) >= DAY_REL / 2]
    up = sorted((m for m in day if m.rel > 0), key=lambda m: -m.rel)                 # by size of the gap: what moved most money-wise leads
    down = sorted((m for m in day if m.rel < 0), key=lambda m: m.rel)
    if not up or not down or not any(is_alert(m) for m in day):
        return None
    return {"up": up, "down": down}


# ── across assets ─

ACROSS: Tuple[Tuple[str, str], ...] = ((BENCH, "S&P 500"), ("XLK", "technology"), ("SMH", "chips"), ("SCHD", "dividend shares"), ("GLD", "gold"),
                                       ("USO", "oil"), ("TLT", "long bonds"), ("UUP", "dollar"), ("IBIT", "bitcoin"))
ACROSS_MIN = 5


def across(closes: Closes) -> Optional[str]:
    """The latest session's own moves side by side, each marked when it is far outside that instrument's usual day."""
    days = sessions_of(closes)
    tail = days[-(USUAL_SESSIONS + 2):]
    parts = []
    for ticker, name in ACROSS:
        series = closes.get(ticker, {})
        rets = [r for a, b in zip(tail, tail[1:]) for r in [_ret(series, a, b)] if r is not None]
        today = _ret(series, days[-2], days[-1]) if len(days) > 1 else None
        usual = _usual(rets[:-1])
        if today is not None and usual is not None:
            parts.append(f"{name} {today:+.1%}" + (" (unusual)" if abs(today / usual) >= SIDE_Z else ""))
    return f"Across assets on {days[-1]}: " + ", ".join(parts) + "." if len(parts) >= ACROSS_MIN else None


# ── what followed before ─────────────────────────────────────────────────────

def _forward(path: Sequence[float], start: float) -> Tuple[float, float, float]:
    """(return at the end, worst point, best point) of a price path against `start`."""
    rel = [p / start - 1.0 for p in path]
    return rel[-1], min(rel), max(rel)


def odds(index: Mapping[date, float], bench: Mapping[date, float], rel_by_day: Sequence[Tuple[date, float]], today_z: float,
         ahead: int = 20, near: int = 5, spacing: int = 5) -> Optional[Dict[str, Any]]:
    """What followed past days at least as unusual in the same direction (the same-sign z of today's, floored at 2).

    `index`: the instrument's closes; `rel_by_day`: (day, its one-day return minus the benchmark's), ascending. Episodes within `spacing` sessions
    of an earlier one are the same episode. Each needs `ahead` sessions after it, so today and the last month never count themselves."""
    days = [d for d, _ in rel_by_day]
    bar = min(max(abs(today_z), 2.0), 3.0)
    sign = 1.0 if today_z >= 0 else -1.0
    found: List[int] = []
    for i in range(MIN_SESSIONS, len(days) - ahead):
        usual = _usual([v for _, v in rel_by_day[max(0, i - USUAL_SESSIONS):i]])
        if usual is None or sign * rel_by_day[i][1] / usual < bar:
            continue
        if found and i - found[-1] < spacing:
            continue
        found.append(i)
    rows = []
    for i in found:
        start = index.get(days[i])
        path = [index.get(d) for d in days[i + 1:i + 1 + ahead]]
        b0, b1 = bench.get(days[i]), bench.get(days[i + near])
        if not start or not b0 or not b1 or any(p is None for p in path):
            continue
        end, low, high = _forward([float(p) for p in path], start)                       # type: ignore[arg-type]
        rel_near = (float(path[near - 1]) / start - 1.0) - (b1 / b0 - 1.0)                # type: ignore[arg-type]
        rows.append((rel_near, low, high, end))
    if len(rows) < 8:
        return None
    n = len(rows)
    # The same figures from any day at all: "fell 10% within 20 sessions 85% of the time" says nothing about a stock that does so on any day.
    usual_paths = []
    for i in range(MIN_SESSIONS, len(days) - ahead):
        start = index.get(days[i])
        path = [index.get(d) for d in days[i + 1:i + 1 + ahead]]
        if start and all(p is not None for p in path):
            _, low, high = _forward([float(p) for p in path], start)                  # type: ignore[arg-type]
            usual_paths.append((low, high))
    base = max(1, len(usual_paths))
    nears = sorted(r[0] for r in rows)
    return {"episodes": n, "bar_z": round(bar, 1), "direction": "down" if sign < 0 else "up",
            "continued_5d": round(sum(1 for r in rows if sign * r[0] > 0) / n, 2),
            "median_rel_5d": round(nears[n // 2], 4),
            "fell_5pct_20d": round(sum(1 for r in rows if r[1] <= -0.05) / n, 2),
            "fell_10pct_20d": round(sum(1 for r in rows if r[1] <= -0.10) / n, 2),
            "rose_5pct_20d": round(sum(1 for r in rows if r[2] >= 0.05) / n, 2),
            "any_day_fell_5pct": round(sum(1 for low, _ in usual_paths if low <= -0.05) / base, 2),
            "any_day_fell_10pct": round(sum(1 for low, _ in usual_paths if low <= -0.10) / base, 2),
            "any_day_rose_5pct": round(sum(1 for _, high in usual_paths if high >= 0.05) / base, 2)}


def instrument_odds(ticker: str, closes: Closes, today_z: float) -> Optional[Dict[str, Any]]:
    """The odds for one instrument against its own history."""
    days = sessions_of(closes)
    series, bench = closes.get(ticker, {}), closes.get(BENCH, {})
    rel = []
    for a, b in zip(days, days[1:]):
        r, m = _ret(series, a, b), _ret(bench, a, b)
        if r is not None and m is not None:
            rel.append((b, r - m))
    return odds(series, bench, rel, today_z)


def odds_sentence(ticker: str, o: Mapping[str, Any]) -> str:
    way, kept = ("fall", "kept falling behind") if o["direction"] == "down" else ("rise", "kept beating")
    return (f"History for {ticker}: {o['episodes']} past days with a {way} this unusual against the S&P 500. It {kept} the market over the next "
            f"5 sessions {o['continued_5d']:.0%} of the time. Within 20 sessions: a further 10% drawdown {o['fell_10pct_20d']:.0%} (any day "
            f"{o['any_day_fell_10pct']:.0%}), 5% drawdown {o['fell_5pct_20d']:.0%} (any day {o['any_day_fell_5pct']:.0%}), 5% rally "
            f"{o['rose_5pct_20d']:.0%} (any day {o['any_day_rose_5pct']:.0%}).")


__all__ = ["ACROSS", "BENCH", "BY_KEY", "Move", "THEMES", "Theme", "across", "instrument_odds", "is_alert", "latest_move", "odds", "odds_sentence", "rotation", "scan",
           "sessions_of"]
