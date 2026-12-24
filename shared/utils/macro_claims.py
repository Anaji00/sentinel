"""
shared/utils/macro_claims.py

A scenario's signals about oil and other futures, Treasury yields, the dollar, VIX and large coins, settled on their daily closes
(24 Dec 2026). shared/utils/scenario_claims.py settles signals about listed stocks and refuses the rest ("names no stock with stored
prices"), and many of the refused ones name something with a stored close. They are a separate shadow record: the registered counts of
claims version 2 and the hypothesis verdicts do not include them.

A signal is a move ("falls 5%"; for a yield, 25 basis points) or a level ("above 90 dollars"). As with stocks, the start is a close not
yet known when the scenario was written, and the size of an ordinary move is measured before that start. A level already passed at the
start says nothing and is kept apart as `already_true`. A close counts only once a later one is stored: the feeds return the day under way
as if it had ended.

Record only: nothing here changes a scenario, an alert or a trade.

Pure: signals and closes in, claims and verdicts out.
"""
from __future__ import annotations

import math
import re
from datetime import date, datetime, timedelta
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple
from zoneinfo import ZoneInfo

from shared.utils import scenario_claims as sc

VERSION = 1
UP, DOWN, EITHER, ABOVE, BELOW = "up", "down", "either", "above", "below"
MOVES, LEVELS = (UP, DOWN, EITHER), (ABOVE, BELOW)
YIELDS = frozenset({"US02Y", "US10Y", "US30Y"})
INDICES = frozenset({"DXY", "VIX"})
# Stored symbol -> Yahoo's. macro_daily_bars has none of these, and a coin added there would enter every stock's exposure test.
COINS: Dict[str, str] = {c: f"{c}-USD" for c in ("BTC", "ETH", "SOL", "XRP", "BNB", "DOGE", "ADA")}
_COIN_NAMES = {"BITCOIN": "BTC", "ETHEREUM": "ETH", "ETHER": "ETH", "SOLANA": "SOL", "RIPPLE": "XRP", "DOGECOIN": "DOGE", "CARDANO": "ADA"}
_NAMES: Dict[str, Tuple[str, ...]] = {
    "CL=F": ("CL F", "WTI", "WTI CRUDE", "WTI CRUDE OIL", "WTI OIL", "CRUDE", "CRUDE OIL", "OIL", "USOIL"),
    "BZ=F": ("BZ F", "BRENT", "BRENT CRUDE", "BRENT CRUDE OIL", "BRENT OIL", "UKOIL"),
    "NG=F": ("NG F", "NATURAL GAS", "NATGAS", "HENRY HUB", "HENRY HUB NATURAL GAS", "US NATURAL GAS"),
    "GC=F": ("GC F", "GOLD", "XAU", "XAUUSD"), "SI=F": ("SI F", "SILVER", "XAG", "XAGUSD"), "HG=F": ("HG F", "COPPER"),
    "ZC=F": ("ZC F", "CORN"), "ZW=F": ("ZW F", "WHEAT"), "ZS=F": ("ZS F", "SOYBEAN", "SOYBEANS"),
    "DXY": ("DXY", "DOLLAR INDEX", "US DOLLAR INDEX", "U S DOLLAR INDEX", "USD INDEX", "DX Y NYB"), "VIX": ("VIX", "CBOE VIX", "VIX INDEX"),
}
_BY_NAME = {name: symbol for symbol, names in _NAMES.items() for name in names}
_YIELD = re.compile(r"^(?:US ?|UST ?|U S |TREASURY )*0?(2|10|30) ?(?:Y|YR|YEAR)(?: (?:US|TREASURY|TREASURIES|UST|NOTE|NOTES|BOND|BONDS|YIELD|YIELDS|RATE))*$")
_TRAILING = re.compile(r"(?: (?:SPOT|FUTURES?|PRICES?))+$")
_PAIR = re.compile(r"^([A-Z]{2,5})[ ]?(?:USDT|USDC|USD)?(?: (?:SWAP|PERP|PERPETUAL))?$")
# What the asset is called inside the sentence. Taken out before the stock rules read it: they refuse "index" and do not know "crude".
_ASSET_WORDS = re.compile(r"\b(?:wti|brent|crude|oil|natural|gas|gold|silver|copper|corn|wheat|soybeans?|dollar|index|dxy|vix|treasury|treasuries|"
                          r"bitcoin|btc|ethereum|ether|eth|solana|sol|xrp|bnb|dogecoin|doge|ada|spot|futures?|front|month|benchmark|us|ust|"
                          r"0?(?:2|10|30)[ -]?(?:y|yr|year))\b", re.I)
_YIELD_WORDS = re.compile(r"\b(?:yields?|rates?)\b", re.I)
_LEVEL_WORDS = frozenset("price close closing daily above below over under the a on at to in level reaches reach breaks break crosses cross holds "
                         "hold settles settle trades trade trading day session sessions exceeds exceed".split())
_TOWARDS = {ABOVE: frozenset("rise rises rally rallies climb climbs jump jumps".split()), BELOW: frozenset("drop drops fall falls decline declines slide slides".split())}
_MONEY_UNITS = re.compile(r"^(?:us)?\$?(?:usdt?|dollars?)?(?:\s*(?:/|per)\s*(?:bbl|barrel|oz|ounce|lb|bushel|mmbtu|coin))?$", re.I)
_POINT_UNITS = frozenset({"", "point", "points", "index points", "level"})
_BASIS_UNITS = frozenset({"bp", "bps", "basis points", "basis point"})
_PERCENT_UNITS = frozenset({"%", "percent", "pct"})
MAX_LEVEL_DISTANCE = 0.5            # a level further than this from the last close is a unit mistake more often than a forecast
USUAL_CLOSES = 21
MIN_USUAL_RETURNS = 15
WINDOWS, MIN_WINDOWS = 252, 120
_COIN_DAYS = {"immediate": 1, "24h": 1, "72h": 3, "1week": 7, "1month": 30}
NO_DATA_AFTER_DAYS = 10
NEW_YORK = ZoneInfo("America/New_York")
ALREADY = "already_true"

Closes = Sequence[Tuple[date, float]]


def symbol_of(entity: Any) -> Optional[str]:
    """The stored series a written name means, or None. The caller asks only for names that are no listed stock (SOL and ADA are both)."""
    name = " ".join(re.findall(r"[A-Z0-9]+", str(entity or "").upper()))
    if m := _YIELD.match(name):
        return {"2": "US02Y", "10": "US10Y", "30": "US30Y"}[m[1]]
    short = _TRAILING.sub("", name)
    if found := _BY_NAME.get(name) or _BY_NAME.get(short) or _COIN_NAMES.get(short):
        return found
    if (m := _PAIR.match(short)) is None:
        return None
    base = next((m[1].removesuffix(q) for q in ("USDT", "USDC", "USD") if m[1].endswith(q) and len(m[1]) > len(q)), m[1])
    return base if base in COINS else None


def sessions_of(symbol: str, horizon: Any) -> int:
    """How many stored closes a horizon covers: trading days, or calendar days for a coin."""
    return _COIN_DAYS.get(str(horizon or "").strip().lower(), 7) if symbol in COINS else sc.sessions_of(horizon)


def start_day(symbol: str, now: datetime) -> date:
    """The first day whose close was not known at `now`. Oil settles at 14:30 New York time, so from 13:00 it is the next day."""
    if symbol in COINS:
        return now.astimezone(ZoneInfo("UTC")).date()
    local = now.astimezone(NEW_YORK)
    return local.date() + timedelta(days=1 if local.hour >= 13 else 0)


def final(closes: Closes) -> List[Tuple[date, float]]:
    """Without the newest one, which may be a day still under way."""
    return sorted(closes)[:-1]


def change(symbol: str, value: float, base: float) -> float:
    """Points for a yield, a share of the price for anything else."""
    return value - base if symbol in YIELDS else value / base - 1.0


def usual_move(symbol: str, closes: Sequence[float]) -> Optional[float]:
    """The size of an ordinary daily change over these closes, or None with too few."""
    steps = [change(symbol, b, a) for a, b in zip(closes, closes[1:])]
    if len(steps) < MIN_USUAL_RETURNS:
        return None
    mean = sum(steps) / len(steps)
    size = math.sqrt(sum((s - mean) ** 2 for s in steps) / (len(steps) - 1))
    return size if size > 0 else None


def _level(symbol: str, words: str, comparator: str, threshold: float, unit: str, last: Optional[float]) -> Tuple[Optional[Dict[str, Any]], Optional[str]]:
    """(claim fields, None), (None, why not), or (None, None) when the signal is not about a level."""
    plain = _YIELD_WORDS.sub("price", words) if symbol in YIELDS else words
    if comparator not in (ABOVE, BELOW) or not all(w in _LEVEL_WORDS or w in _TOWARDS[comparator] for w in re.findall(r"[a-z]+", plain.lower())):
        return None, None
    if symbol in YIELDS:
        # "Yield above 4.5%" is a level; "yield rise above 0.25%" could be a change of either kind.
        if unit not in _PERCENT_UNITS or sc.moves_word(words):
            return None, None
    elif not (unit in _POINT_UNITS if symbol in INDICES else unit and _MONEY_UNITS.match(unit)):
        return None, None
    if last is None:
        return None, "no recent close to read the level against"
    if threshold <= 0 or abs(threshold / last - 1.0) > MAX_LEVEL_DISTANCE:
        return None, "the level is too far from the last close to be read safely"
    return {"kind": comparator, "threshold": float(threshold), "bound": "reaches", "threshold_from": "signal"}, None


def compile_claim(item: Mapping[str, Any], symbol: str, closes: Closes) -> Dict[str, Any]:
    """One signal about `symbol` as a claim. `closes` are the final ones known when the scenario was written."""
    s = item["signal"]
    text, comparator = str(s.get("observable") or ""), str(s.get("comparator") or "occurs")
    unit = str(s.get("unit") or "").strip().lower()
    threshold = None if s.get("threshold") is None else float(s["threshold"])
    sessions = sessions_of(symbol, item.get("horizon"))
    values = [c for _, c in sorted(closes)]
    claim = {"n": item["n"], "hypothesis": item["hypothesis"], "polarity": item["polarity"], "named": str(s.get("entity") or "")[:80], "symbol": symbol,
             "text": text[:300], "sessions": sessions, "kind": None, "threshold": None, "bound": None, "threshold_from": None,
             "negated": comparator == "absent", "unmeasurable": None, "version": VERSION}

    def refused(why: str) -> Dict[str, Any]:
        return {**claim, "unmeasurable": why}

    if threshold is not None and not math.isfinite(threshold):
        return refused("the threshold is not a number")
    if threshold is None and re.search(r"\d", _ASSET_WORDS.sub(" ", text)):
        return refused("its number is only in the words, not in the signal's threshold")
    words = " ".join(_ASSET_WORDS.sub(" ", text).split())
    if threshold is not None:
        got, why = _level(symbol, words, comparator, threshold, unit, values[-1] if values else None)
        if got:
            return {**claim, **got}
        if why:
            return refused(why)
    noun = _YIELD_WORDS.sub("price", words)
    kind = {sc.PRICE_UP: UP, sc.PRICE_DOWN: DOWN, sc.PRICE_EITHER: EITHER}.get(sc.kind_by_rule(noun)[0] or "")
    if kind is None:
        return refused("no daily close settles it")
    if threshold is None:
        usual = usual_move(symbol, values[-USUAL_CLOSES:])
        if usual is None:
            return refused("no threshold was given and the usual move is not measured")
        size, source = 2.0 * usual * math.sqrt(sessions), "usual range"
    elif symbol in YIELDS:
        if unit not in _BASIS_UNITS or not 0 < abs(threshold) <= 300:
            return refused("a yield's move has to be given in basis points")
        size, source = abs(threshold) / 100.0, "signal"
    else:
        if unit not in _PERCENT_UNITS or not 0 < abs(threshold) <= sc.MAX_PERCENT:
            return refused("the threshold is not a percentage between 0 and 80")
        size, source = abs(threshold) / 100.0, "signal"
    if threshold is not None and comparator == BELOW and kind != EITHER:
        return refused("a one-way move said to be 'below' a size can be read two ways")
    return {**claim, "kind": kind, "threshold": round(size, 6), "threshold_from": source,
            "bound": "stays_within" if comparator == BELOW else "reaches"}


def _as_move(claim: Mapping[str, Any], base: float) -> Tuple[str, float]:
    """(direction, size of change from `base`) that meets the claim; a size of zero or less is a level already passed."""
    if claim["kind"] in MOVES:
        return claim["kind"], float(claim["threshold"])
    needed = change(claim["symbol"], float(claim["threshold"]), base)
    return (UP, needed) if claim["kind"] == ABOVE else (DOWN, -needed)


def _reached(direction: str, size: float, move: float) -> bool:
    return (move if direction == UP else -move if direction == DOWN else abs(move)) >= size


def _outcome(claim: Mapping[str, Any], reached: bool) -> bool:
    happened = reached if claim["bound"] == "reaches" else not reached
    return not happened if claim.get("negated") else happened


def judge(claim: Mapping[str, Any], start: date, closes: Closes, today: date) -> Dict[str, Any]:
    """{status: open | met | not_met | already_true | no_data, observed, decided_on, base_close}. `closes` are final ones."""
    days = sorted((d, c) for d, c in closes if d >= start)
    out = {"status": "open", "observed": None, "decided_on": None, "base_close": days[0][1] if days else None}
    waited = (today - start).days
    if not days:
        return {**out, "status": "no_data"} if waited > NO_DATA_AFTER_DAYS else out
    symbol, sessions = claim["symbol"], int(claim["sessions"])
    direction, size = _as_move(claim, days[0][1])
    if size <= 0:
        return {**out, "status": ALREADY, "decided_on": days[0][0]}
    moves = [(d, change(symbol, c, days[0][1])) for d, c in days[1:sessions + 1]]
    first = next(((d, m) for d, m in moves if _reached(direction, size, m)), None)
    if first is None and len(moves) < sessions:
        # Trading days: a horizon of 21 is about 30 calendar days.
        return {**out, "status": "no_data"} if waited > sessions * 1.5 + NO_DATA_AFTER_DAYS else out
    day, move = first or moves[-1]
    return {**out, "status": "met" if _outcome(claim, first is not None) else "not_met", "observed": round(move, 6), "decided_on": day}


def chance(claim: Mapping[str, Any], start: date, closes: Closes) -> Dict[str, Any]:
    """{share, plain, windows}, as shared/utils/move_chance.py gives for a stock: how often the past year would have met the claim, at the
    size the instrument has been moving lately (`share`) and as written (`plain`). Asked once the first close is known, because a level is a
    move only from there; every window ends before it."""
    none = {"share": None, "plain": None, "windows": 0}
    base = next((c for d, c in sorted(closes) if d >= start), None)
    past = [c for d, c in sorted(closes) if d < start]
    if base is None:
        return none
    direction, size = _as_move(claim, base)
    symbol, sessions = claim["symbol"], int(claim["sessions"])
    now = usual_move(symbol, past[-USUAL_CLOSES:])
    if size <= 0 or not now:
        return none
    plain: List[bool] = []
    scaled: List[bool] = []
    for i in range(max(0, len(past) - sessions - WINDOWS), len(past) - sessions):
        moves = [change(symbol, c, past[i]) for c in past[i + 1:i + sessions + 1]]
        plain.append(_outcome(claim, any(_reached(direction, size, m) for m in moves)))
        then = usual_move(symbol, past[max(0, i + 1 - USUAL_CLOSES):i + 1])
        if then:
            scaled.append(_outcome(claim, any(_reached(direction, size * then / now, m) for m in moves)))
    if len(plain) < MIN_WINDOWS:
        return {**none, "windows": len(plain)}
    share = sum(scaled) / len(scaled) if len(scaled) >= MIN_WINDOWS else None
    return {"share": None if share is None else round(share, 4), "plain": round(sum(plain) / len(plain), 4), "windows": len(plain)}


__all__ = ["ALREADY", "COINS", "VERSION", "chance", "compile_claim", "final", "judge", "sessions_of", "start_day", "symbol_of", "usual_move"]
