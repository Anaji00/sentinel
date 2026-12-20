"""
shared/utils/headline_check.py

Does the headline say more than the story and the market do? (reports/Everyday reader features - 16 Dec.md, F2.) Rules only, no model
call. Four checks, each judged only when there is enough to judge it:

1. A stated move ("tumbles 26%") against the stock's close-to-close move for the session the headline is about: held, shrank, reversed,
   or pending while that session is still open.
2. A strong move word with no number ("shares soar", "stock plunges"; the word must follow "shares" or "stock") against the size of the move and the stock's usual daily move: held or
   overstated.
3. A figure in the headline ($, %, multiple) that the article summary we hold doesn't contain.
4. A deal stated flatly in the headline that the summary attributes to unnamed sources or calls tentative.

The wording describes what was measured ("closed up 8% after a headline saying 26%"); nothing here calls a story false. Pure: text, bars
and a clock in, findings out. The reading of events and daily_bars is in services/api_gateway/routes/everyday.py.
"""
from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from statistics import median
from typing import Dict, Iterable, List, Literal, Mapping, Optional, Sequence, Set, Tuple, TypedDict
from zoneinfo import ZoneInfo

ET = ZoneInfo("America/New_York")
OPEN_ET = time(9, 30)
CLOSE_ET = time(16, 0)
# Bars for a session land a few minutes after the close; before this the session counts as still open.
SETTLED_ET = time(16, 20)

MIN_SUMMARY_CHARS = 400
HELD_SHARE = 0.6
STRONG_MIN_PCT = 5.0
STRONG_TYPICAL_MULT = 2.0
MILD_MIN_PCT = 2.0
MILD_TYPICAL_MULT = 1.0
REVERSAL_MIN_PCT = 0.5
TYPICAL_SESSIONS = 20
NUMBER_TOLERANCE = 0.02

Verdict = Literal["held", "shrank", "reversed", "overstated", "pending", "unsupported_number", "dropped_hedge"]
FLAG_VERDICTS = frozenset({"shrank", "reversed", "overstated", "unsupported_number", "dropped_hedge"})

# (bare forms, inflected forms, direction, strength). A bare form is also a noun ("a plunge", "plane crash", "deep dive"), so it counts
# only straight after "shares" or "stock(s)"; inflected forms count anywhere. Neutral words carry direction but no size claim: they are
# judged on a stated number only.
_WORD_CLASSES: Sequence[Tuple[str, str, int, str]] = (
    ("soar|skyrocket|explode", r"soars|soared|soaring|skyrockets|skyrocketed|explodes|exploded|rockets\s+higher|goes\s+parabolic", 1, "strong"),
    ("plunge|crash|collapse|crater|nosedive|plummet|implode",
     r"plunges|plunged|plunging|crashes|crashed|collapses|collapsed|craters|cratered|nosedives|nosedived|plummets|plummeted|implodes|imploded",
     -1, "strong"),
    ("jump|surge|rally|spike|leap|pop", r"jumps|jumped|surges|surged|surging|rallies|rallied|spikes|spiked|leaps|leapt|pops|popped", 1, "mild"),
    ("tumble|slump|sink|slide|dive|skid|tank",
     r"tumbles|tumbled|slumps|slumped|sinks|sank|slides|slid|dives|dived|skids|skidded|tanks|tanked", -1, "mild"),
    ("rise|climb|gain|advance|add", r"rises|rose|climbs|climbed|gains|gained|advances|advanced|adds|added|up|higher", 1, "neutral"),
    ("fall|drop|decline|slip|lose|dip|retreat|shed",
     r"falls|fell|drops|dropped|declines|declined|slips|slipped|loses|lost|dips|dipped|retreats|retreated|sheds|down|lower", -1, "neutral"),
)
_QUALIFIER = r"(?:by\s+|over\s+|nearly\s+|almost\s+|more\s+than\s+|as\s+much\s+as\s+|about\s+|roughly\s+|around\s+|some\s+|another\s+|a\s+further\s+)?"
_PCT = r"(?P<pct>\d+(?:\.\d+)?)\s*(?:%|percent\b|per\s+cent\b)"


def _word_re(bare: str, inflected: str) -> str:
    return rf"(?:\b(?:shares|stocks?)\s+(?P<b>{bare})|\b(?P<i>{inflected}))\b"


_MOVE_RES = [(re.compile(rf"{_word_re(b, i)}\s+{_QUALIFIER}{_PCT}", re.I), sign, strength) for b, i, sign, strength in _WORD_CLASSES]
_WORD_RES = [(re.compile(_word_re(b, i), re.I), sign, strength) for b, i, sign, strength in _WORD_CLASSES if strength != "neutral"]

# A move word right after one of these is about a business figure, not the share price ("Revenue Surges 146%").
_METRIC_NOUNS = re.compile(
    r"\b(revenue|revenues|sales|profit|profits|earnings|income|eps|margin|margins|orders|bookings|shipments|deliveries|users|subscribers|"
    r"volume|volumes|rent|rents|prices?|demand|output|spending|loss|losses|costs?|guidance|dividend|backlog|traffic|production|exports|"
    r"imports|inflation|rates?|yields?|unemployment|payrolls|claims|deficit|debt|inventories|inventory|bitcoin|oil|gold|crude|index|"
    r"futures|market|markets|economy|gdp|wages|jobs|hiring|fees|valuation|stake|holdings|reserves|cash|forecast|outlook|estimates?)\b", re.I)
_PRICE_NOUNS = re.compile(r"\b(shares?|stock|stocks)\b", re.I)
# The move is over more than one session: not compared with one day's close.
_LONG_HORIZON = re.compile(
    r"\b(this|last|past|the)\s+(week|month|quarter|year)\b|\bweekly\b|\bmonthly\b|\byear[- ]to[- ]date\b|\bytd\b|\bsince\b|\bin\s+(19|20)\d\d\b|"
    r"\bin\s+(\d+|two|three|four|five|six|seven|eight|nine|ten|several|a\s+few)\s+(days|weeks|months|sessions|years)\b|"
    r"\bover\s+(the\s+)?(past|last)\b|\bfrom\s+(its|their|the)\b|\bstreak\b|\bin\s+a\s+(week|month|year)\b", re.I)
# Characters after a stated percentage still read as its horizon ("up 81%, 43% YTD" is a year-to-date list).
_HORIZON_TAIL = 12
_EXTENDED = re.compile(r"\b(after[- ]hours|premarket|pre-market|extended[- ]trading|late\s+trading|overnight\s+trading|before\s+the\s+bell)\b", re.I)

# Check 4: unnamed sources or tentative language in the summary, and a flat deal claim in the headline.
_SUMMARY_HEDGE = re.compile(
    r"\b(people\s+(familiar|with\s+knowledge|briefed)|person\s+familiar|according\s+to\s+(people|sources|a\s+person|a\s+source|persons)|"
    r"sources\s+(said|say|told)|unnamed\s+sources?|reportedly|is\s+said\s+to|are\s+said\s+to|in\s+(early\s+|advanced\s+|preliminary\s+)?talks|"
    r"is\s+considering|are\s+considering|is\s+exploring|are\s+exploring|is\s+weighing|are\s+weighing|no\s+final\s+decision|"
    r"has\s+not\s+been\s+finalized|could\s+still\s+fall\s+apart)\b", re.I)
_HEADLINE_HEDGE = re.compile(
    r"\?|\b(report|reports|reported|reportedly|sources?|said\s+to|says|said|in\s+talks|talks|weigh|weighs|weighing|consider|considers|"
    r"considering|explore|explores|exploring|eyes|eyeing|mulls|mulling|may|might|could|plans?|planning|seeks?|seeking|aims?|"
    r"according|wsj|bloomberg|reuters|ft|cnbc|nears?|nearing|rumou?r|possible|potential|likely|expected)\b", re.I)
_DEAL_CLAIM = re.compile(
    r"\b(to\s+(buy|acquire|merge|sell|cut|lay\s+off|close|exit|split|spin\s+off|take\s+private)|buys|acquires|agrees|agreed|will|sells|"
    r"cuts|lays\s+off|is\s+(buying|selling|leaving|closing)|takes\s+private|strikes\s+deal|clinches)\b", re.I)

# Check 3: figures with a unit. Bare numbers (years, quarters, dates, counts) are not checked.
_SCALE = {"thousand": 1e3, "k": 1e3, "million": 1e6, "mn": 1e6, "mln": 1e6, "m": 1e6, "billion": 1e9, "bn": 1e9, "b": 1e9,
          "trillion": 1e12, "tn": 1e12, "t": 1e12}
_FIGURE = re.compile(
    r"(?P<cur>[$€£])?\s?(?P<num>\d{1,3}(?:,\d{3})+|\d+(?:\.\d+)?)\s*"
    r"(?P<unit>%|percent\b|per\s+cent\b|x\b|-fold\b|fold\b|times\b|"
    r"thousand\b|million\b|billion\b|trillion\b|mn\b|mln\b|bn\b|tn\b|[kmbt]\b)?", re.I)


class Finding(TypedDict):
    check: Literal["stated_move", "move_word", "number", "hedge"]
    verdict: Verdict
    text: str


@dataclass(frozen=True)
class MoveClaim:
    sign: int                 # +1 up, -1 down
    strength: str             # strong | mild | neutral
    word: str
    stated_pct: Optional[float]
    extended_hours: bool


@dataclass(frozen=True)
class Figure:
    kind: str                 # pct | money | multiple
    value: float              # base units: percent points, currency units, or the multiple
    shown: float              # the number as written, in its own unit
    decimals: int
    scale: float
    text: str


def _price_named(headline: str, at: int) -> bool:
    """True when one of the three words before position `at` is 'shares' or 'stock'."""
    return bool(_PRICE_NOUNS.search(" ".join(re.findall(r"[A-Za-z']+", headline[:at])[-3:])))


def _price_context(headline: str, at: int) -> bool:
    """False when one of the three words before position `at` names a business figure rather than the share price."""
    before = re.findall(r"[A-Za-z']+", headline[:at])[-3:]
    window = " ".join(before)
    if _PRICE_NOUNS.search(window):
        return True
    return not _METRIC_NOUNS.search(window)


_CLAUSE_BREAK = re.compile(r"[.;|!?]\s|,\s|\s[-–—]\s|\b(?:but|while|even\s+as)\b", re.I)


def _long_horizon(text: str, at: int, tail_from: Optional[int] = None) -> bool:
    """True when the clause holding position `at`, or the few characters after `tail_from`, speak of a period longer than one session."""
    if tail_from is not None and _LONG_HORIZON.search(text[tail_from: tail_from + _HORIZON_TAIL]):
        return True
    start, end = 0, len(text)
    for b in _CLAUSE_BREAK.finditer(text):
        if b.end() <= at:
            start = b.end()
        elif b.start() >= at:
            end = b.start()
            break
    return bool(_LONG_HORIZON.search(text[start:end]))


def move_claim(headline: str) -> Optional[MoveClaim]:
    """The first claim in the headline about the share price moving, or None. A stated percentage is taken only when it directly follows
    the move word and refers to the price; a move word over a longer horizon ("this week", "year to date") is not a one-session claim."""
    text = headline or ""
    extended = bool(_EXTENDED.search(text))
    best: Optional[Tuple[int, MoveClaim]] = None
    for rx, sign, strength in _MOVE_RES:
        for m in rx.finditer(text):
            if not _price_context(text, m.start("b") if m.group("b") else m.start("i")) or _long_horizon(text, m.start(), m.end()):
                continue
            claim = MoveClaim(sign, strength, (m.group("b") or m.group("i")).lower(), float(m.group("pct")), extended)
            if best is None or m.start() < best[0]:
                best = (m.start(), claim)
            break
    if best is not None:
        return best[1]
    for rx, sign, strength in _WORD_RES:
        for m in rx.finditer(text):
            # With no number, the word must be about shares ("BP shares sink"): "Tanker sinks after attack" is about a ship.
            if _price_named(text, m.start("b") if m.group("b") else m.start("i")) and not _long_horizon(text, m.start()):
                claim = MoveClaim(sign, strength, (m.group("b") or m.group("i")).lower(), None, extended)
                if best is None or m.start() < best[0]:
                    best = (m.start(), claim)
                break
    return best[1] if best else None


def _prev_day(days: Sequence[date], d: date) -> Optional[date]:
    earlier = [x for x in days if x < d]
    return earlier[-1] if earlier else None


def target_session(posted_at: datetime, market_days: Sequence[date], extended: bool, now: datetime) -> Tuple[Optional[date], bool]:
    """(session the headline is about, pending). `market_days` are the sessions with bars, ascending.

    Posted during or after a session: that session. Posted before the open: the previous session, unless the headline is about
    pre-market trading (then that day's session). Posted after the close about after-hours trading: the next session. Weekends and
    holidays fall back to the last session before. A session that has not closed (or whose bars are not in yet) is pending.
    """
    local = posted_at.astimezone(ET)
    d, t = local.date(), local.time()
    now_local = now.astimezone(ET)
    last = market_days[-1] if market_days else None

    def settled(day: date) -> bool:
        return day in market_days and not (day == now_local.date() and now_local.time() < SETTLED_ET)

    def open_or_future(day: date) -> bool:
        """Not settled, and a trading day still to come or under way (rather than a weekend or a holiday already past)."""
        return not settled(day) and day.weekday() < 5 and (day in market_days or last is None or day > last)

    if extended and t >= CLOSE_ET:
        nxt = d + timedelta(days=1)
        while nxt.weekday() >= 5:
            nxt += timedelta(days=1)
        if settled(nxt):
            return nxt, False
        return (None, True) if open_or_future(nxt) else (None, False)
    if t < OPEN_ET and not extended:
        return _prev_day(market_days, d), False
    if settled(d):
        return d, False
    if open_or_future(d):
        return None, True
    return _prev_day(market_days, d + timedelta(days=1)) if d.weekday() >= 5 else _prev_day(market_days, d), False


def session_move(closes: Mapping[date, float], session: date) -> Optional[float]:
    """Close-to-close percentage move into `session`, from the stock's previous bar within five days; None without both closes."""
    if session not in closes:
        return None
    prior = [d for d in closes if d < session and (session - d).days <= 5]
    if not prior:
        return None
    p = closes[max(prior)]
    if not p:
        return None
    return (closes[session] / p - 1.0) * 100.0


def typical_move(closes: Mapping[date, float], before: date, sessions: int = TYPICAL_SESSIONS) -> Optional[float]:
    """Median absolute daily move over the `sessions` sessions before `before`; None with fewer than ten."""
    days = sorted(d for d in closes if d < before)[-(sessions + 1):]
    moves = [abs(closes[b] / closes[a] - 1.0) * 100.0 for a, b in zip(days, days[1:]) if closes[a]]
    return median(moves) if len(moves) >= 10 else None


def _pct(v: float) -> str:
    return f"{'+' if v >= 0 else ''}{v:.1f}%"


def judge_move(claim: MoveClaim, move: Optional[float], typical: Optional[float], session: Optional[date], pending: bool) -> Optional[Finding]:
    """Checks 1 and 2. None when there is nothing to judge (no bars, a neutral word with no number)."""
    when = f"on {session.strftime('%a %d %b')}" if session else ""
    if pending:
        if claim.stated_pct is None and claim.strength == "neutral":
            return None
        return {"check": "stated_move" if claim.stated_pct is not None else "move_word", "verdict": "pending",
                "text": "The session this headline is about has not closed yet."}
    if move is None:
        return None
    direction = "up" if claim.sign > 0 else "down"
    if claim.stated_pct is not None:
        stated = claim.stated_pct
        if move * claim.sign < 0 and abs(move) >= REVERSAL_MIN_PCT:
            return {"check": "stated_move", "verdict": "reversed",
                    "text": f"Headline says {direction} {stated:g}%; the stock closed {_pct(move)} {when}."}
        if abs(move) >= HELD_SHARE * stated and move * claim.sign > 0:
            return {"check": "stated_move", "verdict": "held", "text": f"Headline says {direction} {stated:g}%; closed {_pct(move)} {when}."}
        return {"check": "stated_move", "verdict": "shrank",
                "text": f"Headline says {direction} {stated:g}%; by the close {when} the move was {_pct(move)}."}
    if claim.strength == "neutral":
        return None
    floor, mult = (STRONG_MIN_PCT, STRONG_TYPICAL_MULT) if claim.strength == "strong" else (MILD_MIN_PCT, MILD_TYPICAL_MULT)
    need = max(floor, mult * typical) if typical is not None else floor
    usual = f" (its usual daily move is {typical:.1f}%)" if typical is not None else ""
    if move * claim.sign > 0 and abs(move) >= need:
        return {"check": "move_word", "verdict": "held", "text": f"\"{claim.word}\": closed {_pct(move)} {when}{usual}."}
    return {"check": "move_word", "verdict": "overstated",
            "text": f"\"{claim.word}\" for a close of {_pct(move)} {when}{usual}; a word that strong fits a move of {need:.1f}% or more."}


def figures(text: str) -> List[Figure]:
    """Figures with a unit: percentages, currency amounts (with or without a scale word) and multiples. Bare numbers are skipped."""
    out = []
    for m in _FIGURE.finditer(text or ""):
        cur, num, unit = m.group("cur"), m.group("num"), (m.group("unit") or "").lower().strip()
        if not cur and not unit:
            continue
        raw = num.replace(",", "")
        try:
            shown = float(raw)
        except ValueError:
            continue
        decimals = len(raw.split(".")[1]) if "." in raw else 0
        if unit in ("%", "percent") or unit.startswith("per"):
            out.append(Figure("pct", shown, shown, decimals, 1.0, m.group(0).strip()))
        elif unit in ("x", "-fold", "fold", "times"):
            out.append(Figure("multiple", shown, shown, decimals, 1.0, m.group(0).strip()))
        elif unit in _SCALE:
            # "5 m" with no currency could be metres or minutes; a scale word needs a currency sign unless it is spelled out.
            if not cur and len(unit) <= 2:
                continue
            out.append(Figure("money", shown * _SCALE[unit], shown, decimals, _SCALE[unit], m.group(0).strip()))
        elif cur:
            out.append(Figure("money", shown, shown, decimals, 1.0, m.group(0).strip()))
    return out


def _matches(h: Figure, b: Figure) -> bool:
    if h.kind != b.kind:
        return False
    if abs(h.value - b.value) <= NUMBER_TOLERANCE * max(abs(h.value), abs(b.value), 1e-9):
        return True
    # The headline rounds: "$1B" for "$1.2 billion", "10%" for "9.7%".
    return round(b.value / h.scale, h.decimals) == round(h.shown, h.decimals)


def unsupported_figures(headline: str, summary: str) -> Optional[List[str]]:
    """Headline figures with no match in the summary; None when the summary is too short to judge, the headline is a question, or it
    has no figures."""
    if len(summary or "") < MIN_SUMMARY_CHARS or "?" in (headline or ""):
        return None
    head = figures(headline)
    if not head:
        return None
    body = figures(summary)
    return [h.text for h in head if not any(_matches(h, b) for b in body)]


def dropped_hedge(headline: str, summary: str) -> Optional[str]:
    """The tentative phrase in the summary when the headline states a deal flatly; None otherwise."""
    if not summary or _HEADLINE_HEDGE.search(headline or "") or not _DEAL_CLAIM.search(headline or ""):
        return None
    m = _SUMMARY_HEDGE.search(summary)
    return m.group(0) if m else None


class Checked(TypedDict):
    findings: List[Finding]
    status: Literal["flagged", "checks_out", "pending", "not_judged"]


def check_headline(headline: str, summary: str, *, claim_move: Optional[Tuple[Optional[float], Optional[float], Optional[date], bool]] = None) -> Checked:
    """All four checks on one headline. `claim_move` is (session move %, typical move %, session, pending) for the stock the headline
    names, or None when the stock isn't known or the headline makes no move claim. Status: flagged if any finding is a flag, else pending if
    any is pending, else checks_out if anything was judged, else not_judged."""
    found: List[Finding] = []
    claim = move_claim(headline)
    if claim is not None and claim_move is not None:
        move, typical, session, pending = claim_move
        f = judge_move(claim, move, typical, session, pending)
        if f:
            found.append(f)
    missing = unsupported_figures(headline, summary)
    if missing:
        found.append({"check": "number", "verdict": "unsupported_number",
                      "text": f"{', '.join(missing)} in the headline is not in the article summary we hold."})
    hedge = dropped_hedge(headline, summary)
    if hedge:
        found.append({"check": "hedge", "verdict": "dropped_hedge",
                      "text": f"The headline states it flatly; the summary says \"{hedge}\"."})
    verdicts = {f["verdict"] for f in found}
    if verdicts & FLAG_VERDICTS:
        status = "flagged"
    elif "pending" in verdicts:
        status = "pending"
    elif found or missing == []:
        status = "checks_out"
    else:
        status = "not_judged"
    return {"findings": found, "status": status}


def single_stock(tags: Sequence[str]) -> Optional[str]:
    """The ticker when the tags name exactly one stock subject (`subject:stock:<T>`), else None."""
    names = {t.split(":", 2)[2].upper() for t in tags or () if isinstance(t, str) and t.startswith("subject:stock:") and t.count(":") >= 2}
    return next(iter(names)) if len(names) == 1 else None


_DERIVATIVE = re.compile(r"^([A-Z]{4})(W|WS|U|R)$")


def common_share(ticker: str, with_bars: Mapping[str, object]) -> str:
    """The common stock for a warrant, unit or right ticker ('PSQLW' -> 'PSQL') when the tagger picked the derivative and the common
    stock has bars; the ticker itself otherwise. A headline about "shares" is about the common stock."""
    m = _DERIVATIVE.match(ticker or "")
    return m.group(1) if m and m.group(1) in with_bars else ticker


def derivative_bases(tickers: Iterable[str]) -> Set[str]:
    """The common-stock tickers behind any warrant, unit or right tickers in `tickers` (to fetch their bars too)."""
    return {m.group(1) for m in (_DERIVATIVE.match(t or "") for t in tickers) if m}


def summary_counts(statuses: Sequence[str]) -> Dict[str, int]:
    out = {"flagged": 0, "checks_out": 0, "pending": 0, "not_judged": 0}
    for s in statuses:
        out[s] = out.get(s, 0) + 1
    return out
