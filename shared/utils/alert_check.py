"""Does an alert say what its sources say? Each statement an alert shows is compared with the stored row or the daily price behind it, and a
difference in side, company, date or size is a flag that carries both texts. Pure; no I/O and no model.

Built 1 January 2027. The worst faults of 31 December (a bet on NO shown as odds of YES, "big bets" of $7, the wrong peer moves) were no crashes:
the logs looked healthy and only reading the alerts showed them. Nothing here changes an alert, and nothing that scores, grades, prompts or trades
reads the result (services/agents/alert_check_job.py stores it, the Operations page shows it).

It compares only what can be settled from a stored value. What it can't settle is not counted as right: `Result.compared` says what was compared.
It does not see: a wrong value the collector itself stored, whether two events belong together (except a country label in a cascade), the direction
of a block trade (the tape does not say who began it), and a scenario's own text.
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

from shared.models.events import event_domain
from shared.utils import bar_moves, bet_words
from shared.utils.alert_citations import cited_ids, cites_alerts, moment
from shared.utils.maritime_behaviour import haversine_nm
from shared.utils.market_entities import country_code
from shared.utils.market_expiry import NEW_YORK, expired
from shared.utils.not_a_ship import is_not_a_ship
from shared.utils.ordinary_names import reads_as_a_word
from shared.utils.sanctions import mmsi_to_country, sanctions_strength

SIDE, COMPANY, DATE, SIZE = "side", "company", "date", "size"
KINDS = (SIDE, COMPANY, DATE, SIZE)
MAX_TEXT = 400
QUOTED_CHARS = 60                   # an alert quotes a headline whole or cut short; this much of it identifies the line
PRICE_SLACK = 0.01                  # a move may lie this far outside the day's own range: adjusted closes, and the minutes around the open
PEERS_OFF = 2                       # this many peers outside their range make a wrong list; one can be a bad daily row
FUTURE_SLACK = timedelta(minutes=10)

Bar = Tuple[float, float, float]                        # (low, high, close) of one session
Bars = Mapping[str, Mapping[date, Bar]]


@dataclass(frozen=True)
class Flag:
    kind: str                       # one of KINDS
    code: str                       # which comparison found it
    says: str                       # the alert's words
    source: str                     # what the stored source says
    event_id: Optional[str] = None


@dataclass
class Result:
    flags: List[Flag] = field(default_factory=list)
    compared: Dict[str, int] = field(default_factory=dict)          # {kind: statements settled, right or wrong}
    missing: int = 0                                                # cited events that were not read
    unread: List[Tuple[str, bool, str]] = field(default_factory=list)       # (kind of line, whether a comparison exists for it, the line)

    def settle(self, kind: str, code: str, right: bool, says: str, source: str, event_id: Optional[str] = None) -> None:
        self.compared[kind] = self.compared.get(kind, 0) + 1
        if not right and not any((f.code, f.event_id, f.says) == (code, event_id, _cut(says)) for f in self.flags):
            self.flags.append(Flag(kind, code, _cut(says), _cut(source), event_id))


def _cut(text: str) -> str:
    text = " ".join(str(text).split())
    return text if len(text) <= MAX_TEXT else text[:MAX_TEXT - 3] + "..."


def _plain(text: Any) -> str:
    return " ".join(str(text or "").split())


def _num(value: Any) -> Optional[float]:
    try:
        return None if value is None or isinstance(value, bool) else float(value)
    except (TypeError, ValueError):
        return None


def _map(value: Any) -> Mapping[str, Any]:
    return value if isinstance(value, Mapping) else {}


def usd(value: float) -> str:
    return f"${value:,.0f}" if value >= 10 else f"${value:,.2f}"


# ── amounts as written ──────────────────────────────────────────────────────────────────────────────────────────────────────────────────

_MONEY = r"\$([\d,]+(?:\.\d+)?)([MmKkBb]?)(?![\d\w])"
_UNIT = {"": 1.0, "k": 1e3, "m": 1e6, "b": 1e9}


def _amount_fits(text: str, real: float) -> bool:
    """Whether the first dollar amount in `text` is `real` as rounded there. "$0.0M" fits $39,310."""
    m = re.search(_MONEY, text)
    if not m:
        return True
    unit = _UNIT[m.group(2).lower()]
    decimals = len(m.group(1).partition(".")[2])
    return abs(float(m.group(1).replace(",", "")) * unit - real) <= 0.51 * unit * 10 ** -decimals + 0.005 * abs(real)


# ── one quoted line against its own stored row ──────────────────────────────────────────────────────────────────────────────────────────

_BET = re.compile(r'"(?:\s*\[[^\]]*\])?, (?P<on>.+) at (?P<odds>[<>]?\d+(?:\.\d+)?)% \(Polymarket\)')
_BIG = re.compile(r'Big (?P<did>bet on|sale of|trade in) (?P<on>.+?) for "')
_BUSY = re.compile(r'Busy betting on ".*"(?:\s*\[[^\]]*\])?: \$[\d,]+ (?P<did>on|from selling) (?P<on>.+) \(Polymarket\)')
_KALSHI = re.compile(r'(?:Large new volume|Busy betting) on .*: (?P<usd>\$[\d,]+)(?:; \$[^;]*)? \(Kalshi\)$')
_AT = re.compile(r" at (?P<odds>[<>]?\d+(?:\.\d+)?)%")
_TICK = re.compile(r"(?P<t>[A-Z][A-Z0-9.\-]*) (?P<way>rose|fell) (?P<pct>\d+(?:\.\d+)?)% in (?P<span>[\w ]+?) on ")
_DAY = re.compile(r"^\W*(?P<t>[A-Z][A-Z0-9.\-]*) (?P<way>up|down) (?P<pct>\d+(?:\.\d+)?)% on the day")
_OPTION = re.compile(r"^(?P<t>[A-Z][A-Z0-9.\-]*): (?:A (?P<who>buyer paid|seller collected)|Someone traded) \$[\d.,]+[MmKk]? (?:for|of) (?P<kind>calls|puts)")
_BLOCK = re.compile(r"\| (?P<t>[A-Z][A-Z0-9.\-]*) \$")
_EPS = re.compile(r"^Earnings (?P<way>beat|miss) \| ")
_UPCOMING = re.compile(r"^Earnings upcoming \| [^|]+\| Date: (?P<day>\d{4}-\d\d-\d\d)")
_LISTED = re.compile(r"\((?:NASDAQ|Nasdaq|NYSE|NYSE American|AMEX)\s*:\s*([A-Z][A-Z.\-]{0,6})\)")


def _bet(line: str, event: Mapping[str, Any], at: datetime, out: Result) -> None:
    data, eid = _map(event.get("prediction_market_data")), str(event["event_id"])
    price, outcome = _num(data.get("price_usd")), str(data.get("outcome") or "").strip()
    if event.get("source") == "polymarket" and price is not None and outcome:
        found = _BET.search(line) or _BIG.search(line) or _BUSY.search(line)
        if found:
            on, no = found.group("on").strip(), outcome.lower() in bet_words.NO
            told = f"The trade was {outcome.upper()} at {price:.1%}" + (f", which puts the chance at {1 - price:.1%}." if no else ".")
            out.settle(SIDE, "bet_side", no == bool(re.match(r"no(?: on\b|$)", on, re.I)), line, told, eid)
            taker = str(data.get("taker_side") or "").upper()           # stored from January 2027; "Betting odds" says nothing of who did what
            did = found.groupdict().get("did")
            if did and did != "trade in" and taker in ("BUY", "SELL"):
                out.settle(SIDE, "bet_sale", (did in ("sale of", "from selling")) == (taker == "SELL"), line,
                           f"The trade was a {'sale' if taker == 'SELL' else 'purchase'} of {outcome.upper()} at {price:.1%}.", eid)
        odds = _AT.search(line, max(found.start("on"), line.rfind('"'))) if found else None
        if odds:
            shown = odds.group("odds")
            near = abs(float(shown.lstrip("<>")) - price * 100) <= (1.01 if shown[0] not in "<>" else 1.0)
            out.settle(SIZE, "bet_odds", near, line, f"The trade's price was {price:.1%}.", eid)
    money = _num(data.get("notional_usd"))
    if money is not None and event.get("source") == "polymarket" and "$" in line:
        big = any(x in line for x in ("Big bet", "Big sale", "Big trade", "Busy betting"))
        if big:
            out.settle(SIZE, "small_bet", money >= bet_words.BIG_BET_USD, line,
                       f"{usd(money)} was traded. Under {usd(bet_words.BIG_BET_USD)} is no big bet.", eid)
            out.settle(SIZE, "amount", _amount_fits(line[line.rfind('"'):], money), line, f"{usd(money)} was traded.", eid)
    volume = _KALSHI.search(line) if event.get("source") == "kalshi" and money is not None else None
    if volume:
        out.settle(SIZE, "amount", _amount_fits(volume.group("usd"), money), line, f"{usd(money)} is stored for this reading.", eid)
    question, ends = data.get("question"), data.get("resolution_date")
    if question:
        traded = moment(event.get("occurred_at")) or at
        out.settle(DATE, "bet_over", not expired(question, ends, min(traded, at)), line,
                   f"Its last day had passed when the trade came in, {traded.astimezone(NEW_YORK):%d %b %H:%M} New York"
                   + (f" (the venue's own end date: {str(ends)[:10]})." if ends else "."), eid)


def _tick(line: str, event: Mapping[str, Any], out: Result) -> None:
    m = _TICK.search(line)
    data = _map(event.get("financial_data")) or _map(event.get("crypto_data"))
    first, last, money = _num(data.get("open_price")), _num(data.get("close_price")), _num(data.get("notional_usd"))
    eid = str(event["event_id"])
    if not m or not first or last is None:
        return
    real = (last / first - 1) * 100
    told = f"{data.get('ticker') or data.get('pair')} went from {first:g} to {last:g}, {real:+.2f}%" + (f", on {usd(money)} traded." if money else ".")
    out.settle(SIDE, "move_side", (real >= 0) == (m.group("way") == "rose") or abs(real) < 0.005, line, told, eid)
    out.settle(SIZE, "move_size", abs(abs(real) - float(m.group("pct"))) <= 0.02, line, told, eid)
    if event.get("financial_data") and money is not None:
        out.settle(SIZE, "tiny_trading", money >= bar_moves.MIN_TRADED_USD, line,
                   f"{told} Under {usd(bar_moves.MIN_TRADED_USD)} one stray print can make the move.", eid)
        out.settle(SIZE, "amount", _amount_fits(line, money), line, told, eid)


def _option(line: str, event: Mapping[str, Any], out: Result) -> None:
    m, data, tags = _OPTION.search(line), _map(event.get("financial_data")), event.get("tags") or []
    if not m:
        return
    eid, kind = str(event["event_id"]), str(data.get("option_type") or "").upper()
    who = "buyer" if "buyer_initiated" in tags else "seller" if "seller_initiated" in tags else None
    told = f"Stored as {kind.lower() or 'an unknown option'}, " + (f"begun by the {who}" if who else "with no side read")
    if kind in ("CALL", "PUT"):
        said = (m.group("who") or "").split(" ")[0] or None
        out.settle(SIDE, "option_side", m.group("kind") == kind.lower() + "s" and said == who, line, told + ".", eid)
    money = _num(data.get("premium_usd"))
    if money:
        out.settle(SIZE, "amount", _amount_fits(line, money), line, f"{told}, {usd(money)} of premium.", eid)


def _earnings(line: str, event: Mapping[str, Any], at: datetime, out: Result) -> None:
    data, eid = _map(event.get("financial_data")), str(event["event_id"])
    got, wanted, beat = _num(data.get("eps_actual")), _num(data.get("eps_estimate")), _EPS.search(line)
    if beat and got is not None and wanted is not None and got != wanted:
        out.settle(SIDE, "earnings_side", (got > wanted) == (beat.group("way") == "beat"), line, f"Earnings per share {got:g} against {wanted:g} expected.", eid)
    m, stored = _UPCOMING.search(line), str(data.get("earnings_report_date") or "")[:10]
    if m:
        today = at.astimezone(NEW_YORK).date().isoformat()
        out.settle(DATE, "report_over", m.group("day") >= today and stored in ("", m.group("day")), line,
                   f"Stored report date {stored or m.group('day')}; the alert is from {today}.", eid)


def _amount(line: str, event: Mapping[str, Any], out: Result) -> None:
    """Block trades, heavy trading, insider trades and coin transfers: the amount as written against the stored one."""
    data = _map(event.get("financial_data")) or _map(event.get("crypto_data"))
    money = _num(data.get("notional_usd"))
    money = _num(data.get("premium_usd")) if money is None else money
    if money and "$" in line:
        out.settle(SIZE, "amount", _amount_fits(line, money), line, f"{usd(money)} is stored for this trade.", str(event["event_id"]))


def _ship(line: str, event: Mapping[str, Any], out: Result) -> None:
    number = _map(event.get("vessel_data")).get("mmsi") or event.get("primary_entity_id")
    name = event.get("primary_entity_name")
    out.settle(COMPANY, "not_a_ship", not is_not_a_ship(number, name), line,
               f"\"{name}\" ({number}) is a fishing-net marker, a buoy or a beacon, not a ship.", str(event["event_id"]))


def _symbol(line: str, event: Mapping[str, Any], out: Result) -> None:
    """The symbol a market line opens with against the one stored with the trade."""
    data = _map(event.get("financial_data")) or _map(event.get("crypto_data"))
    stored = str(data.get("ticker") or data.get("pair") or "").upper()
    m = _TICK.search(line) or _DAY.search(line) or _OPTION.search(line) or _BLOCK.search(line)
    if stored and m:
        out.settle(COMPANY, "symbol", m.group("t") == stored, line, f"The trade is stored under {stored}.", str(event["event_id"]))


def _unread(line: str, kind: str, event: Mapping[str, Any]) -> Optional[Tuple[str, bool, str]]:
    """Why a shown line was not compared: a kind of line with no comparison (False), or one that has a comparison whose wording it no longer
    fits (True). The second means a headline was reworded and this module was not; it must be seen, or the check goes quiet and looks clean."""
    data = _map(event.get("financial_data")) or _map(event.get("crypto_data"))
    if kind == "prediction_market_trade":
        if event.get("source") not in ("polymarket", "kalshi"):
            return kind, False, line
        if re.search(r"Odds (?:of .+ )?(?:jumped|fell) ", line):        # the odds before the move are not stored
            return "odds moved", False, line
        read = (_BET, _BIG, _BUSY) if event.get("source") == "polymarket" else (_KALSHI, re.compile(r"Betting odds: "))
        return None if any(p.search(line) for p in read) else (kind, True, line)
    if kind == "options_flow":
        return None if _OPTION.search(line) else (kind, True, line)
    if kind.startswith("earnings"):
        return None if _EPS.search(line) or _UPCOMING.search(line) or line.startswith("Earnings in line |") else (kind, True, line)
    if kind == "market_anomaly":
        if _TICK.search(line) or _DAY.search(line) or "Heavy trading in " in line:
            return None
        return kind, all(data.get(k) is not None for k in ("open_price", "close_price", "notional_usd")), line
    if kind == "equity_block":
        return None if _BLOCK.search(line) else (kind, True, line)
    if kind in ("insider_trade", "crypto_transfer"):
        return None if "$" in line or "size not disclosed" in line else (kind, True, line)
    return None if kind in NEWS_TYPES or kind.startswith("vessel") else (kind or "no type", False, line)


# ── a headline against the company it is given to ───────────────────────────────────────────────────────────────────────────────────────

NEWS_TYPES = frozenset({"headline", "social_signal"})
_SYMBOL = re.compile(r"[A-Z]{1,5}(?:[.\-][A-Z])?")


def names_it(ticker: str, text: str, names: Sequence[str]) -> bool:
    """Whether a text speaks of a company by its symbol or one of its names."""
    low = text.lower()
    symbol = rf"\${ticker}\b|\({ticker}\)" if len(ticker) < 3 else rf"(?<![A-Za-z]){re.escape(ticker)}(?![A-Za-z])"
    return bool(re.search(symbol, text)) or any(re.search(rf"(?<![a-z]){re.escape(n)}(?![a-z])", low) for n in names if n)


def _named(ticker: str, line: str, text: str, names: Mapping[str, Sequence[str]], out: Result, event_id: Optional[str]) -> None:
    """One headline the alert gives to `ticker`. It settles only two plain cases: an everyday word taken for the company, and a headline that gives
    another company's own listing. A headline that names no company is often about a brand or a person, so it is left unsettled."""
    if reads_as_a_word(ticker, text):
        out.settle(COMPANY, "everyday_word", False, line, f"Given to {ticker}, whose name is only a word here. The headline does not speak of the company.",
                   event_id)
        return
    others = [t for t in _LISTED.findall(text) if t != ticker]
    about = names_it(ticker, text, names.get(ticker, ()))
    if about:
        out.settle(COMPANY, "named", True, line, "", event_id)
    elif others:
        out.settle(COMPANY, "other_company", False, line, f"Given to {ticker}, but the text names {', '.join(dict.fromkeys(others[:3]))} and not {ticker}.",
                   event_id)


def _news(line: str, event: Mapping[str, Any], alert: Mapping[str, Any], names: Mapping[str, Sequence[str]], out: Result) -> None:
    eid = str(event["event_id"])
    tags = [str(t) for t in event.get("tags") or []]
    exposed = {t[len("exposes:"):] for t in tags if t.startswith("exposes:")}       # an oil headline given to a tanker owner on purpose
    subject = str(event.get("primary_entity_id") or "")
    theirs = {str(x) for x in [alert.get("primary_entity_id"), *(alert.get("entity_ids") or [])] if x}
    claimed = {t[len("subject:stock:"):] for t in tags if t.startswith("subject:stock:")} & theirs
    if str(event.get("primary_entity_type") or "").lower() in ("company", "instrument") and _SYMBOL.fullmatch(subject):
        claimed.add(subject)
    text = _plain(f"{event.get('headline') or ''} {event.get('summary') or ''}")
    for ticker in sorted(claimed - exposed):
        _named(ticker, line, text, names, out, eid)
    titled = _NEWS_TITLE.match(_plain(alert.get("summary_headline")))           # names the stock that moved, not the story's subject
    if not titled and eid == str(alert.get("trigger_event_id")) and str(alert.get("primary_entity_id")) == subject:
        outlet = str(event.get("primary_entity_type") or "").lower() == "media_source"
        out.settle(COMPANY, "news_site", not outlet, str(alert.get("summary_headline") or line),
                   f"\"{alert.get('primary_entity_name') or subject}\" is where the story was published, not who it is about: {line}", eid)


# ── prices the alert states against the daily bars ──────────────────────────────────────────────────────────────────────────────────────

def _range(ticker: str, day: date, back: int, bars: Bars) -> Optional[Tuple[float, float, float]]:
    """(lowest, highest, closing) return the stock showed on `day` against its close `back` sessions before; None without both rows. SPY's rows are
    the calendar, so a stock with a hole in its history is not measured over the wrong number of sessions."""
    days, own = sorted(bars.get("SPY", {})), bars.get(ticker, {})
    if day not in days or day not in own or days.index(day) < back:
        return None
    base = own.get(days[days.index(day) - back])
    low, high, close = own[day]
    return (low / base[2] - 1, high / base[2] - 1, close / base[2] - 1) if base and base[2] else None


def _within(move: float, span: Tuple[float, float, float]) -> bool:
    return span[0] - PRICE_SLACK <= move <= span[1] + PRICE_SLACK


def _stated_move(ticker: str, move: float, day: date, back: int, line: str, bars: Bars, out: Result, event_id: Optional[str] = None) -> None:
    span = _range(ticker, day, back, bars)
    if span is None:
        return
    since = "the close before" if back == 1 else f"the close {back} sessions before"
    told = f"On {day} {ticker} stood between {span[0]:+.1%} and {span[1]:+.1%} against {since}, and closed at {span[2]:+.1%}."
    wrong_way = move * span[0] < 0 and move * span[1] < 0
    out.settle(SIDE if wrong_way else SIZE, "stated_move", _within(move, span), line, told, event_id)


_CONTEXT = re.compile(r"^(?P<t>[A-Z][A-Z0-9.\-]*) (?P<pct>[+-]\d+(?:\.\d+)?)% on (?P<day>\d{4}-\d\d-\d\d) \(")
_PEER = re.compile(r"^(?P<t>[A-Z][A-Z0-9.\-]*) (?P<pct>[+-]\d+(?:\.\d+)?)%$")
_NAMING = "Headlines naming it: "


def _context(alert: Mapping[str, Any], names: Mapping[str, Sequence[str]], bars: Bars, out: Result) -> None:
    """The lines added when the alert was raised: a stock's move on a dated session, and the headlines said to name it."""
    ticker = None
    for raw in str(alert.get("description") or "").splitlines():
        line = _plain(raw)
        m = _CONTEXT.match(line)
        if m:
            ticker = m.group("t")
            _stated_move(ticker, float(m.group("pct")) / 100, date.fromisoformat(m.group("day")), 1, line, bars, out)
        elif line.startswith(_NAMING) and ticker:
            for title in line[len(_NAMING):].split(" | "):
                _named(ticker, f"{_NAMING}{title}", title, names, out, None)
        elif re.match(r"[A-Z][A-Z0-9.\-]* .*\d% on \d{4}-\d\d-\d\d", line):
            out.unread.append(("stock move in the alert", True, line))


def _own_move(alert: Mapping[str, Any], at: datetime, bars: Bars, out: Result) -> None:
    """Alerts that state a stock's own move in figures: against its peers, and a move with news."""
    m, rule = _map(alert.get("metrics_summary")), str(alert.get("rule_id") or "")
    move, ticker = _num(m.get("return")), str(alert.get("primary_entity_id") or "")
    local = at.astimezone(NEW_YORK)
    if move is None or not (rule.startswith("DIVERGENCE_") or rule == "STOCK_CATALYST"):
        return
    if rule == "STOCK_CATALYST":
        try:
            day = date.fromisoformat(str(m.get("session"))[:10])
        except ValueError:
            return
    else:
        day = local.date()
        if m.get("session") or not (9, 30) <= (local.hour, local.minute) < (16, 0):         # daily rows hold regular hours only
            return
    five = m.get("horizon") == "5d"
    line = _plain(alert.get("summary_headline"))
    _stated_move(ticker, move, day, 5 if five else 1, line, bars, out)
    listed = [str(x) for x in _map(_map(m.get("brief")).get("peers")).get("members") or []]
    peers = [(p.group("t"), float(p.group("pct")) / 100) for p in map(_PEER.match, listed) if p]
    if listed and not peers:
        out.unread.append(("peer moves", True, ", ".join(listed)))
    spans = [(t, r, _range(t, day, 5 if five else 1, bars)) for t, r in peers]
    known = [(t, r, s) for t, r, s in spans if s is not None]
    if len(known) < 3:
        return
    off = [(t, r, s) for t, r, s in known if not _within(r, s)]
    flips = sum(r * s[2] < 0 for _, r, s in off)
    out.settle(SIDE if flips else SIZE, "peer_moves", len(off) < PEERS_OFF, f"{line} Listed: " + ", ".join(f"{t} {r:+.1%}" for t, r, _ in known),
               ("Over the five sessions to that close: " if five else "At that day's close: ") + ", ".join(f"{t} {s[2]:+.1%}" for t, _, s in known))


def _day_event(line: str, event: Mapping[str, Any], bars: Bars, out: Result) -> None:
    m, at = _DAY.search(line), moment(event.get("occurred_at"))
    if not m or at is None:
        return
    local = at.astimezone(NEW_YORK)
    if (9, 30) <= (local.hour, local.minute) < (16, 0):
        move = float(m.group("pct")) / 100 * (1 if m.group("way") == "up" else -1)
        _stated_move(m.group("t"), move, local.date(), 1, line, bars, out, str(event["event_id"]))


# ── events joined by nothing but a country ──────────────────────────────────────────────────────────────────────────────────────────────

_PAPER = frozenset({"tradfi", "macro", "crypto", "prediction"})
_ABOUT_A_PLACE = frozenset({"climate_stress", "supply_chain_metric"})


def _country(name: Any) -> Optional[str]:
    text = str(name or "").strip()
    return "US" if text.lower() in ("us", "u.s.", "usa", "united states", "america") else country_code(text) if text else None


def _cascade(alert: Mapping[str, Any], events: Mapping[str, Mapping[str, Any]], out: Result) -> None:
    """A "Geopolitical Cascade" in a whole country: a filing or a data release is there only because its market is."""
    m = re.match(r"Geopolitical Cascade \((?P<place>[^)]+)\)", str(alert.get("rule_name") or ""))
    area = _country(m.group("place")) if m else None
    if not area:
        return
    read = [events[i] for i in cited_ids(alert) if i in events]
    loose = [e for e in read if event_domain(e.get("type")) in _PAPER and e.get("type") not in _ABOUT_A_PLACE and _country(e.get("primary_entity_id")) != area]
    if read:
        out.settle(COMPANY, "country_label", not loose, str(alert.get("summary_headline") or alert.get("rule_name")),
                   f"Tied to this only by the label \"{area}\": " + "; ".join(_plain(e.get("headline"))[:110] for e in loose[:3]))


# ── titles that say what moved, when and where ───────────────────────────────────────────────────────────────────────────────────────────

# These rules' alerts get a title of their own under ALERT_TITLES_SAY_WHAT_MOVED, HEADLINE_THEN_MOVE and SHIP_ALERTS_BY_AREA; else it begins with the rule's name.
_TITLED = frozenset({"rule_news_financial_impact", "syn_c55d469697", "rule_news_then_move", "rule_maritime_chokepoint_evasion", "syn_9ad9c726d6"})
_UNIT_MIN = {"minute": 1, "hour": 60, "day": 1440}
_NEWS_TITLE = re.compile(
    r"^(?P<lead>.+?), (?P<when>(?:\d+ [^:,]*?|some before and some )(?P<way>before|after) this story|around the time of this story|in the same minute as this story)"
    r"(?:, S&P 500 (?:flat|[+-][\d.]+%))?: (?P<story>.+)$")
_GAP = re.compile(r"^(?P<a>\d+)(?: (?P<ua>minute|hour|day)s?)?(?: to (?P<b>\d+) (?P<ub>minute|hour|day)s?)? ")
_MOVED = re.compile(r"\b(?P<t>[A-Z][A-Z0-9.=\-]{0,11}) (?P<way>rose|fell) (?P<pct>\d+(?:\.\d+)?)% in (?P<span>\d+ (?:minute|hour|day)s?)\b")
_SHIP_TITLE = re.compile(
    r"^(?P<waters>[^:]+): [^:']*?(?:'(?P<name>.+?)'|without a name, number (?P<number>\w+))(?: \((?P<about>[^)]*)\))? "
    r"(?P<did>silent for (?P<gap>\d+) hours|gone silent|beside ship (?P<other>\d+)(?: \(flag \w+\))? for (?P<hours>\d+) hours|reported a position)")
_AREA_TITLE = re.compile(r"^(?P<waters>[^:]+): (?P<n>\d+) ships? went silent in the last 24 hours, normal is ")
_KNOTS = re.compile(r"last seen (?:stopped|\w+ at (?P<knots>[\d.]+) knots)")
_AWAY = re.compile(r"(?:(?P<a>[\d,]+) to )?(?P<b>[\d,]+) nautical miles away")
_CONTACT = re.compile(r"alongside MMSI (?P<other>\d+) for (?P<hours>[\d.]+)h")


def _moved(event: Mapping[str, Any]) -> Optional[float]:
    """A price line's move in percent, from its stored prices where it has them."""
    data = _map(event.get("financial_data")) or _map(event.get("crypto_data"))
    first, last, m = _num(data.get("open_price")), _num(data.get("close_price")), _MOVED.search(_plain(event.get("headline")))
    if first and last is not None:
        return (last / first - 1) * 100
    return float(m.group("pct")) * (1 if m.group("way") == "rose" else -1) if m else None


def _news_title(title: str, m: "re.Match[str]", read: Sequence[Mapping[str, Any]], out: Result) -> None:
    """"DHT fell 2.1% in 15 minutes, 15 hours before this story: ...": each move against its bar, and the order and distance in time. The index
    beside it is not compared: that takes minute bars, which the check does not read."""
    story = next((e for e in read if str(e.get("type")) not in ("market_anomaly", "price_anomaly")
                  and _plain(e.get("headline"))[:QUOTED_CHARS] == m.group("story")[:QUOTED_CHARS]), None)
    bars = [(x, e) for e in read if str(e.get("type")) in ("market_anomaly", "price_anomaly") for x in [_MOVED.search(_plain(e.get("headline")))] if x]
    times: List[Optional[datetime]] = []
    said = list(_MOVED.finditer(m.group("lead")))
    for move in said:
        same = [(pct, e) for x, e in bars if (x.group("t"), x.group("span")) == (move.group("t"), move.group("span")) for pct in [_moved(e)] if pct is not None]
        if not same:
            times.append(None)
            continue
        up, size = move.group("way") == "rose", float(move.group("pct"))
        told = f"{move.group('t')}'s stored moves over {move.group('span')}: " + ", ".join(f"{p:+.2f}%" for p, _ in same[:5]) + "."
        along = [(p, e) for p, e in same if (p >= 0) == up or abs(p) < 0.05]
        out.settle(SIDE, "title_move", bool(along), title, told)
        fits = [(p, e) for p, e in along if abs(abs(p) - size) <= 0.06]
        if along:
            out.settle(SIZE, "title_move", bool(fits), title, told)
        times.append(moment(max(fits, key=lambda x: abs(x[0]))[1].get("occurred_at")) if fits else None)
    subject = re.match(r"(\S+): \d", m.group("lead")) if not said else None
    if subject:
        times = [moment(e.get("occurred_at")) for e in read if e is not story and str(e.get("type")) not in NEWS_TYPES
                 and str(e.get("primary_entity_id")) == subject.group(1)]
    at = moment(story.get("occurred_at")) if story else None
    gaps = [(t - at).total_seconds() / 60 for t in times if t and at]
    if not gaps or not m.group("way") or m.group("when").startswith("some"):
        return
    after = m.group("way") == "after"
    told = f"The story is from {at:%d %b %H:%M} UTC, the trading from " + ", ".join(f"{t:%d %b %H:%M}" for t in times[:5] if t) + "."
    out.settle(DATE, "title_order", all((g >= -0.5) if after else (g <= 0.5) for g in gaps), title, told)
    span = _GAP.match(m.group("when"))
    if said and len(gaps) == len(said) and span:
        far_unit = _UNIT_MIN[span.group("ub") or span.group("ua")]
        near_unit = _UNIT_MIN[span.group("ua") or span.group("ub")]
        near, far = min(map(abs, gaps)), max(map(abs, gaps))
        ok = (abs(near - int(span.group("a")) * near_unit) <= 0.51 * near_unit + 1
              and abs(far - int(span.group("b") or span.group("a")) * far_unit) <= 0.51 * far_unit + 1)
        out.settle(DATE, "title_gap", ok, title, told)


def _listing(event: Mapping[str, Any]) -> str:
    return {"identified": "on a sanctions list", "listed": "on a sanctions list", "similar": "a name like one on a sanctions list"}.get(
        sanctions_strength(event.get("primary_entity_flags") or []), "not on a sanctions list")


def _ship_title(title: str, m: "re.Match[str]", event: Mapping[str, Any], others: Sequence[Mapping[str, Any]], out: Result) -> None:
    """One ship and its waters against the stored event that set the alert off."""
    eid, number, name = str(event["event_id"]), str(event.get("primary_entity_id") or ""), _plain(event.get("primary_entity_name"))
    vessel, about = _map(event.get("vessel_data")), m.group("about") or ""
    flag, listed = mmsi_to_country(number), _listing(event)
    said_flag = re.search(r"flag (\w+)", about)
    said_list = ("a name like one on a sanctions list" if "resembles" in about else "on a sanctions list" if "sanctions list" in about else "not on a sanctions list")
    right = (m.group("name") == name if m.group("name") else m.group("number") == number) and (said_flag.group(1) if said_flag else None) == (flag or None)
    if "primary_entity_flags" in event:
        right = right and said_list == listed
    out.settle(COMPANY, "title_ship", right, title, f"Stored: {name or 'no name'}, number {number}, flag {flag or 'not known'}, {listed}.", eid)
    region = _plain(event.get("region"))
    if region and region.lower() not in ("unknown waters", "unknown", "none"):
        out.settle(COMPANY, "title_waters", m.group("waters") == region, title, f"The event is stored in {region}.", eid)
    gap, knots, speed = _num(vessel.get("gap_hours")), _num(vessel.get("speed_knots")), _KNOTS.search(title)
    if m.group("gap") and gap is not None:
        out.settle(SIZE, "title_hours", abs(int(m.group("gap")) - gap) <= 0.51, title, f"Stored as silent for {gap:g} hours.", eid)
    if speed and knots is not None:
        fits = abs(float(speed.group("knots")) - knots) <= 0.06 if speed.group("knots") else knots <= 0.5
        out.settle(SIZE, "title_speed", fits, title, f"Last stored speed {knots:g} knots.", eid)
    contact = _CONTACT.search(_plain(event.get("headline")))
    if m.group("other") and contact:
        out.settle(COMPANY, "title_partner", m.group("other") == contact.group("other"), title, f"The other ship is {contact.group('other')}.", eid)
        out.settle(SIZE, "title_hours", abs(int(m.group("hours")) - float(contact.group("hours"))) <= 0.51, title, f"Side by side for {contact.group('hours')} hours.", eid)
    away = _AWAY.search(title)
    places = [(_num(e.get("latitude")), _num(e.get("longitude"))) for e in [event, *others]]
    if away and others and not out.missing and all(a is not None and b is not None for a, b in places):
        real = [haversine_nm(*places[0], *p) for p in places[1:]]
        shown = [float(x.replace(",", "")) for x in away.group("a", "b") if x]
        out.settle(SIZE, "title_distance", all(any(abs(d - x) <= 1 for d in real) for x in shown), title,
                   "The other events lie " + ", ".join(f"{d:,.0f}" for d in sorted(real)[:6]) + " nautical miles away.", eid)


def _area_title(title: str, m: "re.Match[str]", at: datetime, read: Sequence[Mapping[str, Any]], out: Result) -> None:
    """One line for a stretch of water. Only the ships the alert cites are read, so its count is held to at least those; "normal" is not compared."""
    silent = {str(e.get("primary_entity_id")): e for e in read if e.get("type") == "vessel_dark" and _plain(e.get("region")) == m.group("waters")
              and at - timedelta(hours=24) <= (moment(e.get("occurred_at")) or at) <= at
              and not re.match(r"(?:PleasureCraft|Sailing(?:Vessel)?) ", str(e.get("headline") or ""))}
    if silent:          # one may be stored a moment after the count was made
        out.settle(SIZE, "title_count", int(m.group("n")) >= len(silent) - 1, title, f"The alert itself cites {len(silent)} ships gone silent there in those 24 hours.")
    for number, e in silent.items():
        name = _plain(e.get("primary_entity_name"))
        shown = re.search(rf" {re.escape(name)} \((?P<flag>[A-Z]{{2}})?(?:, )?(?P<listed>sanctions list)?\)", title) if name else None
        if shown:
            flag, listed = mmsi_to_country(number), _listing(e)
            right = (shown.group("flag") or None) == (flag or None) and ("primary_entity_flags" not in e or bool(shown.group("listed")) == (not listed.startswith("not")))
            out.settle(COMPANY, "title_ship", right, title, f"Stored: {name}, number {number}, flag {flag or 'not known'}, {listed}.", str(e["event_id"]))


def _title(alert: Mapping[str, Any], at: datetime, events: Mapping[str, Mapping[str, Any]], out: Result) -> None:
    title = _plain(alert.get("summary_headline"))
    if str(alert.get("rule_id") or "") not in _TITLED or not title or title.startswith(_plain(alert.get("rule_name"))):
        return
    read = [events[i] for i in cited_ids(alert) if i in events]
    trigger = events.get(str(alert.get("trigger_event_id")))
    news, area, ship = _NEWS_TITLE.match(title), _AREA_TITLE.match(title), _SHIP_TITLE.match(title)
    if area:
        _area_title(title, area, at, read, out)
    elif ship:
        if trigger and str(trigger.get("type") or "").startswith("vessel"):
            _ship_title(title, ship, trigger, [e for e in read if e is not trigger], out)
    elif news:
        _news_title(title, news, read, out)
    else:
        out.unread.append(("alert title", True, title))


# ── the alert ───────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────

def shown_text(alert: Mapping[str, Any]) -> str:
    return _plain(" ".join(str(x) for x in [alert.get("summary_headline") or "", alert.get("description") or "", *(alert.get("supporting_headlines") or [])]))


def check(alert: Mapping[str, Any], events: Mapping[str, Mapping[str, Any]], bars: Bars, names: Mapping[str, Sequence[str]]) -> Result:
    """One stored alert against `events` ({event id: row}), daily `bars` ({ticker: {day: (low, high, close)}}) and `names` ({ticker: lower-case
    names}). An event is compared only when the alert shows its headline."""
    out, at = Result(), moment(alert.get("detected_at")) or datetime.now(timezone.utc)
    text, read, shown = shown_text(alert), 0, 0
    for eid in [] if cites_alerts(alert) else cited_ids(alert):
        event = events.get(eid)
        if event is None:
            out.missing += 1
            continue
        read += 1
        line = _plain(event.get("headline") or event.get("summary"))
        if not line or line[:QUOTED_CHARS] not in text:
            continue
        shown += 1
        kind, when = str(event.get("type") or ""), moment(event.get("occurred_at"))
        left = _unread(line, kind, event)
        if left:
            out.unread.append(left)
        if when and not kind.startswith(("earnings", "macro", "economic")):
            out.settle(DATE, "from_the_future", when <= at + FUTURE_SLACK, line, f"The event is dated {when:%d %b %H:%M} UTC, after the alert ({at:%d %b %H:%M}).", eid)
        if kind in NEWS_TYPES:
            _news(line, event, alert, names, out)
        elif kind == "prediction_market_trade":
            _bet(line, event, at, out)
        elif kind == "options_flow":
            _symbol(line, event, out)
            _option(line, event, out)
        elif kind.startswith("earnings"):
            _earnings(line, event, at, out)
        elif kind.startswith("vessel"):
            _ship(line, event, out)
        elif kind == "market_anomaly" and _TICK.search(line):
            _symbol(line, event, out)
            _tick(line, event, out)
        elif kind == "market_anomaly" and _DAY.search(line):
            _symbol(line, event, out)
            _day_event(line, event, bars, out)
        elif kind in ("equity_block", "market_anomaly", "insider_trade", "crypto_transfer"):
            _symbol(line, event, out)
            _amount(line, event, out)
    if read and not shown:
        out.unread.append(("alert without its events' headlines", False, str(alert.get("summary_headline") or alert.get("rule_name") or "")))
    _cascade(alert, events, out)
    _title(alert, at, events, out)
    _context(alert, names, bars, out)
    _own_move(alert, at, bars, out)
    return out


def tickers_of(alert: Mapping[str, Any], events: Mapping[str, Mapping[str, Any]]) -> List[str]:
    """Every symbol whose daily rows or names `check` would look up for this alert."""
    found = [str(alert.get("primary_entity_id") or ""), *map(str, alert.get("entity_ids") or [])]
    found += [p.group("t") for p in map(_PEER.match, map(str, _map(_map(_map(alert.get("metrics_summary")).get("brief")).get("peers")).get("members") or []))
              if p]
    found += [m.group("t") for m in (_CONTEXT.match(_plain(x)) for x in str(alert.get("description") or "").splitlines()) if m]
    for eid in cited_ids(alert):
        event = events.get(eid) or {}
        found += [str(event.get("primary_entity_id") or "")]
        m = _DAY.search(_plain(event.get("headline")))
        found += [m.group("t")] if m else []
    return sorted({t for t in found if _SYMBOL.fullmatch(t)})


def summary(results: Iterable[Result]) -> Dict[str, Any]:
    """The day in counts and the lines that could not be compared: alerts read, alerts where anything could be settled, alerts with a flag, and statements settled and wrong by kind."""
    done = list(results)
    unread: Dict[str, Dict[str, Any]] = {}
    for r in done:
        for kind, known, _ in r.unread:         # an alert counts once for each kind of line
            unread.setdefault(f"{kind}{':reworded' if known else ''}", {"kind": kind, "reworded": known, "lines": 0, "alerts": 0, "example": ""})
        for key in {f"{kind}{':reworded' if known else ''}" for kind, known, _ in r.unread}:
            unread[key]["alerts"] += 1
        for kind, known, line in r.unread:
            row = unread[f"{kind}{':reworded' if known else ''}"]
            row["lines"], row["example"] = row["lines"] + 1, row["example"] or _cut(line)
    return {"alerts": len(done), "settled": sum(bool(r.compared) for r in done), "flagged": sum(bool(r.flags) for r in done),
            "events_not_read": sum(r.missing for r in done),
            "reworded": sum(any(known for _, known, _ in r.unread) for r in done),
            "unread": sorted(unread.values(), key=lambda u: (not u["reworded"], -u["alerts"])),
            "kinds": {k: {"compared": sum(r.compared.get(k, 0) for r in done), "wrong": sum(f.kind == k for r in done for f in r.flags)} for k in KINDS}}


__all__ = ["Bars", "COMPANY", "DATE", "Flag", "KINDS", "Result", "SIDE", "SIZE", "check", "names_it", "shown_text", "summary", "tickers_of", "usd"]
