"""
shared/utils/ownership.py

Who owns what, from 13F filings -- the pure half: parsing, aggregation and the
"follow the money" measures. The collector that fetches and writes lives in
services/collector-filings/ownership.py.

Measured on 4 October: the graph's ownership was 72 OWNS edges from the top
holdings of nine hedge-fund 13Fs, plus 12 OWNED_BY extraction artifacts ("MSFT
OWNED_BY finnhub_equities", "400 shares OWNED_BY TJX", now deleted). Only top
holdings reached the graph, never a stake as a share of the company, and the
managers that own most of the market -- BlackRock, Vanguard, State Street,
Fidelity -- were not tracked at all.
"""

from __future__ import annotations

import xml.etree.ElementTree as ET
from dataclasses import dataclass
from typing import IO, Any, Dict, Iterable, Iterator, List, Mapping, Optional, Sequence, Set, Tuple


@dataclass(frozen=True)
class Filer:
    filer_id: str
    name: str
    listed_as: Optional[str] = None   # the filer's own ticker, or its parent's
    listed_via: str = ""              # "self" or "parent"


# CIKs confirmed against EDGAR's submissions API on 4 October 2026. BlackRock
# reorganised in 2024: 0001364742 is now "BlackRock Finance" with no 13F since
# 2024, and the listed parent files as 0002012383.
OWNERSHIP_FILERS: Dict[str, Filer] = {
    "0002012383": Filer("BLACKROCK", "BlackRock, Inc.", "BLK", "self"),
    "0000102909": Filer("VANGUARD", "Vanguard Group"),
    "0000093751": Filer("STATE_STREET", "State Street Corp", "STT", "self"),
    "0000315066": Filer("FIDELITY", "FMR LLC"),
    "0000080255": Filer("T_ROWE_PRICE", "T. Rowe Price Associates", "TROW", "parent"),
    "0001214717": Filer("GEODE", "Geode Capital Management"),
    "0000902219": Filer("WELLINGTON", "Wellington Management Group"),
    "0001562230": Filer("CAPITAL_INTERNATIONAL", "Capital International Investors"),
    "0000884546": Filer("SCHWAB_IM", "Charles Schwab Investment Management", "SCHW", "parent"),
    "0000895421": Filer("MORGAN_STANLEY", "Morgan Stanley", "MS", "self"),
    "0000019617": Filer("JPMORGAN", "JPMorgan Chase & Co", "JPM", "self"),
    "0000886982": Filer("GOLDMAN_SACHS", "Goldman Sachs Group", "GS", "self"),
    "0000070858": Filer("BANK_OF_AMERICA", "Bank of America Corp", "BAC", "self"),
    "0000073124": Filer("NORTHERN_TRUST", "Northern Trust Corp", "NTRS", "self"),
    "0000914208": Filer("INVESCO", "Invesco Ltd.", "IVZ", "self"),
    "0001067983": Filer("BERKSHIRE_HATHAWAY", "Berkshire Hathaway Inc", "BRK-B", "self"),
    "0001350694": Filer("BRIDGEWATER", "Bridgewater Associates"),
    "0001423053": Filer("CITADEL", "Citadel Advisors"),
    "0001037389": Filer("RENAISSANCE", "Renaissance Technologies"),
    "0001336528": Filer("PERSHING_SQUARE", "Pershing Square Capital Management"),
}

BIG_THREE = ("BLACKROCK", "VANGUARD", "STATE_STREET")


def _local(tag: str) -> str:
    return tag.rsplit("}", 1)[-1]


def iter_infotable(source: IO[bytes]) -> Iterator[Dict[str, object]]:
    """Positions from a 13F information table, one at a time.

    Streamed and cleared as it goes: BlackRock's table is 23 MB, and parsed
    whole it would not fit in the collector's memory. Option rows (putCall) are
    skipped -- a put is not a stake.
    """
    for _, elem in ET.iterparse(source, events=("end",)):
        if _local(elem.tag) != "infoTable":
            continue
        row: Dict[str, object] = {}
        for child in elem.iter():
            name = _local(child.tag)
            text = (child.text or "").strip()
            if name == "nameOfIssuer":
                row["issuer"] = text
            elif name == "cusip":
                row["cusip"] = text.upper()
            elif name == "value":
                row["value"] = _num(text)
            elif name == "sshPrnamt":
                row["shares"] = _num(text)
            elif name == "sshPrnamtType":
                row["share_type"] = text.upper()
            elif name == "putCall":
                row["put_call"] = text
        elem.clear()
        if row.get("put_call") or row.get("share_type") == "PRN":
            continue
        if row.get("cusip") and row.get("shares"):
            yield row


def _num(text: str) -> float:
    import math
    try:
        v = float(str(text).replace(",", ""))
        return v if math.isfinite(v) else 0.0
    except (TypeError, ValueError):
        return 0.0


def aggregate_by_cusip(rows: Iterable[Dict[str, object]]) -> Dict[str, Dict[str, object]]:
    """One position per security: a manager reports a holding once per
    sub-adviser and voting arrangement, so the same CUSIP repeats."""
    out: Dict[str, Dict[str, object]] = {}
    for r in rows or ():
        if not isinstance(r, dict) or not r.get("cusip"):
            continue
        key = str(r["cusip"])[:9]
        acc = out.setdefault(key, {"issuer": r.get("issuer", ""), "cusip": key, "shares": 0.0, "value": 0.0})
        acc["shares"] = float(acc["shares"]) + _num(r.get("shares") or 0.0)
        acc["value"] = float(acc["value"]) + _num(r.get("value") or 0.0)
    return out


def pct_outstanding(shares: float, shares_outstanding: Optional[float]) -> Optional[float]:
    """A stake as a share of the company, or None when the denominator is wrong.

    Over 100% is not a stake, it is a mismatched denominator: Berkshire's class
    B position came out at 8,415% of BRK-B against a share count for another
    class. Unknown is reported as unknown.
    """
    import math
    if (
        shares is None
        or not shares_outstanding
        or not (math.isfinite(float(shares)) and math.isfinite(float(shares_outstanding)))
        or float(shares) < 0
        or float(shares_outstanding) <= 0
    ):
        return None
    pct = 100.0 * float(shares) / float(shares_outstanding)
    return round(pct, 3) if pct <= 100.0 else None


def stake_pct(shares: float, value_usd: float, shares_out: Optional[float],
              market_cap_usd: Optional[float]) -> Optional[float]:
    """A stake as a share of the company: shares held over shares outstanding.

    Shares are what a 13F reports exactly, so they are primary. The market-value
    figure is used only when the share counts are for different classes, which
    shows as an implied price gap no market move explains: Berkshire's class B
    position against a class A share count gave 8,415%, a thousandfold gap. A
    plain disagreement is not that -- the 13F is priced at quarter end and the
    market cap today, and Intuit's implied price had fallen from $662 to $275, so
    an override on a 2x gap turned Vanguard's 10.6% into 25.5%.
    """
    by_shares = pct_outstanding(shares, shares_out)
    by_value = None
    if market_cap_usd and market_cap_usd > 0 and value_usd > 0:
        v = 100.0 * float(value_usd) / float(market_cap_usd)
        by_value = round(v, 3) if v <= 100.0 else None
    if by_shares is None:
        return by_value
    if shares > 0 and shares_out and market_cap_usd and value_usd > 0:
        filed_price = float(value_usd) / float(shares)
        market_price = float(market_cap_usd) / float(shares_out)
        if filed_price > 0 and market_price > 0 and max(filed_price / market_price, market_price / filed_price) > 10.0:
            return by_value
    return by_shares


# Companies an OSINT event can reach without being quoted: the defence primes,
# and the graph's sectors where physical events move prices.
DEFENSE_PRIMES = ("LMT", "NOC", "RTX", "GD", "LHX", "HII", "BA", "LDOS", "BAH")
OSINT_SECTORS = ("Aerospace & Defense", "Energy", "Semiconductors", "Metals & Mining")


def value_scale(positions: Dict[str, Dict[str, object]]) -> float:
    """1, or 1000 for a table still reported in thousands of dollars.

    Values have been in dollars since 2023, and T. Rowe Price Associates' table
    still read as $3 billion for a manager of about $1 trillion. An implied
    average price under a dollar a share is the tell.
    """
    shares = sum(float(p["shares"]) for p in positions.values())
    value = sum(float(p["value"]) for p in positions.values())
    if shares <= 0:
        return 1.0
    return 1000.0 if value / shares < 1.0 else 1.0


# ── Follow-the-money measures over {ticker: {filer_id: pct_outstanding}} ─────

def top_holders(holders: Dict[str, float], n: int = 5) -> List[Tuple[str, float]]:
    return sorted(((f, p) for f, p in holders.items() if p is not None), key=lambda x: -x[1])[:n]


def big_three_share(holders: Dict[str, float]) -> float:
    """Combined stake of BlackRock, Vanguard and State Street, in percent."""
    return round(sum(holders.get(f) or 0.0 for f in BIG_THREE), 3)


def common_ownership(a: Dict[str, float], b: Dict[str, float]) -> float:
    """The stake two companies' shareholders hold in both: sum over filers of
    the smaller of the two percentages. 0 shares no holder; a high number means
    the same few institutions sit on both registers."""
    return round(sum(min(a[f], b[f]) for f in set(a) & set(b) if a[f] and b[f]), 3)


def cross_holdings(
    stakes: Dict[str, Dict[str, float]], listed: Dict[str, str],
) -> List[Tuple[str, str, float, Optional[float]]]:
    """Listed institutions that hold each other.

    `stakes` is {filer_id: {ticker: pct}}; `listed` is {filer_id: own ticker}.
    Returns (filer_a, filer_b, a's stake in b, b's stake in a or None), one row
    per ordered pair where a holds b. A pair holding each other is the cycle the
    ownership graph exists to show.
    """
    out = []
    by_ticker = {t: f for f, t in listed.items()}
    for a, held in stakes.items():
        for ticker, pct in held.items():
            b = by_ticker.get(ticker)
            if not b or b == a or not pct:
                continue
            back = stakes.get(b, {}).get(listed.get(a, ""), None)
            out.append((a, b, pct, back))
    return sorted(out, key=lambda r: -r[2])


# ── Reading what the collector stored (shared by the API and reasoning) ──────

HOLDERS_KEY = "sentinel:ownership:holders:{ticker}"
MCAP_KEY = "sentinel:mcap_usd:{ticker}"         # USD market cap, from Finnhub's profile
FILER_KEY = "sentinel:ownership:filer:{filer_id}"


def index_entries(blob: Dict[str, object]) -> List[Tuple[str, Dict[str, object]]]:
    """(ticker, holder record) for each position in a stored filer blob: what
    the per-company holders index (HOLDERS_KEY) should hold for this filer.

    The index used to be written one company at a time between graph writes,
    so a timeout part-way left it covering ~100 of a filer's ~500 companies
    (Apple, Walmart and Amazon among the missing) while the blob was complete.
    Deriving it from the blob lets it be rewritten in one go, and repaired.
    """
    period = blob.get("period")
    name = blob.get("name")
    out: List[Tuple[str, Dict[str, object]]] = []
    for h in blob.get("holdings") or []:  # type: ignore[union-attr]
        ticker = str(h.get("ticker") or "").upper()
        if not ticker:
            continue
        out.append((ticker, {
            "filer": name, "shares": h.get("shares"), "value_usd": h.get("value_usd"),
            "pct_outstanding": h.get("pct_outstanding"), "period": h.get("period") or period,
        }))
    return out


# ── Managers whose holdings moved to other filers ────────────────────────────
#
# A 13F-NT holds no positions: it names the managers that report them. Vanguard Group has filed only notices since the March 2026 quarter
# (ten Vanguard companies report instead), and Pershing Square Capital Management since the June one, so "the latest 13F-HR" stayed at
# December and March for good. The named managers' reports are added up under the tracked name. They are kept apart from HOLDERS_KEY and
# FILER_KEY, which scenario prompts read, until the late-December agent read is done; pages read both through current_holders.

REGROUPED_HOLDERS_KEY = "sentinel:ownership:regrouped_holders:{ticker}"   # hash: filer_id -> holder record, or {"gone": true, "period"}
REGROUPED_FILER_KEY = "sentinel:ownership:regrouped_filer:{filer_id}"
REGROUPED_MANAGERS_KEY = "sentinel:ownership:regrouped_managers"          # hash: filer_id -> {"name", "ciks"}


@dataclass(frozen=True)
class Cover:
    """What a 13F's cover page says about it."""
    amendment: str                # "", "RESTATEMENT" or "NEW HOLDINGS"
    managers: Tuple[str, ...]     # ten-digit CIKs of the managers that report this one's holdings
    unnamed: int                  # managers listed without a CIK, which cannot be followed


def parse_cover(xml: bytes) -> Cover:
    amendment, managers, unnamed = "", [], 0
    for elem in ET.fromstring(xml).iter():
        name = _local(elem.tag)
        if name == "amendmentType":
            amendment = (elem.text or "").strip().upper()
        elif name == "otherManagersInfo":       # the summary page's otherManagers2Info is a different list: managers included in this report
            for manager in elem:
                cik = next(((c.text or "").strip() for c in manager if _local(c.tag) == "cik"), "")
                if cik.isdigit():
                    managers.append(cik.zfill(10))
                else:
                    unnamed += 1
    return Cover(amendment, tuple(dict.fromkeys(managers)), unnamed)


def thirteen_f_filings(recent: Mapping[str, Sequence[Any]]) -> List[Dict[str, str]]:
    """The 13F filings in EDGAR's `filings.recent`, newest first as listed there."""
    return [{"form": form, "accession": recent["accessionNumber"][i], "period": recent["reportDate"][i], "filed": recent["filingDate"][i]}
            for i, form in enumerate(recent.get("form") or []) if str(form).startswith("13F-") and recent["reportDate"][i]]


def standing_notice(filings: Sequence[Mapping[str, str]], period: Optional[str] = None) -> Optional[Mapping[str, str]]:
    """The filer's notice for `period` (its newest when None), or None when it reported holdings of its own for that quarter."""
    period = period or max((f["period"] for f in filings), default="")
    of_period = [f for f in filings if f["period"] == period]
    if any(f["form"].startswith("13F-HR") for f in of_period):
        return None
    return next((f for f in of_period if f["form"].startswith("13F-NT")), None)


def reports_in_force(reports: Sequence[Tuple[str, str]]) -> List[str]:
    """The accessions that make up a quarter's holdings, from (accession, amendment type), oldest first: the latest original or restatement
    and the new-holdings amendments after it. Same rule as f13_filings in shared/utils/sec_holdings.py."""
    bases = [k for k, (_, kind) in enumerate(reports) if kind != "NEW HOLDINGS"]
    return [accession for accession, _ in (reports[bases[-1]:] if bases else [])]


def add_positions(tables: Iterable[Mapping[str, Mapping[str, object]]]) -> Dict[str, Dict[str, object]]:
    """Several managers' positions as one. Each share is on one manager's report only, so adding them counts nothing twice."""
    return aggregate_by_cusip(p for table in tables for p in table.values())


def tickers_gone(blobs: Iterable[Optional[Mapping[str, Any]]], current: Iterable[str]) -> List[str]:
    """Tickers earlier filings held and the current one does not, so an old record cannot show through."""
    before = {str(h.get("ticker") or "").upper() for b in blobs if b for h in b.get("holdings") or []}
    before |= {str(t) for b in blobs if b for t in b.get("gone") or []}
    return sorted(before - set(current) - {""})


def newer_records(base: Mapping[str, Dict[str, Any]], regrouped: Mapping[str, Dict[str, Any]]) -> Dict[str, Dict[str, Any]]:
    """`base` with each filer's record replaced by its regrouped one, or removed when that one says the stock is gone. A filer that reports
    for itself again for a later quarter keeps its own record."""
    out = dict(base)
    for filer_id, record in regrouped.items():
        if str(record.get("period") or "") < str((out.get(filer_id) or {}).get("period") or ""):
            continue
        if record.get("gone"):
            out.pop(filer_id, None)
        else:
            out[filer_id] = record
    return out


def group_holders(rows: Iterable[Mapping[str, Any]], managers: Mapping[str, Mapping[str, Any]], n: int = 5) -> List[Dict[str, Any]]:
    """The `n` largest holders from rows of (cik, name, share), one line for the managers that report for one tracked filer."""
    owner = {int(cik): str(g["name"]) for g in managers.values() for cik in g.get("ciks") or []}
    shares: Dict[str, float] = {}
    for r in rows:
        name = owner.get(int(r.get("cik") or 0), str(r.get("name") or ""))
        shares[name] = shares.get(name, 0.0) + _num(r.get("share") or 0.0)
    return [{"name": name, "share": share} for name, share in sorted(shares.items(), key=lambda kv: -kv[1])[:n]]


async def _read_hash(raw: Any, key: str) -> Dict[str, Dict[str, Any]]:
    import json

    out: Dict[str, Dict[str, Any]] = {}
    for k, v in (await raw.hgetall(key) or {}).items():
        try:
            out[k.decode() if isinstance(k, bytes) else k] = json.loads(v)
        except (TypeError, ValueError):
            continue
    return out


async def current_holders(raw: Any, ticker: str) -> Dict[str, Dict[str, Any]]:
    """read_holders for the pages: filers that report through other managers have their newest quarter."""
    return newer_records(await read_holders(raw, ticker), await _read_hash(raw, REGROUPED_HOLDERS_KEY.format(ticker=str(ticker).upper())))


async def current_filer(raw: Any, filer_id: str) -> Optional[Dict[str, Any]]:
    """A filer's stored filing for the pages: the newer of its own report and the managers' that report for it."""
    import json

    blobs = [json.loads(b) for b in (await raw.get(REGROUPED_FILER_KEY.format(filer_id=filer_id)), await raw.get(FILER_KEY.format(filer_id=filer_id))) if b]
    return max(blobs, key=lambda b: str(b.get("period") or "")) if blobs else None


async def regrouped_managers(raw: Any) -> Dict[str, Dict[str, Any]]:
    return await _read_hash(raw, REGROUPED_MANAGERS_KEY)


async def read_holders(raw, ticker: str) -> Dict[str, Dict[str, object]]:
    """{filer_id: {filer, shares, value_usd, pct_outstanding, period}} for a ticker."""
    import json

    data = await raw.hgetall(HOLDERS_KEY.format(ticker=str(ticker).upper()))
    out: Dict[str, Dict[str, object]] = {}
    for k, v in (data or {}).items():
        key = k.decode() if isinstance(k, bytes) else k
        try:
            out[key] = json.loads(v)
        except (TypeError, ValueError):
            continue
    return out


def holder_pcts(holders: Dict[str, Dict[str, object]]) -> Dict[str, float]:
    return {f: float(h["pct_outstanding"]) for f, h in holders.items()
            if h.get("pct_outstanding") is not None}


def holders_line(ticker: str, holders: Dict[str, Dict[str, object]], n: int = 3) -> str:
    """One prompt line: the largest reported holders of a company."""
    pcts = holder_pcts(holders)
    if not pcts:
        return ""
    names = {f: str(h.get("filer") or f) for f, h in holders.items()}
    top = ", ".join(f"{names[f]} {p:.1f}%" for f, p in top_holders(pcts, n))
    b3 = big_three_share(pcts)
    return f"{ticker}: {top}" + (f" (BlackRock+Vanguard+State Street {b3:.1f}%)" if b3 else "")


# -- quarter-on-quarter changes ----------------------------------------------
#
# Which tracked institutions opened, exited, added to or cut a position between
# two 13F periods, and where several moved the same way. A single manager
# trimming 3% is rebalancing; three managers each adding 10% or more in one
# quarter is a flow worth naming.

CHANGES_KEY = "sentinel:ownership:changes:{period}"
CHANGE_THRESHOLD = 0.10      # a 10% change in shares held, or a new / exited line
MIN_FILERS_AGREEING = 3
# Buyers must outnumber sellers at least this many times over for a flow.
MIN_AGREEMENT_RATIO = 2.0

# Whose changes count toward a flow: active, fundamental managers, whose
# position changes are decisions. Index managers (including Invesco, whose book
# is dominated by QQQ) follow index flows; dealer and quant books (Citadel, the
# bank broker-dealers, Renaissance) and Bridgewater's systematic equity book
# churn with hedging and rebalancing. Measured on the June 2026 quarter:
# counting everyone flagged 442 of 550 changed tickers; these six, with the
# 25% floor below, flag 28 of 388.
FLOW_FILERS = frozenset({
    "FMR LLC", "T. Rowe Price Associates", "Capital International Investors",
    "Wellington Management Group", "Berkshire Hathaway Inc",
    "Pershing Square Capital Management",
})
# An add or cut must be at least this large to count toward a flow; new and
# exited positions always count.
FLOW_MIN_CHANGE = 0.25


def holding_changes(previous, current):
    """Per-ticker change for one filer between two periods.

    `previous` and `current` are lists of {"ticker", "shares"}; returns
    {ticker: {"kind": "new"|"exit"|"add"|"cut", "change": fraction or None}},
    leaving out changes smaller than CHANGE_THRESHOLD.
    """
    prev = {str(h["ticker"]): float(h.get("shares") or 0) for h in previous or []}
    curr = {str(h["ticker"]): float(h.get("shares") or 0) for h in current or []}
    out = {}
    for t in set(prev) | set(curr):
        p, c = prev.get(t, 0.0), curr.get(t, 0.0)
        if p <= 0 and c > 0:
            out[t] = {"kind": "new", "change": None}
        elif p > 0 and c <= 0:
            out[t] = {"kind": "exit", "change": None}
        elif p > 0:
            ch = (c - p) / p
            if ch >= CHANGE_THRESHOLD:
                out[t] = {"kind": "add", "change": round(ch, 4)}
            elif ch <= -CHANGE_THRESHOLD:
                out[t] = {"kind": "cut", "change": round(ch, 4)}
    return out


SPLIT_DATES_KEY = "sentinel:corporate_actions:splits"      # hash: ticker -> JSON list of split ex-dates (ISO)


def period_of_tags(tags: Optional[Iterable[str]]) -> str:
    """The quarter end a flow event's `period:YYYY-MM-DD` tag names, or ''."""
    return next((str(t).split(":", 1)[1] for t in tags or [] if str(t).startswith("period:")), "")


def published_flow_keys(archived: Iterable[Mapping[str, Any]]) -> Set[Tuple[str, str]]:
    """{(ticker, quarter)} of 13F flow events already in the archive. Rows carry `ticker` and `tags`."""
    out: Set[Tuple[str, str]] = set()
    for r in archived:
        period = period_of_tags(r.get("tags"))
        if period and r.get("ticker"):
            out.add((str(r["ticker"]).upper(), period))
    return out


def unpublished_flows(rows: Iterable[Sequence[Any]], published: Set[Tuple[str, str]]) -> List[Sequence[Any]]:
    """The history path's rows (ticker at index 5, tags at index 4) minus any ticker and quarter the live path already
    archived. The two paths use different event ids, so ON CONFLICT never caught the overlap: 25 quarters were archived twice."""
    return [r for r in rows if (str(r[5]).upper(), period_of_tags(r[4])) not in published]


def previous_period(period):
    """The quarter end before `period` ("2026-06-30" -> "2026-03-31")."""
    from datetime import date as _date
    d = _date.fromisoformat(period)
    m = d.month - 3
    y = d.year - (1 if m <= 0 else 0)
    m = m + 12 if m <= 0 else m
    nxt = _date(y + (m == 12), (m % 12) + 1, 1)
    return (nxt - __import__("datetime").timedelta(days=1)).isoformat()


def split_tickers_in(split_dates, start, end):
    """Tickers with a split or reverse split whose ex-date falls in (start, end].

    13F reports shares held at the quarter end, unadjusted. A 2-for-1 split between two quarter ends reads as every
    holder adding 100%, and the aggregate then called it institutional accumulation. `split_dates` maps a ticker to its
    ISO ex-dates (SPLIT_DATES_KEY, filled from the broker's corporate-actions feed); `start` and `end` are ISO dates."""
    out = set()
    for ticker, dates in (split_dates or {}).items():
        for d in dates or []:
            if start < str(d) <= end:
                out.add(str(ticker).upper())
                break
    return frozenset(out)


def aggregate_changes(per_filer, filers=FLOW_FILERS, split_tickers=frozenset()):
    """Across filers: {ticker: {"buyers": [...], "sellers": [...], "flow": +1|-1|0}}.

    `per_filer` maps a filer name to its `holding_changes`; only names in
    `filers` count (None counts all). `flow` is +1 (accumulation) or -1
    (distribution) only when at least MIN_FILERS_AGREEING filers moved that way
    and they outnumber the other side at least MIN_AGREEMENT_RATIO times over.
    `split_tickers` (split_tickers_in) are tickers whose share count changed by a split in the period: their adds and
    cuts are not holder decisions and are left out; new and exited lines are not affected by a split.
    """
    out = {}
    for filer, changes in per_filer.items():
        if filers is not None and filer not in filers:
            continue
        for t, ch in changes.items():
            if t in split_tickers and ch["kind"] in ("add", "cut"):
                continue
            if ch["kind"] in ("add", "cut") and abs(ch.get("change") or 0.0) < FLOW_MIN_CHANGE:
                continue
            row = out.setdefault(t, {"buyers": [], "sellers": [], "flow": 0})
            (row["buyers"] if ch["kind"] in ("new", "add") else row["sellers"]).append(filer)
    for row in out.values():
        b, s = len(row["buyers"]), len(row["sellers"])
        if b >= MIN_FILERS_AGREEING and b >= MIN_AGREEMENT_RATIO * s:
            row["flow"] = 1
        elif s >= MIN_FILERS_AGREEING and s >= MIN_AGREEMENT_RATIO * b:
            row["flow"] = -1
    return out
