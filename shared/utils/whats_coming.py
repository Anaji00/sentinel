"""
shared/utils/whats_coming.py

The "what's coming" timeline (reports/Everyday reader features - 16 Dec.md, F1): company results, the headline economic releases, Fed
rate decisions and Treasury auctions over the next days, in one list grouped by day, plus what came out in the last few days.

Pure: rows and page text in, timeline entries out. services/agents/everyday_job.py fetches the publishers' own schedules (BLS's
per-release schedule pages, BEA's release schedule page, the Fed's FOMC calendar page, TreasuryDirect's upcoming auctions) into Redis;
services/api_gateway/routes/everyday.py reads those keys, and earnings_estimates, stored macro releases and treasury_auctions results from
the database. FRED is not used: its terms are not accepted.
"""
from __future__ import annotations

import re
from datetime import date, timedelta
from typing import Any, Dict, Iterable, List, Literal, Mapping, Optional, Sequence, Set, Tuple, TypedDict

Kind = Literal["earnings", "release", "fomc", "auction", "trial", "fda"]
Importance = Literal["high", "normal", "low"]

MAX_DAYS = 30
RECENT_DAYS = 3

# Written by services/agents/everyday_job.py as {"at": ISO time, "rows": [...]}; read by the /everyday/coming route. A missing key means
# "not collected yet", never "nothing scheduled".
BEA_SCHEDULE_KEY = "sentinel:everyday:bea_schedule"
BLS_SCHEDULE_KEY = "sentinel:everyday:bls_schedule"
FOMC_KEY = "sentinel:everyday:fomc"
AUCTIONS_KEY = "sentinel:everyday:auctions"
# Biotech dates (17 Dec 2026, expansion N4): Phase 3 trials whose main results are due, from ClinicalTrials.gov, and FDA advisory
# committee meetings on a listed company's product, from the FDA's own calendar. Both public US government sources, free, no key.
TRIALS_KEY = "sentinel:everyday:trials"
FDA_KEY = "sentinel:everyday:fda"

# BLS per-release schedule pages (bls.gov/schedule/news_release/<slug>.htm) -> (what a reader calls it, what it measures, importance).
BLS_RELEASES: Dict[str, Tuple[str, str, Importance]] = {
    "empsit": ("Jobs report", "Payrolls and the unemployment rate", "high"),
    "cpi": ("Consumer prices (CPI)", "Inflation in what households pay", "high"),
    "ppi": ("Producer prices (PPI)", "Inflation in what businesses are paid", "normal"),
    "jolts": ("Job openings (JOLTS)", "Openings, hires and quits", "normal"),
    "eci": ("Employment cost index", "Wages and benefits per hour worked", "normal"),
}

# BEA release titles markets move on -> (what a reader calls it, one line on what it measures, importance). BEA's schedule also lists
# state, industry and experimental releases; those are left out.
KEY_RELEASES: Tuple[Tuple[re.Pattern, str, str, Importance], ...] = (
    (re.compile(r"^GDP\b|Gross Domestic Product", re.I), "GDP", "How fast the economy grew", "high"),
    (re.compile(r"Personal Income and Outlays", re.I), "Personal income and spending (PCE)", "Includes the Fed's preferred inflation gauge",
     "high"),
    (re.compile(r"International Trade in Goods and Services", re.I), "Trade balance", "Exports against imports", "normal"),
    (re.compile(r"International Transactions", re.I), "Current account", "Trade and investment flows with the rest of the world", "normal"),
)
BIG_COMPANY_USD = 200e9

# Indicator names on stored macro_release events (services/collector-macro: bls, bea and fred sources) -> plain words.
INDICATOR_WORDS: Dict[str, str] = {
    "CPI": "Consumer prices (CPI)", "CORE_CPI": "Core consumer prices", "PCE": "PCE inflation", "CORE_PCE": "Core PCE inflation",
    "NFP": "Payrolls", "UNEMPLOYMENT": "Unemployment rate", "UNEMPLOYMENT_RATE": "Unemployment rate", "GDP": "GDP growth",
    "JOBLESS_CLAIMS": "Weekly jobless claims", "FED_FUNDS": "Fed funds rate", "PPI": "Producer prices (PPI)", "RETAIL_SALES": "Retail sales",
    "HY_OAS": "High-yield credit spread",
}

_MONTHS = {m: i for i, m in enumerate(
    ["january", "february", "march", "april", "may", "june", "july", "august", "september", "october", "november", "december"], start=1)}
_MONTH_ABBR = {k[:3]: v for k, v in _MONTHS.items()}


class Entry(TypedDict):
    date: str
    kind: Kind
    title: str
    detail: str
    time: Optional[str]
    importance: Importance
    ticker: Optional[str]
    url: Optional[str]


def _entry(day: date, kind: Kind, title: str, detail: str, *, time: Optional[str] = None, importance: Importance = "normal",
           ticker: Optional[str] = None, url: Optional[str] = None) -> Entry:
    return {"date": day.isoformat(), "kind": kind, "title": title, "detail": detail, "time": time, "importance": importance,
            "ticker": ticker, "url": url}


def window(today: date, days: int) -> Tuple[date, date]:
    """Today through today + days - 1, days clamped to 1..MAX_DAYS."""
    days = max(1, min(int(days), MAX_DAYS))
    return today, today + timedelta(days=days - 1)


def _day(value: Any) -> Optional[date]:
    """A date from a date, a datetime or an ISO string ('2026-12-17', '2026-12-17T00:00:00'); None when it isn't one."""
    if isinstance(value, date):
        return date(value.year, value.month, value.day)
    text = str(value or "")[:10]
    try:
        return date.fromisoformat(text)
    except ValueError:
        return None


_BEA_YEAR = re.compile(r">\s*Year\s+(\d{4})\s*<")
_BEA_ROW = re.compile(r"<tr[^>]*>(.*?)</tr>", re.S)
_BEA_DATE = re.compile(r'class="release-date"[^>]*>\s*([A-Za-z]+)\s+(\d{1,2})\s*<')
_BEA_TIME = re.compile(r"<small[^>]*>\s*(\d{1,2}:\d{2}\s*[AP]M)\s*<", re.I)
_BEA_TITLE = re.compile(r'class="release-title[^"]*"[^>]*>(.*?)</td>', re.S)


def parse_bea_schedule(html: str) -> List[Dict[str, Any]]:
    """Scheduled releases from bea.gov/news/schedule (or .../next-year): [{date, time, title}]. The year comes from the table's "Year
    <yyyy>" heading; a page without one gives nothing rather than a guessed year."""
    year_m = _BEA_YEAR.search(html or "")
    if not year_m:
        return []
    year = int(year_m.group(1))
    out: List[Dict[str, Any]] = []
    for row in _BEA_ROW.finditer(html):
        cell = row.group(1)
        d, title = _BEA_DATE.search(cell), _BEA_TITLE.search(cell)
        month = _MONTHS.get(d.group(1).lower()) if d else None
        if not d or not title or not month:
            continue
        try:
            day = date(year, month, int(d.group(2)))
        except ValueError:
            continue
        t = _BEA_TIME.search(cell)
        text = re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", title.group(1))).strip()
        out.append({"date": day.isoformat(), "time": t.group(1).upper() if t else None, "title": text})
    return out


_BLS_ROW = re.compile(r"<tr[^>]*>\s*<td>\s*([^<]*?)\s*</td>\s*<td>\s*([A-Za-z]+)\.?\s+(\d{1,2}),\s*(\d{4})\s*</td>\s*"
                      r"<td>\s*(\d{1,2}:\d{2}\s*[AP]M)\s*</td>", re.I)


def parse_bls_schedule(html: str, release: str) -> List[Dict[str, Any]]:
    """Rows of one BLS per-release schedule page ("Reference Month | Release Date | Release Time", e.g. "November 2026 | Dec. 04, 2026 |
    08:30 AM"): [{release, reference, date, time}]. A date that doesn't parse is skipped, not guessed."""
    out: List[Dict[str, Any]] = []
    for m in _BLS_ROW.finditer(html or ""):
        month = _MONTH_ABBR.get(m.group(2)[:3].lower())
        if not month:
            continue
        try:
            day = date(int(m.group(4)), month, int(m.group(3)))
        except ValueError:
            continue
        time = re.sub(r"^0", "", re.sub(r"\s+", " ", m.group(5).upper()))
        out.append({"release": release, "reference": m.group(1), "date": day.isoformat(), "time": time})
    return out


def bls_entries(rows: Iterable[Mapping[str, Any]], start: date, end: date) -> List[Entry]:
    """BLS schedule rows for the releases in BLS_RELEASES inside start..end, one per release and day."""
    out: List[Entry] = []
    seen = set()
    for r in rows:
        day, slug = _day(r.get("date")), str(r.get("release") or "")
        if slug not in BLS_RELEASES or day is None or not (start <= day <= end) or (slug, day) in seen:
            continue
        seen.add((slug, day))
        title, detail, importance = BLS_RELEASES[slug]
        ref = str(r.get("reference") or "").strip()
        out.append(_entry(day, "release", title, f"{detail} · for {ref}" if ref else detail,
                          time=f"{r['time']} ET" if r.get("time") else None, importance=importance,
                          url=f"https://www.bls.gov/schedule/news_release/{slug}.htm"))
    return out


def release_entries(rows: Iterable[Mapping[str, Any]], start: date, end: date) -> List[Entry]:
    """BEA schedule rows ({date, time, title}) for the key releases inside start..end, one per release and day."""
    out: List[Entry] = []
    seen = set()
    for r in rows:
        day = _day(r.get("date"))
        full = str(r.get("title") or "")
        hit = next((k for k in KEY_RELEASES if k[0].search(full)), None)
        if hit is None or day is None or not (start <= day <= end) or (hit[1], day) in seen:
            continue
        seen.add((hit[1], day))
        _, title, detail, importance = hit
        time = f"{r['time']} ET" if r.get("time") else None
        out.append(_entry(day, "release", title, f"{detail} · {full}", time=time, importance=importance,
                          url="https://www.bea.gov/news/schedule"))
    return out


def _month_numbers(text: str) -> List[int]:
    """'January' -> [1]; 'April/May' -> [4, 5]; 'Jan/Feb' -> [1, 2]. Unknown words are dropped."""
    out = []
    for part in re.split(r"[/\-–]", text.strip().lower()):
        part = part.strip().rstrip(".")
        if part in _MONTHS:
            out.append(_MONTHS[part])
        elif part[:3] in _MONTH_ABBR:
            out.append(_MONTH_ABBR[part[:3]])
    return out


_YEAR_HEAD = re.compile(r"(\d{4})\s+FOMC\s+Meetings")
_MONTH_CELL = re.compile(r'fomc-meeting__month[^"]*"[^>]*>\s*(?:<[^>]+>\s*)*([A-Za-z./\-– ]+?)\s*<')
_DATE_CELL = re.compile(r'fomc-meeting__date[^"]*"[^>]*>\s*(?:<[^>]+>\s*)*(\d{1,2})(?:\s*[-–]\s*(\d{1,2}))?\s*(\*)?([^<]*)<')


def parse_fomc_calendar(html: str) -> List[Dict[str, Any]]:
    """Scheduled FOMC meetings from federalreserve.gov/monetarypolicy/fomccalendars.htm: [{start, end, projections}] with dates.

    The page has one panel per year headed "<year> FOMC Meetings" (not in year order); in each, month cells and date cells alternate.
    "30-1" under "April/May" ends in May; an asterisk marks a meeting with economic projections. A panel whose month and date cells
    don't pair up is skipped whole rather than guessed. Unscheduled meetings ("(unscheduled)", "notation vote") are left out.
    """
    heads = list(_YEAR_HEAD.finditer(html or ""))
    out: List[Dict[str, Any]] = []
    for i, head in enumerate(heads):
        year = int(head.group(1))
        section = html[head.end(): heads[i + 1].start() if i + 1 < len(heads) else len(html)]
        months = [m.group(1) for m in _MONTH_CELL.finditer(section)]
        dates = list(_DATE_CELL.finditer(section))
        if not months or len(months) != len(dates):
            continue
        for month_text, d in zip(months, dates):
            nums = _month_numbers(month_text)
            note = (d.group(4) or "").lower()
            if not nums or "unscheduled" in note or "notation" in note:
                continue
            first_day = int(d.group(1))
            last_day = int(d.group(2)) if d.group(2) else first_day
            start_month = nums[0]
            end_month = nums[-1] if len(nums) > 1 else (start_month % 12 + 1 if last_day < first_day else start_month)
            end_year = year + 1 if end_month < start_month else year
            try:
                out.append({"start": date(year, start_month, first_day), "end": date(end_year, end_month, last_day),
                            "projections": bool(d.group(3))})
            except ValueError:
                continue
    out.sort(key=lambda m: m["start"])
    return out


def fomc_entries(meetings: Sequence[Mapping[str, Any]], start: date, end: date) -> List[Entry]:
    """One entry per meeting, on its last day (the decision is announced at 2:00 p.m. ET)."""
    out = []
    for m in meetings:
        day = _day(m.get("end"))
        if day is None or not (start <= day <= end):
            continue
        detail = "Rate decision and statement; press conference at 2:30 p.m."
        if m.get("projections"):
            detail += " New economic projections and the dot plot."
        out.append(_entry(day, "fomc", "Fed rate decision", detail, time="2:00 PM ET", importance="high",
                          url="https://www.federalreserve.gov/monetarypolicy/fomccalendars.htm"))
    return out


_AUCTION_LABEL = {"FRN": "floating-rate note", "TIPS": "TIPS (inflation-protected)", "Bill": "bill", "Note": "note", "Bond": "bond", "CMB": "cash-management bill"}


def _usd_words(amount: Optional[float]) -> str:
    if amount is None or amount <= 0:
        return ""
    if amount >= 1e9:
        return f"${amount / 1e9:,.0f} billion"
    return f"${amount / 1e6:,.0f} million"


def _float(value: Any) -> Optional[float]:
    try:
        f = float(value)
    except (TypeError, ValueError):
        return None
    return f if f == f else None


def auction_entries(rows: Iterable[Mapping[str, Any]], start: date, end: date) -> List[Entry]:
    """TreasuryDirect `securities/upcoming` rows. The auction day is `competitiveAuctionCloseDate` (`auctionDate` is empty in this feed);
    the size is blank until the announcement. Bills are 'low' importance; notes and bonds 'normal'."""
    out = []
    seen = set()
    for r in rows:
        day = _day(r.get("competitiveAuctionCloseDate") or r.get("auctionDate"))
        if day is None or not (start <= day <= end):
            continue
        key = (r.get("cusip"), day)
        if key in seen:
            continue
        seen.add(key)
        kind = str(r.get("type") or r.get("securityType") or "").strip()
        sec_type = str(r.get("securityType") or "").strip()
        term = str(r.get("securityTerm") or "").strip()
        label = _AUCTION_LABEL.get(kind, _AUCTION_LABEL.get(sec_type, kind.lower() or "security"))
        if r.get("cashManagementBill") in ("Yes", True):
            label = _AUCTION_LABEL["CMB"]
        size = _usd_words(_float(r.get("offeringAmount")))
        bits = [f"Size {size}" if size else "Size not yet announced"]
        if str(r.get("reopening") or "") == "Yes":
            bits.append("reopening of an existing issue")
        close = str(r.get("competitiveAuctionCloseTime") or "").strip()
        out.append(_entry(day, "auction", f"{term} Treasury {label} auction".replace("  ", " "), "; ".join(bits),
                          time=f"{close} ET" if close else None, importance="low" if sec_type == "Bill" else "normal",
                          url="https://www.treasurydirect.gov/auctions/upcoming/"))
    return out


# ── Biotech dates (N4) ──

# What makes a trial a catalyst: Phase 3, run by a company, still going. A primary completion date is the sponsor's estimate of when
# the main results are collected, not when they are published; the entry says so.
TRIAL_STATUSES = ("RECRUITING", "ACTIVE_NOT_RECRUITING", "ENROLLING_BY_INVITATION", "NOT_YET_RECRUITING")
TRIAL_FIELDS = "NCTId,BriefTitle,Phase,PrimaryCompletionDate,LeadSponsorName,OverallStatus,Condition"
TRIAL_PAGE_SIZE = 1000
TRIAL_MAX_PAGES = 3
TRIAL_HORIZON_DAYS = 45
TRIALS_PER_DAY = 8
FDA_CENTERS = ("Center for Drug Evaluation and Research", "Center for Biologics Evaluation and Research",
               "Center for Devices and Radiological Health")
FDA_MAX_PAGES = 8                    # meeting pages read per run, nearest first
_LEGAL_SUFFIX = re.compile(r"[,\s]+(?:inc|incorporated|corp|corporation|co|company|ltd|limited|llc|l\.l\.c|plc|ag|sa|s\.a|nv|n\.v|"
                           r"se|gmbh|kk|k\.k|bv|b\.v|lp|holdings?)\.?$", re.I)


def trial_query(start: date, end: date) -> Dict[str, str]:
    """ClinicalTrials.gov API v2 parameters: company-run Phase 3 trials whose primary completion date falls in [start, end]."""
    return {"filter.advanced": f"AREA[LeadSponsorClass]INDUSTRY AND AREA[Phase]PHASE3 AND "
                               f"AREA[PrimaryCompletionDate]RANGE[{start.isoformat()},{end.isoformat()}]",
            "filter.overallStatus": ",".join(TRIAL_STATUSES), "fields": TRIAL_FIELDS, "pageSize": str(TRIAL_PAGE_SIZE)}


def sponsor_core(name: str) -> str:
    """'Biohaven, Ltd.' -> 'Biohaven'; legal suffixes only, so 'Vertex Pharmaceuticals' keeps its name."""
    text = " ".join(str(name or "").split())
    for _ in range(3):
        cut = _LEGAL_SUFFIX.sub("", text).strip(" ,.")
        if cut == text:
            break
        text = cut
    return text


def trial_rows(studies: Iterable[Mapping[str, Any]]) -> List[Dict[str, Any]]:
    """One row per study with a full primary completion day; a month-only estimate ("2027-01") has no day to list and is left out."""
    out = []
    for st in studies:
        ps = st.get("protocolSection") or {}
        ident, status = ps.get("identificationModule") or {}, ps.get("statusModule") or {}
        day = str((status.get("primaryCompletionDateStruct") or {}).get("date") or "")
        sponsor = str(((ps.get("sponsorCollaboratorsModule") or {}).get("leadSponsor") or {}).get("name") or "").strip()
        nct = str(ident.get("nctId") or "")
        if len(day) != 10 or _day(day) is None or not sponsor or not nct.startswith("NCT"):
            continue
        conditions = [str(c) for c in (ps.get("conditionsModule") or {}).get("conditions") or []][:3]
        out.append({"nct": nct, "title": str(ident.get("briefTitle") or "")[:200], "sponsor": sponsor, "date": day,
                    "status": str(status.get("overallStatus") or ""), "conditions": conditions})
    return out


def trial_entries(rows: Iterable[Mapping[str, Any]], start: date, end: date) -> List[Entry]:
    """Rows the job matched to a listed company ({..., ticker}); one entry per company and day, at most TRIALS_PER_DAY a day."""
    seen: Set[Tuple[str, str]] = set()
    per_day: Dict[str, int] = {}
    out = []
    for r in sorted(rows, key=lambda r: (str(r.get("date")), str(r.get("ticker")))):
        day, ticker = _day(r.get("date")), str(r.get("ticker") or "").upper()
        if day is None or not ticker or not (start <= day <= end) or (ticker, day.isoformat()) in seen:
            continue
        if per_day.get(day.isoformat(), 0) >= TRIALS_PER_DAY:
            continue
        seen.add((ticker, day.isoformat()))
        per_day[day.isoformat()] = per_day.get(day.isoformat(), 0) + 1
        about = ", ".join(r.get("conditions") or []) or "condition not stated"
        out.append(_entry(day, "trial", f"{ticker}: Phase 3 trial's main results due",
                          f"{r.get('title') or 'Untitled study'} ({about}). The sponsor's estimate of when the main results are collected, "
                          f"not when they are announced.", ticker=ticker, url=f"https://clinicaltrials.gov/study/{r.get('nct')}"))
    return out


_FDA_HREF = re.compile(r'href="([^"]+)"')
_FDA_START = re.compile(r"(\d{2})/(\d{2})/(\d{4})(?:\s+(\d{1,2}:\d{2}\s*[AP]M))?", re.I)
_FDA_SUBMITTED = re.compile(r"(?:(?:application|BLA|NDA|sNDA|sBLA|PMA|De Novo)[^.]{0,120}?\bfor\s+(?P<product>[^,.;]{2,80}?)\s*,?\s*)?"
                            r"(?:submitted|sponsored)\s+by\s+(?P<company>[A-Z][\w&.'\- ]{1,80}?(?:,\s*(?:Inc|Ltd|LLC|Corp|Co|plc|AG|S\.A|N\.V)\.?)?)"
                            r"(?=[,.;]|\s+for\b|\s+to\b)")


def fda_meetings(rows: Iterable[Mapping[str, Any]], start: date, end: date) -> List[Dict[str, Any]]:
    """The FDA calendar's JSON rows -> [{date, time, title, url, center}] for drug, biologic and device meetings in [start, end]."""
    out = []
    for r in rows:
        m = _FDA_START.search(str(r.get("field_start_date") or ""))
        center = str(r.get("field_center") or "")
        if not m or center not in FDA_CENTERS:
            continue
        try:
            day = date(int(m.group(3)), int(m.group(1)), int(m.group(2)))
        except ValueError:
            continue
        if not (start <= day <= end):
            continue
        title_html = str(r.get("title") or "")
        href = _FDA_HREF.search(title_html)
        title = re.sub(r"\s+", " ", re.sub(r"<[^>]+>", "", title_html)).strip()
        title = re.sub(r"\s*(?:Meeting Announcement|Meeting)?\s*-\s*\d{2}/\d{2}/\d{4}\s*$", "", title).strip()
        title = re.sub(r"^[A-Z][a-z]+\s+\d{1,2}(?:\s*[-–]\s*\d{1,2})?,\s*\d{4}\s*[:|]\s*", "", title)
        out.append({"date": day.isoformat(), "time": f"{m.group(4).upper().lstrip('0')} ET" if m.group(4) else None, "title": title, "center": center,
                    "url": ("https://www.fda.gov" + href.group(1)) if href and href.group(1).startswith("/") else None})
    return sorted(out, key=lambda x: x["date"])


def fda_agenda(html: str) -> List[Dict[str, str]]:
    """[{company, product}] named in a meeting page's agenda ("...NDA 210862 for troriluzole oral capsules, submitted by Biohaven, Ltd.")."""
    text = re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", html or ""))
    i = text.find("Agenda")
    agenda = text[i: i + 4000] if i >= 0 else text[:4000]
    found, seen = [], set()
    for m in _FDA_SUBMITTED.finditer(agenda):
        company = m.group("company").strip(" ,.")
        if company.lower() in seen:
            continue
        seen.add(company.lower())
        found.append({"company": company, "product": (m.group("product") or "").strip()})
    return found


def fda_entries(rows: Iterable[Mapping[str, Any]], start: date, end: date) -> List[Entry]:
    """Meetings the job stored ({date, time, title, url, companies: [{company, product, ticker}]}): 'high' when a listed company's product
    is on the agenda, 'low' for a meeting naming none."""
    out = []
    for r in rows:
        day = _day(r.get("date"))
        if day is None or not (start <= day <= end):
            continue
        listed = [c for c in r.get("companies") or [] if c.get("ticker")]
        if listed:
            for c in listed:
                what = c.get("product") or "a product"
                out.append(_entry(day, "fda", f"{c['ticker']}: FDA advisers meet on {what}",
                                  f"{r.get('title')}. Submitted by {c.get('company')}. An advisory vote is advice; the FDA decides later.",
                                  time=r.get("time"), importance="high", ticker=str(c["ticker"]).upper(), url=r.get("url")))
        else:
            out.append(_entry(day, "fda", "FDA advisory committee meets", str(r.get("title") or ""), time=r.get("time"),
                              importance="low", url=r.get("url")))
    return out


_HOUR_WORDS = {"bmo": "before the open", "amc": "after the close", "dmh": "during market hours", "during_market": "during market hours"}


def earnings_entries(rows: Iterable[Mapping[str, Any]], start: date, end: date) -> List[Entry]:
    """Rows from earnings_calendar.build_rows ({ticker, date, hour, eps_estimate, market_cap}); 'high' for companies worth $200bn+."""
    out = []
    for r in rows:
        day = _day(r.get("date"))
        ticker = str(r.get("ticker") or "").upper()
        if day is None or not ticker or not (start <= day <= end):
            continue
        cap = _float(r.get("market_cap"))
        eps = _float(r.get("eps_estimate"))
        bits = []
        if eps is not None:
            bits.append(f"expected profit ${eps:,.2f} a share")
        if cap:
            bits.append(f"company worth {_usd_words(cap)}")
        when = _HOUR_WORDS.get(str(r.get("hour") or "").lower())
        out.append(_entry(day, "earnings", f"{ticker} reports results", "; ".join(bits).capitalize(), time=when,
                          importance="high" if cap and cap >= BIG_COMPANY_USD else "normal", ticker=ticker))
    return out


def _num(v: float, unit: str) -> str:
    if unit == "%":
        return f"{v:,.2f}%"
    if abs(v) >= 1000:
        return f"{v:,.0f}"
    return f"{v:,.2f}{unit}"


def recent_release_entries(rows: Iterable[Mapping[str, Any]]) -> List[Entry]:
    """Stored macro_release events ({occurred_at, macro_data}) -> 'just out' entries: the reading against the one before. The latest per
    indicator only."""
    latest: Dict[str, Tuple[date, Mapping[str, Any]]] = {}
    for r in rows:
        md = r.get("macro_data") or {}
        if not isinstance(md, Mapping):
            continue
        day = _day(r.get("occurred_at"))
        ind = str(md.get("indicator") or "")
        if day is None or not ind or _float(md.get("actual")) is None:
            continue
        if ind not in latest or day > latest[ind][0]:
            latest[ind] = (day, md)
    out = []
    for ind, (day, md) in latest.items():
        unit = str(md.get("unit") or "")
        actual = _float(md.get("actual")) or 0.0
        prev = _float(md.get("previous"))
        fc = _float(md.get("forecast"))
        detail = f"{_num(actual, unit)}"
        if prev is not None:
            detail += f", against {_num(prev, unit)} the time before"
        if fc is not None:
            detail += f"; forecast {_num(fc, unit)}"
        period = str(md.get("period") or "")[:10]
        if period:
            detail += f" (period {period})"
        title = INDICATOR_WORDS.get(ind, ind.replace("_", " ").title())
        out.append(_entry(day, "release", title, detail, importance="high" if ind in {"CPI", "CORE_CPI", "NFP", "PCE", "CORE_PCE", "GDP"} else "normal"))
    return out


def recent_auction_entries(rows: Iterable[Mapping[str, Any]]) -> List[Entry]:
    """treasury_auctions rows already held -> 'just out' entries with demand (bid-to-cover) and the yield."""
    out = []
    for r in rows:
        day = _day(r.get("auction_date"))
        if day is None:
            continue
        sec_type = str(r.get("security_type") or "")
        term = str(r.get("security_term") or "")
        btc = _float(r.get("bid_to_cover"))
        hy = _float(r.get("high_yield"))
        bits = []
        if btc is not None:
            bits.append(f"bids {btc:.2f} times the amount sold")
        if hy is not None:
            bits.append(f"high yield {hy:.3f}%")
        size = _usd_words(_float(r.get("offering_amount")))
        if size:
            bits.append(size)
        out.append(_entry(day, "auction", f"{term} Treasury {_AUCTION_LABEL.get(sec_type, sec_type.lower())} auction".replace("  ", " "),
                          "; ".join(bits).capitalize() or "Results not yet published", importance="low" if sec_type == "Bill" else "normal",
                          url="https://www.treasurydirect.gov/auctions/announcements-data-results/"))
    return out


_RANK = {"high": 0, "normal": 1, "low": 2}
_KIND_ORDER = {"fomc": 0, "release": 1, "earnings": 2, "fda": 3, "trial": 4, "auction": 5}


def group_by_day(entries: Iterable[Entry], *, newest_first: bool = False) -> List[Dict[str, Any]]:
    """[{date, entries}] sorted by day; within a day the Fed first, then releases, results and auctions, important ones first."""
    days: Dict[str, List[Entry]] = {}
    for e in entries:
        days.setdefault(e["date"], []).append(e)
    out = []
    for d in sorted(days, reverse=newest_first):
        rows = sorted(days[d], key=lambda e: (_KIND_ORDER.get(e["kind"], 9), _RANK.get(e["importance"], 9), e["title"]))
        out.append({"date": d, "entries": rows})
    return out


def cap_earnings(entries: List[Entry], per_day: int) -> List[Entry]:
    """At most `per_day` company results a day (the input order, biggest first, decides which stay); other kinds untouched."""
    counts: Dict[str, int] = {}
    out = []
    for e in entries:
        if e["kind"] == "earnings":
            counts[e["date"]] = counts.get(e["date"], 0) + 1
            if counts[e["date"]] > per_day:
                continue
        out.append(e)
    return out
