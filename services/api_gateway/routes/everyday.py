"""
services/api_gateway/routes/everyday.py

What an ordinary reader opens Sentinel for in the morning (reports/Everyday reader features - 16 Dec.md):

- /coming: earnings, the headline economic releases, Fed decisions and Treasury auctions over the next days, plus what just came out
  (shared/utils/whats_coming.py).
- /headlines: whether a headline's stated move, strong word, figures and certainty match the summary and the stock's close
  (shared/utils/headline_check.py). Rules only; no model call.
- /local/*: federal spending by county and private capital raised in a state (shared/utils/local_money.py), 13D/13G stakes in companies
  headquartered there (shared/utils/local_stakes.py), and county unemployment from BLS (shared/utils/county_jobs.py).

No outside service is called here: services/agents/everyday_job.py collects the public sources into Redis and these routes read those
keys and the database. A key that is not there yet is reported as "not_collected", never as an empty result; a read that fails is
"missing" and counted. Nothing is written, and a place a reader looks up is not kept.
"""
from __future__ import annotations

import asyncio
import json
import logging
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List, Literal, Optional, Set, Tuple
from zoneinfo import ZoneInfo

from fastapi import APIRouter, Depends, HTTPException, Path, Query

from services.api_gateway.dependencies import get_db_optional, get_redis_optional
from shared.utils import county_jobs as cj
from shared.utils import earnings_calendar as ec
from shared.utils import headline_check as hc
from shared.utils import local_companies as lc
from shared.utils import local_money as lm
from shared.utils import local_stakes as ls
from shared.utils import whats_coming as wc
from shared.utils.market_cap import CAPS_KEY
from shared.utils.quiet_failures import swallowed
from shared.utils.rbac import Role, require_role
from shared.utils.response_cache import cached_json

logger = logging.getLogger("api.everyday")
router = APIRouter(prefix="/api/v1/everyday", tags=["Everyday"])

NY = ZoneInfo("America/New_York")
SourceState = Literal["ok", "not_collected", "missing"]

EARNINGS_MIN_CAP = 10e9
EARNINGS_PER_DAY = 12
HEADLINE_HOURS_MAX = 72
HEADLINE_ROWS_MAX = 1500
HEADLINE_ITEMS_MAX = 250
BAR_LOOKBACK_DAYS = 45
RAISES_ROWS_MAX = 300
STAKES_ROWS_MAX = 200


def _raw(redis: Any) -> Any:
    return getattr(redis, "raw", redis) if redis is not None else None


def _today() -> date:
    return datetime.now(timezone.utc).astimezone(NY).date()


async def _stored(raw: Any, key: str, name: str) -> Tuple[Optional[Any], SourceState]:
    """A JSON value the everyday job wrote, and whether it was there: ok, not_collected (no key yet) or missing (Redis failed)."""
    if raw is None:
        return None, "missing"
    try:
        blob = await raw.get(key)
    except Exception as exc:
        swallowed(f"api_gateway.everyday.read.{name}", exc, logger)
        return None, "missing"
    if not blob:
        return None, "not_collected"
    try:
        return json.loads(blob), "ok"
    except ValueError as exc:
        swallowed(f"api_gateway.everyday.decode.{name}", exc, logger)
        return None, "missing"


# ── /coming ───────────────────────────────────────────────────────────────────

_EARNINGS_SQL = """
    SELECT DISTINCT ON (ticker, report_date) ticker, report_date, hour, eps_estimate, revenue_estimate FROM earnings_estimates
    WHERE snap_day = (SELECT max(snap_day) FROM earnings_estimates) AND report_date BETWEEN $1 AND $2
    ORDER BY ticker, report_date
"""
_RECENT_RELEASES_SQL = """
    SELECT occurred_at, macro_data FROM events
    WHERE source IN ('bls', 'bea', 'fred') AND type = 'macro_release' AND occurred_at > now() - make_interval(days => $1) AND macro_data IS NOT NULL
    ORDER BY occurred_at DESC LIMIT 200
"""
_RECENT_AUCTIONS_SQL = """
    SELECT auction_date, security_type, security_term, bid_to_cover, high_yield, offering_amount FROM treasury_auctions
    WHERE auction_date BETWEEN $1 AND $2 ORDER BY auction_date DESC LIMIT 60
"""


async def _earnings(db: Any, raw: Any, start: date, end: date) -> List[Dict[str, Any]]:
    rows = [dict(r) for r in await db.query(_EARNINGS_SQL, start, end) or []]
    names = sorted({str(r["ticker"]).upper() for r in rows})
    caps: Dict[str, float] = {}
    if names and raw is not None:
        for t, v in zip(names, await raw.hmget(CAPS_KEY, names)):
            if v is not None:
                caps[t] = float(v.decode() if isinstance(v, bytes) else v)
    return ec.build_rows(rows, start, end, None, caps, EARNINGS_MIN_CAP, ec.MAX_ROWS)


@router.get("/coming")
async def coming(
    days: int = Query(14, ge=1, le=wc.MAX_DAYS),
    db=Depends(get_db_optional),
    redis=Depends(get_redis_optional),
    user: Dict[str, Any] = Depends(require_role(Role.VIEWER)),
) -> Dict[str, Any]:
    """{from, to, sources:{releases, fomc, auctions, trials, fda, earnings, just_out: ok|not_collected|missing}, collected_at:{...}, days:[{date,
    entries}], just_out:[{date, entries}]}. Entries: {date, kind (earnings|release|fomc|auction|trial|fda), title, detail, time, importance
    (high|normal|low), ticker, url}. Company results are listed dates for companies worth $10 billion or more, at most twelve a day."""
    raw = _raw(redis)
    today = _today()
    start, end = wc.window(today, days)
    status: Dict[str, SourceState] = {}
    collected: Dict[str, Optional[str]] = {}
    ahead: List[wc.Entry] = []

    for name, key, build in (
        ("bls", wc.BLS_SCHEDULE_KEY, lambda rows: wc.bls_entries(rows, start, end)),
        ("releases", wc.BEA_SCHEDULE_KEY, lambda rows: wc.release_entries(rows, start, end)),
        ("fomc", wc.FOMC_KEY, lambda rows: wc.fomc_entries(rows, start, end)),
        ("auctions", wc.AUCTIONS_KEY, lambda rows: wc.auction_entries(rows, start, end)),
        # 17 Dec 2026 (N4): Phase 3 trials due at listed companies, and FDA advisory meetings.
        ("trials", wc.TRIALS_KEY, lambda rows: wc.trial_entries(rows, start, end)),
        ("fda", wc.FDA_KEY, lambda rows: wc.fda_entries(rows, start, end)),
    ):
        value, state = await _stored(raw, key, name)
        status[name] = state
        if value is not None:
            collected[name] = value.get("at")
            ahead.extend(build(value.get("rows") or []))

    just_out: List[wc.Entry] = []
    if db is None:
        status["earnings"] = status["just_out"] = "missing"
    else:
        try:
            ahead.extend(wc.cap_earnings(wc.earnings_entries(await _earnings(db, raw, start, end), start, end), EARNINGS_PER_DAY))
            status["earnings"] = "ok"
        except Exception as exc:
            swallowed("api_gateway.everyday.earnings", exc, logger)
            status["earnings"] = "missing"
        try:
            rel = await db.query(_RECENT_RELEASES_SQL, wc.RECENT_DAYS) or []
            auc = await db.query(_RECENT_AUCTIONS_SQL, today - timedelta(days=wc.RECENT_DAYS), today) or []
            just_out = wc.recent_release_entries([dict(r) for r in rel]) + wc.recent_auction_entries([dict(r) for r in auc])
            status["just_out"] = "ok"
        except Exception as exc:
            swallowed("api_gateway.everyday.just_out", exc, logger)
            status["just_out"] = "missing"
    return {"from": start.isoformat(), "to": end.isoformat(), "sources": status, "collected_at": collected,
            "days": wc.group_by_day(ahead), "just_out": wc.group_by_day(just_out, newest_first=True)}


# ── /headlines ────────────────────────────────────────────────────────────────

_HEADLINES_SQL = """
    SELECT event_id, occurred_at, source, headline, summary, url, tags FROM events
    WHERE occurred_at > now() - make_interval(hours => $1) AND type = 'headline' AND source <> 'development_watch'
      AND EXISTS (SELECT 1 FROM unnest(tags) t WHERE t LIKE 'subject:stock:%')
    ORDER BY occurred_at DESC LIMIT $2
"""
_BARS_SQL = "SELECT ticker, day, close FROM daily_bars WHERE ticker = ANY($1::text[]) AND day BETWEEN $2 AND $3"
_MARKET_DAYS_SQL = "SELECT DISTINCT day FROM daily_bars WHERE ticker = 'SPY' AND day BETWEEN $1 AND $2 ORDER BY day"


def _ts(value: Any) -> Optional[datetime]:
    """A timezone-aware time from a datetime or the ISO text the database helper returns (it turns datetimes into strings)."""
    if isinstance(value, datetime):
        dt = value
    else:
        try:
            dt = datetime.fromisoformat(str(value))
        except ValueError:
            return None
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def _judge_headlines(rows: List[Dict[str, Any]], bars: Dict[str, Dict[date, float]], market_days: List[date],
                     now: datetime) -> Dict[str, Any]:
    """CPU part of /headlines, run off the event loop."""
    seen: Set[str] = set()
    items: List[Dict[str, Any]] = []
    for r in rows:
        text = str(r.get("headline") or "").strip()
        key = " ".join(text.lower().split())
        if not text or key in seen:
            continue
        seen.add(key)
        tagged = hc.single_stock(r.get("tags") or [])
        ticker = hc.common_share(tagged, bars) if tagged else None
        summary = str(r.get("summary") or "")
        posted = _ts(r.get("occurred_at"))
        claim_move: Optional[Tuple[Optional[float], Optional[float], Optional[date], bool]] = None
        claim = hc.move_claim(text)
        if ticker and claim is not None and posted is not None:
            session, pending = hc.target_session(posted, market_days, claim.extended_hours, now)
            closes = bars.get(ticker, {})
            move = hc.session_move(closes, session) if session else None
            typical = hc.typical_move(closes, session) if session else None
            claim_move = (move, typical, session, pending)
        checked = hc.check_headline(text, summary, claim_move=claim_move)
        items.append({"event_id": str(r.get("event_id")), "occurred_at": posted.isoformat() if posted else None,
                      "source": r.get("source"), "headline": text, "url": r.get("url"), "ticker": ticker,
                      "status": checked["status"], "findings": checked["findings"]})
    counts = hc.summary_counts([i["status"] for i in items])
    order = {"flagged": 0, "pending": 1, "checks_out": 2, "not_judged": 3}
    # Rows arrive newest first; the sort is stable, so each status group stays newest first.
    flagged_first = sorted(items, key=lambda i: order.get(i["status"], 9))
    return {"counts": counts, "items": flagged_first[:HEADLINE_ITEMS_MAX]}


@router.get("/headlines")
async def headlines(
    hours: int = Query(36, ge=1, le=HEADLINE_HOURS_MAX),
    db=Depends(get_db_optional),
    redis=Depends(get_redis_optional),
    user: Dict[str, Any] = Depends(require_role(Role.VIEWER)),
) -> Dict[str, Any]:
    """{as_of, hours, counts:{flagged, checks_out, pending, not_judged}, items:[{event_id, occurred_at, source, headline, url, ticker,
    status, findings:[{check, verdict, text}]}]}: headlines naming a stock over the last `hours`, flagged first. Moves are judged only for
    headlines that name exactly one stock."""
    if db is None:
        raise HTTPException(status_code=503, detail="The headline check is temporarily unavailable.")

    async def compute() -> Dict[str, Any]:
        try:
            rows = [dict(r) for r in await db.query(_HEADLINES_SQL, hours, HEADLINE_ROWS_MAX) or []]
            tagged = {t for t in (hc.single_stock(r.get("tags") or []) for r in rows) if t}
            # A warrant or unit tag is read with its common stock, so both are fetched (headline_check.common_share).
            tickers = sorted(tagged | hc.derivative_bases(tagged))
            today = _today()
            posted = [t for t in (_ts(r.get("occurred_at")) for r in rows) if t is not None]
            first = min((t.astimezone(NY).date() for t in posted), default=today)
            lo, hi = first - timedelta(days=BAR_LOOKBACK_DAYS), today + timedelta(days=4)
            bars: Dict[str, Dict[date, float]] = {}
            if tickers:
                for b in await db.query(_BARS_SQL, tickers, lo, hi) or []:
                    if b["close"] is not None:
                        bars.setdefault(str(b["ticker"]), {})[b["day"]] = float(b["close"])
            market_days = [r["day"] for r in await db.query(_MARKET_DAYS_SQL, lo, hi) or []]
            if not market_days:
                market_days = sorted({d for closes in bars.values() for d in closes})
        except Exception as exc:
            swallowed("api_gateway.everyday.headlines", exc, logger)
            raise HTTPException(status_code=503, detail="The headline check is temporarily unavailable.")
        result = await asyncio.to_thread(_judge_headlines, rows, bars, market_days, datetime.now(timezone.utc))
        return {"as_of": datetime.now(timezone.utc).isoformat(), "hours": hours, **result}

    return await cached_json(_raw(redis), f"api:everyday:headlines:{hours}", compute, ttl=600, max_stale=3600)


# ── /local ────────────────────────────────────────────────────────────────────

def _state(code: str) -> str:
    st = lm.state_code(code)
    if st is None:
        raise HTTPException(status_code=422, detail="Unknown state code.")
    return st


@router.get("/local/counties")
async def local_counties(
    state: str = Query(..., min_length=2, max_length=2),
    sort: lm.SortBy = Query("total"),
    redis=Depends(get_redis_optional),
    user: Dict[str, Any] = Depends(require_role(Role.VIEWER)),
) -> Dict[str, Any]:
    """{state, state_name, fiscal_year, sort, status (ok|not_collected|missing), collected_at, checked, counties:[{fips, name, amount,
    population, per_capita, change_pct, checked, one_award, per_capita_without_one_award}]}: federal spending by place of performance in
    the latest complete fiscal year, most dollars first (sort=total) or most per resident without a dominating recipient (per_resident).
    one_award names the recipient that got more than half a county's money; checked says whether that is known yet."""
    st = _state(state)
    fy = lm.fiscal_year(_today())
    raw = _raw(redis)
    value, status = await _stored(raw, lm.COUNTIES_KEY.format(state=st, fy=fy), "counties")
    rows: List[Dict[str, Any]] = (value or {}).get("counties") or []
    checked: Dict[str, Optional[Dict[str, Any]]] = {}
    if rows and raw is not None:
        try:
            blobs = await raw.mget([lm.COUNTY_KEY.format(fips=r["fips"], fy=fy) for r in rows])
            for r, b in zip(rows, blobs):
                detail = json.loads(b) if b else None
                if isinstance(detail, dict) and "recipients" in detail:
                    checked[r["fips"]] = detail.get("one_award")
        except Exception as exc:
            swallowed("api_gateway.everyday.county_flags", exc, logger)
    return {"state": st, "state_name": lm.STATES[st][1], "fiscal_year": fy, "sort": sort, "status": status,
            "collected_at": (value or {}).get("at"), "checked": len(checked), "counties": lm.sort_counties(rows, sort, checked),
            "source": "https://www.usaspending.gov/search", "basis": "Obligations by place of performance, October to September."}


@router.get("/local/county/{fips}")
async def local_county(
    fips: str = Path(..., min_length=5, max_length=5),
    redis=Depends(get_redis_optional),
    user: Dict[str, Any] = Depends(require_role(Role.VIEWER)),
) -> Dict[str, Any]:
    """{fips, name, state, fiscal_year, amount, per_capita, population, change_pct, rank:{per_capita, total, of}, agencies:[...],
    contracts:[...], grants:[...], sources:{counties, detail: ok|not_collected|missing|unavailable}}. Award amounts are each award's
    lifetime value; the list is awards active in the year."""
    code = lm.county_fips(fips)
    if code is None:
        raise HTTPException(status_code=422, detail="Unknown county code.")
    st = lm.STATE_BY_FIPS[code[:2]]
    raw = _raw(redis)
    fy = lm.fiscal_year(_today())
    totals, s_counties = await _stored(raw, lm.COUNTIES_KEY.format(state=st, fy=fy), "counties")
    detail, s_detail = await _stored(raw, lm.COUNTY_KEY.format(fips=code, fy=fy), "county")
    rows: List[Dict[str, Any]] = (totals or {}).get("counties") or []
    detail = detail or {}
    me = next((r for r in rows if r.get("fips") == code), None) or {}
    sources: Dict[str, str] = {"counties": s_counties, "detail": "unavailable" if detail.get("unavailable") else s_detail}
    return {"fips": code, "state": st, "state_name": lm.STATES[st][1], "fiscal_year": fy, "name": me.get("name"),
            "amount": me.get("amount"), "population": me.get("population"), "per_capita": me.get("per_capita"),
            "change_pct": me.get("change_pct"), "rank": lm.rank_of(rows, code) if rows else None, "sources": sources,
            "collected_at": detail.get("at"), "agencies": detail.get("agencies") or [], "contracts": detail.get("contracts") or [],
            "grants": detail.get("grants") or [], "recipients": detail.get("recipients") or [], "checked": "recipients" in detail,
            "one_award": detail.get("one_award")}


@router.get("/local/raises")
async def local_raises(
    state: str = Query(..., min_length=2, max_length=2),
    city: Optional[str] = Query(None, max_length=60),
    redis=Depends(get_redis_optional),
    user: Dict[str, Any] = Depends(require_role(Role.VIEWER)),
) -> Dict[str, Any]:
    """{state, status (ok|not_collected|missing), collected_at, from, to, total_filed, listed, details_pending, summary:{by_city,
    by_category}, rows:[{accession, name, city, file_date, amendment, category, label, industry, fund_type, amount_sold,
    offering_amount, investors, url}]}: Form D notices of private offerings by issuers whose business address is in the state, over the
    last two weeks. total_filed is EDGAR's own count; listed may be fewer (the job reads up to 300 a state). details_pending counts
    filings whose document the job has not read yet."""
    st = _state(state)
    raw = _raw(redis)
    listing, status = await _stored(raw, lm.RAISES_KEY.format(state=st), "raises")
    base: Dict[str, Any] = {"state": st, "state_name": lm.STATES[st][1], "status": status, "basis":
                            "Form D notices filed with the SEC by issuers whose business address is in the state. Amount sold is the "
                            "running total the issuer reported; an amendment repeats an earlier offering."}
    if listing is None:
        return {**base, "collected_at": None, "from": None, "to": None, "total_filed": None, "listed": 0, "details_pending": 0,
                "summary": lm.summarise_raises([]), "rows": []}
    hits = [h for h in listing.get("hits") or [] if h.get("state") == st][:RAISES_ROWS_MAX]
    facts: Dict[str, Dict[str, Any]] = {}
    try:
        blobs = await raw.mget([lm.FORM_D_KEY + h["accession"] for h in hits]) if hits else []
        facts = {h["accession"]: json.loads(b) for h, b in zip(hits, blobs) if b}
    except Exception as exc:
        swallowed("api_gateway.everyday.form_d_read", exc, logger)
        base["status"] = "missing"
    pending = sum(1 for h in hits if h["accession"] not in facts)
    rows = []
    for h in sorted(hits, key=lambda x: x.get("file_date") or "", reverse=True):
        f = facts.get(h["accession"]) or {}
        if f.get("unreadable"):
            f = {}
        row_city = f.get("city") or h.get("city")
        if city and (row_city or "").lower() != city.strip().lower():
            continue
        cat = f.get("category")
        rows.append({"accession": h["accession"], "name": f.get("name") or h.get("name"), "city": row_city, "file_date": h.get("file_date"),
                     "amendment": bool(f.get("amendment", h.get("amendment"))), "category": cat,
                     "label": lm.CATEGORY_WORDS.get(cat) if cat else None, "industry": f.get("industry"), "fund_type": f.get("fund_type"),
                     "amount_sold": f.get("amount_sold"), "offering_amount": f.get("offering_amount"), "investors": f.get("investors"),
                     "url": lm.form_d_index_url(h["cik"], h["accession"])})
    return {**base, "collected_at": listing.get("at"), "from": listing.get("from"), "to": listing.get("to"),
            "total_filed": listing.get("total"), "listed": len(hits), "details_pending": pending,
            "summary": lm.summarise_raises([r for r in rows if r["category"]]), "rows": rows}


@router.get("/local/stakes")
async def local_stakes(
    state: str = Query(..., min_length=2, max_length=2),
    db=Depends(get_db_optional),
    redis=Depends(get_redis_optional),
    user: Dict[str, Any] = Depends(require_role(Role.VIEWER)),
) -> Dict[str, Any]:
    """{state, state_name, status (ok|missing), days, filings, addresses_pending, summary:{by_city, activist, passive, companies},
    rows:[{accession, cik, ticker, company, form, activist, amendment, holder, pct, prior_pct, filed, occurred_at, url, city, zip}]}:
    the 13D (activist) and 13G (passive) filings of the last 30 days on companies whose business address is in the state. Rows whose
    issuer address the job has not read yet are counted in addresses_pending, not placed anywhere."""
    st = _state(state)
    raw = _raw(redis)
    base: Dict[str, Any] = {"state": st, "state_name": lm.STATES[st][1], "days": ls.STAKE_DAYS,
                            "basis": "13D and 13G filings stored by the platform, placed by the company's business address on EDGAR."}
    if db is None or raw is None:
        return {**base, "status": "missing", "filings": 0, "addresses_pending": 0, "summary": ls.summarise_stakes([]), "rows": []}
    try:
        events = await db.query(ls.STAKES_SQL, ls.STAKE_DAYS) or []
        rows = [r for r in (ls.stake_row(dict(e)) for e in events) if r is not None]
        ciks = list(dict.fromkeys(r["cik"] for r in rows))
        blobs = await raw.mget([ls.ADDRESS_KEY + c for c in ciks]) if ciks else []
    except Exception as exc:
        swallowed("api_gateway.everyday.stakes", exc, logger)
        return {**base, "status": "missing", "filings": 0, "addresses_pending": 0, "summary": ls.summarise_stakes([]), "rows": []}
    addresses: Dict[str, Optional[Dict[str, Any]]] = {}
    for cik, b in zip(ciks, blobs):
        if b:
            addr = json.loads(b)
            addresses[cik] = {"state": None} if addr.get("unknown") else addr
    mine, pending = ls.stakes_for_state(rows, addresses, st)
    return {**base, "status": "ok", "filings": len(rows), "addresses_pending": pending, "summary": ls.summarise_stakes(mine),
            "rows": mine[:STAKES_ROWS_MAX]}


@router.get("/local/jobs")
async def local_jobs(
    state: str = Query(..., min_length=2, max_length=2),
    redis=Depends(get_redis_optional),
    user: Dict[str, Any] = Depends(require_role(Role.VIEWER)),
) -> Dict[str, Any]:
    """{state, state_name, status (ok|not_collected|missing), collected_at, latest_month, months, counties:[{fips, name, month, rate,
    rate_year_ago, change, labor_force, unemployed, prelim, series:[{month, rate}]}]}: BLS Local Area Unemployment Statistics, not
    seasonally adjusted. A county with no figure for the latest month has rate None."""
    st = _state(state)
    value, status = await _stored(_raw(redis), cj.JOBS_KEY.format(state=st), "jobs")
    value = value or {}
    return {"state": st, "state_name": lm.STATES[st][1], "status": status, "collected_at": value.get("at"),
            "latest_month": value.get("latest_month"), "year_ago_month": value.get("year_ago_month"),
            "year_ago_reported": value.get("year_ago_reported"), "months": value.get("months") or [], "counties": value.get("counties") or [],
            "source": "https://www.bls.gov/lau/", "basis": "Not seasonally adjusted; the latest month is preliminary until BLS revises it."}


@router.get("/local/companies")
async def local_companies(
    state: str = Query(..., min_length=2, max_length=2),
    city: Optional[str] = Query(None, max_length=80),
    db=Depends(get_db_optional),
    redis=Depends(get_redis_optional),
    user: Dict[str, Any] = Depends(require_role(Role.VIEWER)),
) -> Dict[str, Any]:
    """{state, state_name, status (ok|not_collected|missing), companies_in_state, by_city:[{city, companies}], rows:[{ticker, cik, name,
    city, zip, next_report:{date, hour}|null, filings:[{at, headline, form, url}], insider_trades:[...]}]}: companies with a numbers
    card whose EDGAR business address is in the state (optionally one city), with their last 30 days of filings and insider trades
    (three of each at most) and their next listed report date. Companies with something recent come first."""
    st = _state(state)
    raw = _raw(redis)
    base: Dict[str, Any] = {"state": st, "state_name": lm.STATES[st][1], "days": lc.ACTIVITY_DAYS, "city": city,
                            "basis": "Companies with a numbers card, placed by the business address on EDGAR. Not where they operate."}
    if raw is None:
        return {**base, "status": "missing", "companies_in_state": 0, "by_city": [], "rows": []}
    try:
        stored = await raw.hgetall(lc.HQ_KEY) or {}
    except Exception as exc:
        swallowed("api_gateway.everyday.companies", exc, logger)
        return {**base, "status": "missing", "companies_in_state": 0, "by_city": [], "rows": []}
    if not stored:
        return {**base, "status": "not_collected", "companies_in_state": 0, "by_city": [], "rows": []}
    hq = {(k.decode() if isinstance(k, bytes) else str(k)): json.loads(v) for k, v in stored.items()}
    everyone = lc.companies_in(hq, st)
    chosen = (lc.companies_in(hq, st, city) if city else everyone)[: lc.COMPANIES_MAX]
    events: List[Any] = []
    reports: List[Any] = []
    tickers = [c["ticker"] for c in chosen]
    if db is not None and tickers:
        try:
            events = await db.query(lc.ACTIVITY_SQL, tickers, lc.ACTIVITY_DAYS) or []
            reports = await db.query(lc.NEXT_REPORT_SQL, tickers, datetime.now(NY).date()) or []
        except Exception as exc:
            # The companies without their filings would read as "nothing recent": say the panel could not be read instead
            # (code review, 17 Dec 2026).
            swallowed("api_gateway.everyday.companies_activity", exc, logger)
            return {**base, "status": "missing", "companies_in_state": len(everyone), "by_city": lc.by_city(everyone), "rows": []}
    return {**base, "status": "ok", "companies_in_state": len(everyone), "by_city": lc.by_city(everyone),
            "rows": lc.with_activity(chosen, [dict(e) for e in events], [dict(r) for r in reports])}
