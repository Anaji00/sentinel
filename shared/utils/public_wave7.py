"""
shared/utils/public_wave7.py

Pure, stdlib-only parsers for Wave 7 real-economy, transport, power-pricing,
antitrust, capital-markets, and consumer-engagement free public feeds:
  1. TSA Daily Checkpoint Passenger Volumes (tsa.gov HTML table)
  2. STB Weekly US Freight Rail Performance CSV (UNP, CSX, NSC, CNI, CP)
  3. ERCOT Real-Time Wholesale Power Prices (LMP $/MWh HTML/CSV)
  4. DOJ Press & Antitrust Releases RSS (justice.gov XML)
  5. SEC Form D / S-1 IPO / 424B Shelf Dilution / SC 13E-3 Going-Private Events
  6. Steam Concurrent Player Counts & Apple App Store Top-Free Charts JSON

No network, database, or filesystem I/O here.
"""
from __future__ import annotations

import csv
import io
import re
import xml.etree.ElementTree as ET
from datetime import date
from typing import Any, Dict, List, Mapping, Optional, Tuple

from shared.utils.altdata_series import Point
from shared.utils.public_accountability import match_company_in_prose, parse_flex_date, parse_float_amount

RAILROAD_TICKERS: Dict[str, str] = {
    "UP": "UNP",
    "UNION PACIFIC": "UNP",
    "CSX": "CSX",
    "NS": "NSC",
    "NORFOLK SOUTHERN": "NSC",
    "CN": "CNI",
    "CANADIAN NATIONAL": "CNI",
    "CP": "CP",
    "CPKC": "CP",
    "CANADIAN PACIFIC": "CP",
}

# Curated Steam app IDs -> (slug, verified listed publisher ticker).
TRACKED_STEAM_APPS: Tuple[Tuple[int, str, str], ...] = (
    (271590, "gta5", "TTWO"),
    (289070, "civ6", "TTWO"),
    (1172470, "apex_legends", "EA"),
    (1517290, "battlefield2042", "EA"),
    (1938090, "call_of_duty", "MSFT"),
    (1085660, "destiny2", "SONY"),
    (553850, "helldivers2", "SONY"),
)

# Curated Apple App Store developer/app name fragments -> listed ticker.
APPSTORE_BRAND_TICKERS: Tuple[Tuple[str, str], ...] = (
    ("chatgpt", "MSFT"),
    ("claude", "AMZN"),
    ("gemini", "GOOGL"),
    ("instagram", "META"),
    ("threads", "META"),
    ("whatsapp", "META"),
    ("facebook", "META"),
    ("youtube", "GOOGL"),
    ("google", "GOOGL"),
    ("tiktok", "PRIVATE"),
    ("netflix", "NFLX"),
    ("spotify", "SPOT"),
    ("duolingo", "DUOL"),
    ("roblox", "RBLX"),
    ("snapchat", "SNAP"),
    ("uber", "UBER"),
    ("doordash", "DASH"),
    ("robinhood", "HOOD"),
    ("coinbase", "COIN"),
    ("paypal", "PYPL"),
    ("cash app", "XYZ"),
    ("venmo", "PYPL"),
    ("amazon", "AMZN"),
    ("walmart", "WMT"),
    ("target", "TGT"),
    ("airbnb", "ABNB"),
    ("expedia", "EXPE"),
    ("booking.com", "BKNG"),
    ("disney+", "DIS"),
    ("hbo max", "WBD"),
    ("max: stream", "WBD"),
    ("warnermedia", "WBD"),
    ("reddit", "RDDT"),
    ("pinterest", "PINS"),
)

_TD_RE = re.compile(r"<td[^>]*>(.*?)</td>", re.IGNORECASE | re.DOTALL)
_TR_RE = re.compile(r"<tr[^>]*>(.*?)</tr>", re.IGNORECASE | re.DOTALL)
_TAG_RE = re.compile(r"<[^>]+>")


def _strip_tags(raw: str) -> str:
    return re.sub(r"\s+", " ", _TAG_RE.sub("", raw or "")).strip()


# ---------------------------------------------------------------------------
# 1. TSA Daily Checkpoint Passenger Volumes
# ---------------------------------------------------------------------------

def parse_tsa_passenger_html(html_text: str, *, max_days: int = 30) -> List[Point]:
    """Parse `tsa.gov/travel/passenger-volumes` HTML table into daily pax & YoY % change."""
    if not html_text or "<tr" not in html_text.lower():
        return []
    out: List[Point] = []
    seen = set()
    for tr_html in _TR_RE.findall(html_text):
        cells = [_strip_tags(td) for td in _TD_RE.findall(tr_html)]
        if len(cells) < 2:
            continue
        day = parse_flex_date(cells[0])
        curr = parse_float_amount(cells[1])
        if day is None or curr is None or curr <= 0 or day in seen:
            continue
        seen.add(day)
        out.append(Point(series="tsa:checkpoint_pax", obs_date=day, value=round(curr, 0)))
        if len(cells) >= 3:
            prev = parse_float_amount(cells[2])
            if prev and prev > 0:
                yoy = round(100.0 * (curr - prev) / prev, 2)
                out.append(Point(series="tsa:checkpoint_yoy_pct", obs_date=day, value=yoy))
        if len(seen) >= max_days:
            break
    return sorted(out, key=lambda p: (p.series, p.obs_date))


# ---------------------------------------------------------------------------
# 2. STB Weekly US Freight Rail Performance
# ---------------------------------------------------------------------------

def parse_stb_rail_csv(csv_text: str) -> List[Point]:
    """Parse STB weekly Class I railroad CSV (Railroad, Date, Carloads, Train Speed)."""
    if not csv_text or not csv_text.strip():
        return []
    reader = csv.DictReader(io.StringIO(csv_text.lstrip("\ufeff")))
    out: List[Point] = []
    seen = set()
    for row in reader:
        norm = {str(k or "").strip().lower(): (v or "").strip() for k, v in row.items()}
        rr_raw = (norm.get("railroad") or norm.get("carrier") or "").upper()
        ticker = RAILROAD_TICKERS.get(rr_raw)
        if not ticker:
            for k, v in RAILROAD_TICKERS.items():
                if k in rr_raw:
                    ticker = v
                    break
        day = parse_flex_date(norm.get("date") or norm.get("week_ending") or norm.get("report_date"))
        if not ticker or day is None:
            continue
        carloads = parse_float_amount(norm.get("carloads") or norm.get("total_carloads") or norm.get("cars_originated"))
        speed = parse_float_amount(norm.get("train_speed") or norm.get("system_speed_mph") or norm.get("avg_train_speed"))
        if carloads is not None and carloads > 0 and (f"rail:{ticker}:carloads", day) not in seen:
            seen.add((f"rail:{ticker}:carloads", day))
            out.append(Point(series=f"rail:{ticker}:carloads", obs_date=day, value=round(carloads, 0)))
        if speed is not None and speed > 0 and (f"rail:{ticker}:speed_mph", day) not in seen:
            seen.add((f"rail:{ticker}:speed_mph", day))
            out.append(Point(series=f"rail:{ticker}:speed_mph", obs_date=day, value=round(speed, 2)))
    return sorted(out, key=lambda p: (p.series, p.obs_date))


# ---------------------------------------------------------------------------
# 3. ERCOT Real-Time Wholesale Power Prices (LMP $/MWh)
# ---------------------------------------------------------------------------

def parse_ercot_lmp_html(html_text: str, *, obs_date: Optional[date] = None) -> List[Point]:
    """Parse ERCOT Real-Time Settlement Point Prices HTML table for major hubs (HB_NORTH/HOUSTON/WEST/SOUTH)."""
    if not html_text or "<tr" not in html_text.lower():
        return []
    hubs = ("HB_BUSAVG", "HB_HOUSTON", "HB_NORTH", "HB_SOUTH", "HB_WEST", "LZ_HOUSTON", "LZ_NORTH")
    headers: List[str] = []
    latest_vals: Dict[str, float] = {}
    peak_vals: Dict[str, float] = {}
    parsed_day: Optional[date] = obs_date

    for tr_html in _TR_RE.findall(html_text):
        ths = [_strip_tags(x) for x in re.findall(r"<th[^>]*>(.*?)</th>", tr_html, re.IGNORECASE | re.DOTALL)]
        if ths and any(h in " ".join(ths).upper() for h in ("HB_NORTH", "HB_HOUSTON", "OPER DAY")):
            headers = [h.upper() for h in ths]
            continue
        cells = [_strip_tags(td) for td in _TD_RE.findall(tr_html)]
        if not cells:
            continue
        if headers and len(cells) == len(headers):
            row_map = dict(zip(headers, cells))
            d = parse_flex_date(row_map.get("OPER DAY") or row_map.get("DATE"))
            if d:
                parsed_day = d
            for hub in hubs:
                if hub in row_map:
                    v = parse_float_amount(row_map[hub])
                    if v is not None:
                        latest_vals[hub] = v
                        peak_vals[hub] = max(peak_vals.get(hub, v), v)
        elif len(cells) >= 2 and cells[0].upper() in hubs:
            v = parse_float_amount(cells[1])
            if v is not None:
                hub = cells[0].upper()
                latest_vals[hub] = v
                peak_vals[hub] = max(peak_vals.get(hub, v), v)

    day = parsed_day or date.today()
    out: List[Point] = []
    for hub, val in sorted(latest_vals.items()):
        out.append(Point(series=f"lmp:ERCOT:{hub}:usd_mwh", obs_date=day, value=round(val, 2)))
        pk = peak_vals.get(hub)
        if pk is not None and pk > val:
            out.append(Point(series=f"lmp:ERCOT:{hub}:peak_usd_mwh", obs_date=day, value=round(pk, 2)))
    return out


# ---------------------------------------------------------------------------
# 4. DOJ Press & Antitrust Releases RSS
# ---------------------------------------------------------------------------

_DOJ_ENFORCEMENT_RE = re.compile(r"\b(?:fraud|sec|indict\w*|sanction\w*|export|brib\w*)\b", re.IGNORECASE)


def parse_doj_antitrust_rss(xml_text: str) -> List[Dict[str, Any]]:
    """Parse DOJ OPA news/antitrust RSS XML into `trade_labor_policy_events` rows."""
    if not xml_text or not xml_text.strip():
        return []
    try:
        root = ET.fromstring(xml_text.lstrip("\ufeff").strip())
    except ET.ParseError:
        return []
    out: List[Dict[str, Any]] = []
    for idx, item in enumerate(root.findall(".//item")):
        title = (item.findtext("title") or "").strip()
        link = (item.findtext("link") or "").strip()
        desc = _strip_tags(item.findtext("description") or "")
        pub_raw = (item.findtext("pubDate") or "").strip()
        if not title:
            continue
        # Parse RFC-2822 pubDate ("Fri, 18 Dec 2026 14:00:00 +0000") or ISO.
        dt = parse_flex_date(pub_raw)
        if dt is None and pub_raw:
            m = re.search(r"(\d{1,2})\s+([A-Za-z]{3})\s+(\d{4})", pub_raw)
            if m:
                dt = parse_flex_date(f"{m.group(1)}-{m.group(2)}-{m.group(3)}")
        combined = f"{title} {desc}"
        low = combined.lower()
        cat = (
            "DOJ Antitrust" if "antitrust" in low or "monopol" in low or "merger" in low
            else ("DOJ Fraud / Enforcement" if _DOJ_ENFORCEMENT_RE.search(combined) else "DOJ Notice")
        )
        ticker = match_company_in_prose(f"{title} {desc}")
        slug = re.sub(r"[^a-z0-9]+", "-", (link or title).lower()).strip("-")[-60:] or str(idx)
        out.append({
            "event_id": f"doj:{slug}"[:120],
            "source": "doj_justice",
            "ticker": ticker,
            "entity_or_subject": title[:180],
            "category": cat[:80],
            "jurisdiction": "US",
            "event_date": dt or date.today(),
            "summary": (desc or title)[:320],
            "url": link[:400] or None,
        })
    return out


# ---------------------------------------------------------------------------
# 5. SEC Form D / S-1 IPO / 424B Shelf Dilution / SC 13E-3 Going-Private
# ---------------------------------------------------------------------------

_CAPITAL_FORM_KIND: Dict[str, str] = {
    "D": "private_raise_form_d",
    "D/A": "private_raise_form_d",
    "S-1": "ipo_registration_s1",
    "S-1/A": "ipo_registration_s1",
    "424B3": "shelf_dilution_424b",
    "424B4": "ipo_prospectus_424b",
    "424B5": "shelf_dilution_424b",
    "SC 13E-3": "going_private_13e3",
    "SC TO-T": "tender_offer_buyout",
}


def parse_sec_capital_events(
    submissions: Mapping[str, Any],
    *,
    ticker: str,
    cik: str,
    max_events: int = 25,
) -> List[Dict[str, Any]]:
    """Extract newest capital-structure events (Form D, S-1, 424B3/4/5, SC 13E-3, SC TO-T) from SEC submissions JSON."""
    if not isinstance(submissions, Mapping):
        return []
    recent = (submissions.get("filings") or {}).get("recent") if isinstance(submissions.get("filings"), Mapping) else None
    if not isinstance(recent, Mapping):
        return []
    forms = recent.get("form") or []
    accns = recent.get("accessionNumber") or []
    fdates = recent.get("filingDate") or []
    descs = recent.get("primaryDocDescription") or []

    cik_clean = str(cik).strip().zfill(10)
    cik_int = str(int(cik_clean)) if cik_clean.isdigit() else cik_clean
    out: List[Dict[str, Any]] = []
    for i in range(min(len(forms), len(accns), len(fdates))):
        form = str(forms[i] or "").strip().upper()
        kind = _CAPITAL_FORM_KIND.get(form)
        if not kind:
            continue
        accn = str(accns[i] or "").strip()
        fdate = parse_flex_date(fdates[i])
        if not accn or fdate is None:
            continue
        desc = str(descs[i] if i < len(descs) else "").strip()
        accn_nodash = accn.replace("-", "")
        out.append({
            "accession": accn[:40],
            "ticker": ticker.upper(),
            "cik": cik_clean,
            "form": form[:20],
            "event_kind": kind,
            "filed_date": fdate,
            "summary": (desc or f"SEC {form} ({kind.replace('_', ' ')})")[:300],
            "source_url": f"https://www.sec.gov/Archives/edgar/data/{cik_int}/{accn_nodash}/",
        })
        if len(out) >= max_events:
            break
    return out


# ---------------------------------------------------------------------------
# 6. Steam Concurrent Players & Apple App Store Top Charts
# ---------------------------------------------------------------------------

def parse_steam_current_players(
    payload: Mapping[str, Any],
    *,
    game_slug: str,
    ticker: str,
    obs_date: date,
) -> List[Point]:
    resp = payload.get("response") if isinstance(payload, Mapping) else None
    if not isinstance(resp, Mapping):
        return []
    cnt = parse_float_amount(resp.get("player_count"))
    if cnt is None or cnt < 0:
        return []
    return [Point(series=f"steam:{ticker.upper()}:{game_slug.lower()}:players", obs_date=obs_date, value=round(cnt, 0))]


def parse_apple_appstore_rss(payload: Mapping[str, Any], *, obs_date: date) -> List[Point]:
    """Parse Apple Marketing Tools top-free apps JSON into rank Points (1 = #1 app) for listed brands."""
    feed = payload.get("feed") if isinstance(payload, Mapping) else None
    results = feed.get("results") if isinstance(feed, Mapping) else None
    if not isinstance(results, list):
        return []
    out: List[Point] = []
    seen = set()
    for rank, app in enumerate(results, start=1):
        if not isinstance(app, Mapping):
            continue
        name = str(app.get("name") or "").strip()
        artist = str(app.get("artistName") or "").strip()
        low = f"{name} {artist}".lower()
        ticker: Optional[str] = None
        for frag, tk in APPSTORE_BRAND_TICKERS:
            if len(frag) <= 5 and frag.isalnum():
                matched = bool(re.search(rf"\b{re.escape(frag)}\b", low))
            else:
                matched = frag in low
            if matched:
                ticker = None if tk == "PRIVATE" else tk
                break
        if not ticker:
            continue
        slug = re.sub(r"[^a-z0-9]+", "_", name.lower()).strip("_")[:32]
        series = f"appstore:{ticker}:{slug}:rank"
        if series in seen:
            continue
        seen.add(series)
        out.append(Point(series=series, obs_date=obs_date, value=float(rank)))
    return out
