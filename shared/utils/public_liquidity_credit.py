"""
shared/utils/public_liquidity_credit.py

Pure, stdlib-only parsers for Wave 4 macro liquidity, bank fragility,
and US nuclear fleet uptime feeds:
  1. US Treasury Fiscal Data Daily Treasury Statement (TGA cash, withheld taxes, debt interest)
  2. NY Fed Markets API (ON RRP, Standing Repo Facility, Primary Dealer positions)
  3. FDIC BankFind Suite (quarterly Call Report stress metrics & failed bank list)
  4. NRC Daily Power Reactor Status (fleet & utility % nuclear capacity uptime)

No network, database, or filesystem I/O here.
"""
from __future__ import annotations

import re
from collections import defaultdict
from datetime import date
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

from shared.utils.altdata_series import Point
from shared.utils.public_accountability import parse_flex_date, parse_float_amount

# Major US banks & regionals (FDIC CERT -> US listed ticker).
FDIC_CERT_TICKERS: Dict[str, str] = {
    "628": "JPM",     # JPMorgan Chase Bank
    "3510": "BAC",    # Bank of America
    "3511": "WFC",    # Wells Fargo Bank
    "7213": "C",      # Citibank
    "6548": "USB",    # U.S. Bank
    "6384": "PNC",    # PNC Bank
    "9846": "TFC",    # Truist Bank
    "4297": "COF",    # Capital One
    "57512": "WAL",   # Western Alliance Bank
    "2270": "ZION",   # Zions Bancorporation
    "17534": "KEY",   # KeyBank
    "12368": "RF",    # Regions Bank
    "6672": "FITB",   # Fifth Third Bank
    "6560": "HBAN",   # Huntington National Bank
    "57957": "CFG",   # Citizens Bank
    "983": "CMA",     # Comerica Bank
    "588": "MTB",     # M&T Bank
    "32541": "FLG",   # Flagstar Bank (NYCB)
    "33124": "GS",    # Goldman Sachs Bank USA
    "32992": "MS",    # Morgan Stanley Bank
    "57803": "ALLY",  # Ally Bank
}

# US Nuclear Reactor unit name prefixes -> listed utility owner ticker.
NRC_PLANT_TICKERS: Tuple[Tuple[str, str], ...] = (
    ("braidwood", "CEG"),
    ("byron", "CEG"),
    ("calvert cliffs", "CEG"),
    ("clinton", "CEG"),
    ("dresden", "CEG"),
    ("fitzpatrick", "CEG"),
    ("lasalle", "CEG"),
    ("limerick", "CEG"),
    ("nine mile point", "CEG"),
    ("peach bottom", "CEG"),
    ("quad cities", "CEG"),
    ("ginna", "CEG"),
    ("salem", "PEG"),
    ("hope creek", "PEG"),
    ("comanche peak", "VST"),
    ("beaver valley", "VST"),
    ("davis-besse", "VST"),
    ("perry", "VST"),
    ("vogtle", "SO"),
    ("farley", "SO"),
    ("hatch", "SO"),
    ("brunswick", "DUK"),
    ("catawba", "DUK"),
    ("harris", "DUK"),
    ("mcguire", "DUK"),
    ("oconee", "DUK"),
    ("robinson", "DUK"),
    ("point beach", "NEE"),
    ("seabrook", "NEE"),
    ("st. lucie", "NEE"),
    ("turkey point", "NEE"),
    ("millstone", "D"),
    ("north anna", "D"),
    ("surry", "D"),
    ("arkansas nuclear", "ETR"),
    ("grand gulf", "ETR"),
    ("river bend", "ETR"),
    ("waterford", "ETR"),
    ("cook", "AEP"),
    ("palo verde", "PNW"),
    ("diablo canyon", "PCG"),
    ("south texas", "CEG"),          # NRG sold its share to Constellation in November 2023
)


# ---------------------------------------------------------------------------
# 1. US Treasury Daily Statement (TGA Cash, Tax Receipts, Debt Interest)
# ---------------------------------------------------------------------------

def parse_treasury_dts_cash(payload: Mapping[str, Any]) -> List[Point]:
    """Parse Fiscal Data `/v1/accounting/dts/operating_cash_balance` (millions USD -> USD)."""
    rows = payload.get("data") if isinstance(payload, Mapping) else None
    if not isinstance(rows, list):
        return []
    out: List[Point] = []
    seen = set()
    for row in rows:
        if not isinstance(row, Mapping):
            continue
        acct = str(row.get("account_type") or "").strip().lower()
        if "treasury general account" not in acct or "closing balance" not in acct:
            continue
        day = parse_flex_date(row.get("record_date"))
        # The closing balance has its own row, and that row carries it in the opening column; the closing column holds the word "null".
        val = parse_float_amount(row.get("close_today_bal"))
        val = parse_float_amount(row.get("open_today_bal")) if val is None else val
        if day is None or val is None:
            continue
        key = ("tga:closing_balance_m", day)
        if key in seen:
            continue
        seen.add(key)
        out.append(Point(series=key[0], obs_date=day, value=round(val, 2)))
    return sorted(out, key=lambda p: p.obs_date)


_DOD_RE = re.compile(r"\bdod\b")


def parse_treasury_dts_flows(payload: Mapping[str, Any]) -> List[Point]:
    """Parse Fiscal Data `/v1/accounting/dts/deposits_withdrawals_operating_cash` for payroll taxes & debt interest."""
    rows = payload.get("data") if isinstance(payload, Mapping) else None
    if not isinstance(rows, list):
        return []
    totals: Dict[Tuple[str, date], float] = defaultdict(float)
    for row in rows:
        if not isinstance(row, Mapping):
            continue
        day = parse_flex_date(row.get("record_date"))
        cat = str(row.get("transaction_catg") or "").strip().lower()
        val = parse_float_amount(row.get("transaction_today_amt"))
        if day is None or val is None:
            continue
        # "Taxes - Withheld Individual/FICA" and "DoD - ..." since the statement's lines were renamed; the first names are the older ones.
        if "withheld income" in cat or "employment taxes" in cat or "withheld individual" in cat:
            totals[("dts:withheld_taxes_m", day)] += val
        elif "interest on treasury securities" in cat:
            totals[("dts:debt_interest_m", day)] += val
        elif ("defense" in cat and "vendor" in cat) or (_DOD_RE.search(cat) and str(row.get("transaction_type") or "").strip().lower() == "withdrawals"):
            totals[("dts:defense_outlays_m", day)] += val
    return [
        Point(series=series, obs_date=day, value=round(val, 2))
        for (series, day), val in sorted(totals.items())
    ]


def compute_net_dollar_liquidity_b(
    *,
    tga_millions: Optional[float],
    rrp_billions: Optional[float],
    srf_billions: float = 0.0,
) -> Optional[Dict[str, float]]:
    """Compute Treasury + NY Fed plumbing drain (`TGA + ON RRP - SRF`) in USD billions."""
    if tga_millions is None and rrp_billions is None:
        return None
    tga_b = round((tga_millions or 0.0) / 1000.0, 2)
    rrp_b = round(rrp_billions or 0.0, 2)
    srf_b = round(srf_billions or 0.0, 2)
    return {
        "tga_billions": tga_b,
        "rrp_billions": rrp_b,
        "srf_billions": srf_b,
        "plumbing_drain_billions": round(tga_b + rrp_b - srf_b, 2),
    }


# ---------------------------------------------------------------------------
# 2. NY Fed Liquidity & Primary Dealer Positioning (ON RRP, SRF, PD)
# ---------------------------------------------------------------------------

def parse_nyfed_repo_ops(payload: Mapping[str, Any], *, series_prefix: str = "nyfed:on_rrp") -> List[Point]:
    """Parse NY Fed `/api/rp/reverserepo/...` or `/api/rp/repo/...` JSON into accepted billions & counterparties."""
    repo_box = payload.get("repo") if isinstance(payload, Mapping) and isinstance(payload.get("repo"), Mapping) else payload
    ops = repo_box.get("operations") if isinstance(repo_box, Mapping) else None
    if not isinstance(ops, list):
        return []
    by_day_amt: Dict[date, float] = defaultdict(float)
    by_day_cnt: Dict[date, float] = defaultdict(float)
    for op in ops:
        if not isinstance(op, Mapping):
            continue
        day = parse_flex_date(op.get("operationDate"))
        accepted = parse_float_amount(op.get("totalAmtAccepted"))
        if day is None or accepted is None:
            continue
        # NY Fed reports totalAmtAccepted in dollars; store in billions USD.
        by_day_amt[day] += accepted / 1_000_000_000.0
        part = parse_float_amount(op.get("participatingCpty"))
        if part is not None:
            by_day_cnt[day] = max(by_day_cnt[day], part)
    out: List[Point] = []
    for day in sorted(by_day_amt):
        out.append(Point(series=f"{series_prefix}_b", obs_date=day, value=round(by_day_amt[day], 3)))
        if day in by_day_cnt:
            out.append(Point(series=f"{series_prefix}_cpty", obs_date=day, value=round(by_day_cnt[day], 0)))
    return out


def parse_nyfed_primary_dealers(payload: Mapping[str, Any]) -> List[Point]:
    """Parse NY Fed `/api/pd/get/...` Primary Dealer net positions (millions USD)."""
    pd_box = payload.get("pd") if isinstance(payload, Mapping) and isinstance(payload.get("pd"), Mapping) else payload
    rows = pd_box.get("timeseries") if isinstance(pd_box, Mapping) else None
    if not isinstance(rows, list):
        return []
    out: List[Point] = []
    seen = set()
    for row in rows:
        if not isinstance(row, Mapping):
            continue
        keyid = str(row.get("keyid") or "").strip().upper()
        day = parse_flex_date(row.get("asofdate"))
        val = parse_float_amount(row.get("value"))
        if not keyid or day is None or val is None:
            continue
        series = f"nyfed:pd:{keyid.lower()}"
        if (series, day) in seen:
            continue
        seen.add((series, day))
        out.append(Point(series=series, obs_date=day, value=round(val, 2)))
    return sorted(out, key=lambda p: (p.series, p.obs_date))


# ---------------------------------------------------------------------------
# 3. FDIC BankFind Call Report Fragility & Bank Failures
# ---------------------------------------------------------------------------

def _commercial_real_estate(row: Mapping[str, Any]) -> Optional[float]:
    """Construction + multifamily + nonfarm nonresidential loans, or None when one is not reported. Never LNRE, which is every loan secured by
    property, home mortgages included. Owner-occupied buildings are counted, so this reads above the regulators' own concentration ratio."""
    parts = [parse_float_amount(row.get(k)) for k in ("LNRECONS", "LNREMULT", "LNRENRES")]
    return None if any(p is None for p in parts) else sum(p for p in parts if p is not None)


def parse_fdic_financials(payload: Mapping[str, Any]) -> List[Dict[str, Any]]:
    """Parse FDIC BankFind `/api/financials` quarterly Call Report data (thousands USD)."""
    rows = payload.get("data") if isinstance(payload, Mapping) else None
    if not isinstance(rows, list):
        return []
    out: List[Dict[str, Any]] = []
    for item in rows:
        row = item.get("data") if isinstance(item, Mapping) and isinstance(item.get("data"), Mapping) else item
        if not isinstance(row, Mapping):
            continue
        cert = str(row.get("CERT") or "").strip()
        name = str(row.get("NAME") or row.get("NAMEFULL") or "").strip()
        rep_raw = str(row.get("REPDTE") or "").strip()
        rep_date = (
            date(int(rep_raw[:4]), int(rep_raw[4:6]), int(rep_raw[6:8]))
            if len(rep_raw) == 8 and rep_raw.isdigit()
            else parse_flex_date(rep_raw)
        )
        if not cert or not name or rep_date is None:
            continue
        assets_k = parse_float_amount(row.get("ASSET"))
        dep_k = parse_float_amount(row.get("DEP"))
        unins_k = parse_float_amount(row.get("DEPUNA") or row.get("UNINSDEP"))
        cre_k = _commercial_real_estate(row)
        eq_k = parse_float_amount(row.get("EQ") or row.get("EQTOT"))
        unins_pct = round(100.0 * unins_k / dep_k, 1) if (unins_k is not None and dep_k and dep_k > 0) else None
        cre_to_eq = round(100.0 * cre_k / eq_k, 1) if (cre_k is not None and eq_k and eq_k > 0) else None
        stress_flag = "elevated" if ((unins_pct or 0) >= 45.0 or (cre_to_eq or 0) >= 250.0) else "normal"
        out.append({
            "cert": cert[:24],
            "report_date": rep_date,
            "ticker": FDIC_CERT_TICKERS.get(cert),
            "bank_name": name[:180],
            "state": str(row.get("STALP") or "").strip().upper()[:8] or None,
            "assets_m": round(assets_k / 1000.0, 2) if assets_k is not None else None,
            "deposits_m": round(dep_k / 1000.0, 2) if dep_k is not None else None,
            "uninsured_dep_pct": unins_pct,
            "cre_to_equity_pct": cre_to_eq,
            "cre_m": round(cre_k / 1000.0, 2) if cre_k is not None else None,
            "stress_flag": stress_flag,
        })
    return out


# A bank against its own earlier quarters. The fixed limits above are ordinary for the largest banks, whose depositors are companies, so they read
# "elevated" every quarter. The property rule follows the regulators' 2006 guidance: 300% of capital with 50% growth in 36 months. The two deposit
# limits are this platform's own choice.
UNINSURED_RISE_PTS = 10.0           # points above the bank's average of the last four quarters
DEPOSIT_FALL_PCT = 10.0             # in one quarter
CRE_LIMIT_PCT, CRE_GROWTH_PCT, CRE_GROWTH_QUARTERS = 300.0, 50.0, 12
CHANGE_MIN_QUARTERS = 4


def _quarters_apart(later: date, earlier: date) -> int:
    return (later.year - earlier.year) * 4 + (later.month - 1) // 3 - (earlier.month - 1) // 3


def bank_change(rows: Sequence[Mapping[str, Any]]) -> Dict[Tuple[str, date], Tuple[str, List[str]]]:
    """{(cert, quarter): ("elevated" or "normal", what changed)} for each quarter with at least four before it. A quarter missing from the reply is not
    bridged over: a comparison needs the quarter it names."""
    by: Dict[str, Dict[date, Mapping[str, Any]]] = {}
    for r in rows:
        by.setdefault(str(r["cert"]), {})[r["report_date"]] = r
    out: Dict[Tuple[str, date], Tuple[str, List[str]]] = {}
    for cert, quarters in by.items():
        for day, now in quarters.items():
            before = {_quarters_apart(day, d): r for d, r in quarters.items() if d < day}
            if any(k not in before for k in range(1, CHANGE_MIN_QUARTERS + 1)):
                continue
            why: List[str] = []
            shares = [before[k]["uninsured_dep_pct"] for k in range(1, CHANGE_MIN_QUARTERS + 1)]
            if now["uninsured_dep_pct"] is not None and None not in shares:
                rise = now["uninsured_dep_pct"] - sum(shares) / len(shares)
                if rise >= UNINSURED_RISE_PTS:
                    why.append(f"uninsured deposits {rise:.0f} points above the bank's last four quarters")
            last = before[1]["deposits_m"]
            if now["deposits_m"] is not None and last:
                fall = 100.0 * (last - now["deposits_m"]) / last
                if fall >= DEPOSIT_FALL_PCT:
                    why.append(f"deposits fell {fall:.0f}% in a quarter")
            old = (before.get(CRE_GROWTH_QUARTERS) or {}).get("cre_m")
            if old and now.get("cre_m") is not None and (now["cre_to_equity_pct"] or 0) >= CRE_LIMIT_PCT:
                growth = 100.0 * (now["cre_m"] - old) / old
                if growth >= CRE_GROWTH_PCT:
                    why.append(f"commercial property loans {now['cre_to_equity_pct']:.0f}% of equity, up {growth:.0f}% in three years")
            out[(cert, day)] = ("elevated" if why else "normal", why)
    return out


def parse_fdic_failures(payload: Mapping[str, Any]) -> List[Dict[str, Any]]:
    """Parse FDIC `/api/failures` failed-bank archive into stress records."""
    rows = payload.get("data") if isinstance(payload, Mapping) else None
    if not isinstance(rows, list):
        return []
    out: List[Dict[str, Any]] = []
    for item in rows:
        row = item.get("data") if isinstance(item, Mapping) and isinstance(item.get("data"), Mapping) else item
        if not isinstance(row, Mapping):
            continue
        cert = str(row.get("CERT") or row.get("ID") or "").strip()
        name = str(row.get("NAME") or "").strip()
        fdate = parse_flex_date(row.get("FAILDATE"))
        if not cert or not name or fdate is None:
            continue
        assets_k = parse_float_amount(row.get("QBFASSET"))
        dep_k = parse_float_amount(row.get("QBFDEP"))
        out.append({
            "cert": f"fail:{cert}"[:24],
            "report_date": fdate,
            "ticker": FDIC_CERT_TICKERS.get(cert),
            "bank_name": name[:180],
            "state": str(row.get("PSTALP") or "").strip().upper()[:8] or None,
            "assets_m": round(assets_k / 1000.0, 2) if assets_k is not None else None,
            "deposits_m": round(dep_k / 1000.0, 2) if dep_k is not None else None,
            "uninsured_dep_pct": None,
            "cre_to_equity_pct": None,
            "stress_flag": "failed",
        })
    return out


# ---------------------------------------------------------------------------
# 4. NRC Daily US Nuclear Power Reactor Status
# ---------------------------------------------------------------------------

def _match_nrc_ticker(unit_name: str) -> Optional[str]:
    low = re.sub(r"\s+", " ", unit_name.strip().lower())
    for prefix, ticker in NRC_PLANT_TICKERS:
        if prefix in low:
            return ticker
    return None


def parse_nrc_reactor_status(text: str, *, max_days: int = 30) -> List[Point]:
    """Parse NRC pipe-delimited `PowerReactorStatusForLast365Days.txt` into fleet & utility % uptime."""
    if not text or not text.strip():
        return []
    by_day_all: Dict[date, List[float]] = defaultdict(list)
    by_day_ticker: Dict[Tuple[str, date], List[float]] = defaultdict(list)
    for line in text.splitlines():
        if "|" not in line or line.lower().startswith("reportdt"):
            continue
        parts = [p.strip() for p in line.split("|")]
        if len(parts) < 3:
            continue
        day = parse_flex_date(parts[0].split(" ")[0])
        unit = parts[1]
        power = parse_float_amount(parts[2])
        if day is None or not unit or power is None or power < 0 or power > 105:
            continue
        by_day_all[day].append(power)
        tk = _match_nrc_ticker(unit)
        if tk:
            by_day_ticker[(tk, day)].append(power)

    recent_days = sorted(by_day_all.keys())[-max_days:]
    recent_set = set(recent_days)
    out: List[Point] = []
    for day in recent_days:
        vals = by_day_all[day]
        out.append(Point(series="nrc:US_FLEET:avg_power_pct", obs_date=day, value=round(sum(vals) / len(vals), 2)))
        offline = sum(1 for v in vals if v <= 5.0)
        out.append(Point(series="nrc:US_FLEET:offline_reactors", obs_date=day, value=float(offline)))
    for (tk, day), vals in sorted(by_day_ticker.items()):
        if day in recent_set:
            out.append(Point(series=f"nrc:{tk}:avg_power_pct", obs_date=day, value=round(sum(vals) / len(vals), 2)))
    return out
