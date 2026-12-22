"""
shared/utils/public_physical_dev.py

Pure, stdlib-only parsers for physical-world, AI/developer-adoption, and
digital-liquidity time-series feeds that store into `alt_series`:
  12. US Electricity Grid (EIA API v2 Hourly RTO Demand & Weekly NatGas Storage)
  13. AI & Cloud Developer Adoption (Hugging Face Hub, PyPI Stats, GitHub REST)
  14. USGS River Water Levels (Mississippi/Ohio/Colorado barge gauges) & USDA Crop Progress
  15. DeFiLlama Stablecoin Net Mint/Burn & Protocol Revenue/Fees

All parsers emit `altdata_series.Point(series, obs_date, value)` so they
integrate cleanly with `alt_series` without schema sprawl.
"""
from __future__ import annotations

from collections import defaultdict
from datetime import date
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

from shared.utils.altdata_series import Point
from shared.utils.public_accountability import parse_flex_date, parse_float_amount

# Key US Regional Transmission Organizations (AI data-center hubs: PJM = NoVA, ERCOT = Texas).
EIA_RTO_REGIONS: Tuple[Tuple[str, str], ...] = (
    ("PJM", "PJM Interconnection (Mid-Atlantic / NoVA Data Centers)"),
    ("ERCO", "ERCOT (Texas Grid)"),
    ("CISO", "CAISO (California Grid)"),
    ("MISO", "MISO (Midwest Grid)"),
    ("NYIS", "NYISO (New York Grid)"),
    ("SWPP", "SPP (Southwest Power Pool)"),
)

# Hugging Face organizations -> listed ticker proxy.
HF_TRACKED_ORGS: Tuple[Tuple[str, str], ...] = (
    ("nvidia", "NVDA"),
    ("meta-llama", "META"),
    ("microsoft", "MSFT"),
    ("google", "GOOGL"),
    ("Qwen", "BABA"),
    ("ibm-granite", "IBM"),
    ("apple", "AAPL"),
)

# PyPI SDK packages -> listed ticker proxy (complements existing npm feed).
PYPI_TRACKED_PACKAGES: Tuple[Tuple[str, str], ...] = (
    ("snowflake-connector-python", "SNOW"),
    ("pymongo", "MDB"),
    ("datadog", "DDOG"),
    ("confluent-kafka", "CFLT"),
    ("elasticsearch", "ESTC"),
    ("cloudflare", "NET"),
    ("boto3", "AMZN"),
    ("google-genai", "GOOGL"),
    ("azure-ai-inference", "MSFT"),
    ("nvidia-ml-py", "NVDA"),
    ("palantir-oauth-client", "PLTR"),
    ("torch", "META"),
    ("transformers", "NVDA"),
)

# GitHub repositories -> listed ticker proxy.
GITHUB_TRACKED_REPOS: Tuple[Tuple[str, str], ...] = (
    ("NVIDIA/TensorRT-LLM", "NVDA"),
    ("meta-llama/llama-models", "META"),
    ("microsoft/autogen", "MSFT"),
    ("google-gemini/generative-ai-python", "GOOGL"),
    ("cloudflare/workers-sdk", "NET"),
    ("elastic/elasticsearch", "ESTC"),
    ("mongodb/mongo", "MDB"),
    ("DataDog/datadog-agent", "DDOG"),
    ("confluentinc/confluent-kafka-python", "CFLT"),
)

# USGS key freight/hydrology river gauges (site_no, series_key, label, low_water_ft).
USGS_RIVER_GAUGES: Tuple[Tuple[str, str, str, float], ...] = (
    ("07032000", "mississippi_memphis_ft", "Mississippi River at Memphis, TN", -5.0),
    ("07289000", "mississippi_vicksburg_ft", "Mississippi River at Vicksburg, MS", 5.0),
    ("07374000", "mississippi_baton_rouge_ft", "Mississippi River at Baton Rouge, LA", 6.0),
    ("03294500", "ohio_louisville_ft", "Ohio River at Louisville, KY", 11.0),
    ("09380000", "colorado_lees_ferry_ft", "Colorado River at Lees Ferry, AZ", 6.0),
)


# ---------------------------------------------------------------------------
# 12. EIA API v2 Hourly RTO Electricity Demand & Weekly NatGas Storage
# ---------------------------------------------------------------------------

def parse_eia_rto_demand(payload: Mapping[str, Any]) -> List[Point]:
    """Aggregate EIA API v2 `/electricity/rto/region-data/data/` hourly MWh into daily peak & mean."""
    resp = payload.get("response") if isinstance(payload, Mapping) and isinstance(payload.get("response"), Mapping) else payload
    rows = resp.get("data") if isinstance(resp, Mapping) else None
    if not isinstance(rows, list):
        return []
    grouped: Dict[Tuple[str, date], List[float]] = defaultdict(list)
    for row in rows:
        if not isinstance(row, Mapping):
            continue
        rto = str(row.get("respondent") or row.get("region") or "").strip().upper()
        rtype = str(row.get("type") or "D").strip().upper()
        if rtype not in ("D", "DEMAND", ""):
            continue
        day = parse_flex_date(row.get("period"))
        val = parse_float_amount(row.get("value"))
        if not rto or day is None or val is None or val <= 0:
            continue
        grouped[(rto, day)].append(val)

    points: List[Point] = []
    for (rto, day), vals in sorted(grouped.items()):
        points.append(Point(series=f"rto:{rto}:peak_mwh", obs_date=day, value=round(max(vals), 1)))
        points.append(Point(series=f"rto:{rto}:mean_mwh", obs_date=day, value=round(sum(vals) / len(vals), 1)))
    return points


def parse_eia_natgas_storage(payload: Mapping[str, Any]) -> List[Point]:
    """Parse EIA API v2 `/natural-gas/stor/wkly/data/` weekly working gas storage (Bcf)."""
    resp = payload.get("response") if isinstance(payload, Mapping) and isinstance(payload.get("response"), Mapping) else payload
    rows = resp.get("data") if isinstance(resp, Mapping) else None
    if not isinstance(rows, list):
        return []
    out: List[Point] = []
    seen = set()
    for row in rows:
        if not isinstance(row, Mapping):
            continue
        day = parse_flex_date(row.get("period"))
        val = parse_float_amount(row.get("value"))
        area = str(row.get("duoarea") or row.get("area-name") or "R48").strip().upper()
        if day is None or val is None:
            continue
        key = (f"natgas:{area}:bcf", day)
        if key in seen:
            continue
        seen.add(key)
        out.append(Point(series=key[0], obs_date=day, value=round(val, 2)))
    return sorted(out, key=lambda p: (p.series, p.obs_date))


# ---------------------------------------------------------------------------
# 13. AI & Cloud Developer Adoption (Hugging Face, PyPI, GitHub)
# ---------------------------------------------------------------------------

def parse_hf_org_models(
    models: Sequence[Mapping[str, Any]],
    *,
    org: str,
    ticker: str,
    obs_date: date,
) -> List[Point]:
    """Aggregate Hugging Face `/api/models?author=<org>` into org downloads, likes, and model count."""
    if not isinstance(models, list) or not models:
        return []
    total_dl = 0.0
    total_likes = 0.0
    count = 0
    for m in models:
        if not isinstance(m, Mapping):
            continue
        count += 1
        dl = parse_float_amount(m.get("downloads"))
        lk = parse_float_amount(m.get("likes"))
        if dl is not None and dl >= 0:
            total_dl += dl
        if lk is not None and lk >= 0:
            total_likes += lk
    if count == 0:
        return []
    slug = org.lower().replace("/", "_")
    tk = ticker.upper()
    return [
        Point(series=f"hf:{tk}:{slug}:downloads_30d", obs_date=obs_date, value=round(total_dl, 1)),
        Point(series=f"hf:{tk}:{slug}:likes", obs_date=obs_date, value=round(total_likes, 1)),
        Point(series=f"hf:{tk}:{slug}:models", obs_date=obs_date, value=float(count)),
    ]


def parse_pypi_recent(
    payload: Mapping[str, Any],
    *,
    package: str,
    ticker: str,
    obs_date: date,
) -> List[Point]:
    """Parse `pypistats.org/api/packages/{pkg}/recent` JSON into daily & weekly download Points."""
    data = payload.get("data") if isinstance(payload, Mapping) else None
    if not isinstance(data, Mapping):
        return []
    tk = ticker.upper()
    pkg = package.lower()
    out: List[Point] = []
    for k, suffix in (("last_day", "day"), ("last_week", "week"), ("last_month", "month")):
        val = parse_float_amount(data.get(k))
        if val is not None and val >= 0:
            out.append(Point(series=f"pypi:{tk}:{pkg}:{suffix}", obs_date=obs_date, value=round(val, 1)))
    return out


def parse_github_repo_stats(
    payload: Mapping[str, Any],
    *,
    repo: str,
    ticker: str,
    obs_date: date,
) -> List[Point]:
    """Parse GitHub REST `/repos/{owner}/{repo}` JSON into star, fork, and open-issue Points."""
    if not isinstance(payload, Mapping):
        return []
    stars = parse_float_amount(payload.get("stargazers_count"))
    forks = parse_float_amount(payload.get("forks_count"))
    issues = parse_float_amount(payload.get("open_issues_count"))
    tk = ticker.upper()
    slug = repo.lower().replace("/", "_")
    out: List[Point] = []
    if stars is not None:
        out.append(Point(series=f"gh:{tk}:{slug}:stars", obs_date=obs_date, value=stars))
    if forks is not None:
        out.append(Point(series=f"gh:{tk}:{slug}:forks", obs_date=obs_date, value=forks))
    if issues is not None:
        out.append(Point(series=f"gh:{tk}:{slug}:open_issues", obs_date=obs_date, value=issues))
    return out


# ---------------------------------------------------------------------------
# 14. USGS River Water Levels & USDA NASS Crop Progress
# ---------------------------------------------------------------------------

def parse_usgs_water_iv(payload: Mapping[str, Any]) -> List[Point]:
    """Parse USGS Water Services NWIS `/nwis/iv/` OR USGS OGC `/latest-continuous/items` GeoJSON."""
    if not isinstance(payload, Mapping):
        return []
    site_map = {site: series for site, series, _, _ in USGS_RIVER_GAUGES}
    latest_by_key: Dict[Tuple[str, date], float] = {}

    # Format A: USGS OGC API GeoJSON (`features` list).
    feats = payload.get("features")
    if isinstance(feats, list):
        for f in feats:
            props = f.get("properties") if isinstance(f, Mapping) and isinstance(f.get("properties"), Mapping) else {}
            loc_id = str(props.get("monitoring_location_id") or "").strip()
            site_no = loc_id.replace("USGS-", "") if loc_id.upper().startswith("USGS-") else loc_id
            param_cd = str(props.get("parameter_code") or "").strip()
            if not site_no or param_cd not in ("00065", "00060"):
                continue
            v = parse_float_amount(props.get("value"))
            d = parse_flex_date(props.get("time"))
            if v is None or d is None or v < -999000:
                continue
            base_name = site_map.get(site_no, f"usgs_{site_no}")
            suffix = "" if param_cd == "00065" else f"_{param_cd}"
            latest_by_key[(f"{base_name}{suffix}", d)] = v
        return [
            Point(series=s, obs_date=d, value=round(v, 2))
            for (s, d), v in sorted(latest_by_key.items())
        ]

    # Format B: Legacy USGS NWIS JSON (`value.timeSeries`).
    val_box = payload.get("value")
    ts_list = val_box.get("timeSeries") if isinstance(val_box, Mapping) else None
    if not isinstance(ts_list, list):
        return []
    for ts in ts_list:
        if not isinstance(ts, Mapping):
            continue
        src_info = ts.get("sourceInfo") or {}
        codes = src_info.get("siteCode") or []
        site_no = str(codes[0].get("value") if isinstance(codes, list) and codes and isinstance(codes[0], Mapping) else "").strip()
        var_info = ts.get("variable") or {}
        vcodes = var_info.get("variableCode") or []
        param_cd = str(vcodes[0].get("value") if isinstance(vcodes, list) and vcodes and isinstance(vcodes[0], Mapping) else "").strip()
        values_arr = ts.get("values") or []
        if not site_no or not isinstance(values_arr, list) or not values_arr:
            continue
        obs_list = values_arr[0].get("value") if isinstance(values_arr[0], Mapping) else []
        if not isinstance(obs_list, list) or not obs_list:
            continue
        base_name = site_map.get(site_no, f"usgs_{site_no}")
        suffix = "" if param_cd == "00065" else f"_{param_cd or 'val'}"
        series_name = f"{base_name}{suffix}"
        for o in obs_list:
            if not isinstance(o, Mapping):
                continue
            v = parse_float_amount(o.get("value"))
            d = parse_flex_date(o.get("dateTime"))
            if v is None or d is None or v < -999000:
                continue
            latest_by_key[(series_name, d)] = v
    return [
        Point(series=s, obs_date=d, value=round(v, 2))
        for (s, d), v in sorted(latest_by_key.items())
    ]


def parse_usda_crop_progress(payload: Mapping[str, Any]) -> List[Point]:
    """Parse USDA NASS QuickStats JSON for % Good + % Excellent crop condition."""
    rows = payload.get("data") if isinstance(payload, Mapping) else None
    if not isinstance(rows, list):
        return []
    grouped: Dict[Tuple[str, date], float] = defaultdict(float)
    for row in rows:
        if not isinstance(row, Mapping):
            continue
        comm = str(row.get("commodity_desc") or "").strip().lower()
        unit = str(row.get("unit_desc") or "").strip().upper()
        if not comm or ("GOOD" not in unit and "EXCELLENT" not in unit):
            continue
        val = parse_float_amount(row.get("Value"))
        dt = parse_flex_date(row.get("week_ending") or row.get("load_time"))
        if val is None or dt is None:
            continue
        grouped[(comm, dt)] += val

    return [
        Point(series=f"usda:{comm}:good_excellent_pct", obs_date=dt, value=round(total, 1))
        for (comm, dt), total in sorted(grouped.items())
    ]


# ---------------------------------------------------------------------------
# 15. DeFiLlama Stablecoin Net Mint/Burn & Protocol Revenue/Fees
# ---------------------------------------------------------------------------

def parse_defillama_stablecoins(payload: Mapping[str, Any], *, obs_date: date) -> List[Point]:
    """Parse `stablecoins.llama.fi/stablecoins` JSON into deduplicated total & top-stablecoin supply + 7d net mint/burn."""
    assets = payload.get("peggedAssets") if isinstance(payload, Mapping) else None
    if not isinstance(assets, list):
        return []
    total_now = 0.0
    total_7d_ago = 0.0
    tracked_syms = {"USDT", "USDC", "DAI", "USDE", "FDUSD"}
    # Keep largest circulating asset per tracked symbol so duplicate symbols (e.g., Ethena USDe vs minor USDE) never collide.
    best_by_sym: Dict[str, Tuple[float, Optional[float]]] = {}
    for a in assets:
        if not isinstance(a, Mapping):
            continue
        sym = str(a.get("symbol") or "").strip().upper()
        circ = a.get("circulating") if isinstance(a.get("circulating"), Mapping) else {}
        prev7 = a.get("circulatingPrevWeek") if isinstance(a.get("circulatingPrevWeek"), Mapping) else {}
        now_usd = parse_float_amount(circ.get("peggedUSD"))
        prev_usd = parse_float_amount(prev7.get("peggedUSD"))
        if now_usd is None or now_usd <= 0:
            continue
        total_now += now_usd
        if prev_usd is not None and prev_usd > 0:
            total_7d_ago += prev_usd
        if sym in tracked_syms:
            cur = best_by_sym.get(sym)
            if cur is None or now_usd > cur[0]:
                best_by_sym[sym] = (now_usd, prev_usd if (prev_usd is not None and prev_usd > 0) else None)

    out: List[Point] = []
    for sym, (now_usd, prev_usd) in sorted(best_by_sym.items()):
        out.append(Point(series=f"stable:{sym}:circulating_usd", obs_date=obs_date, value=round(now_usd, 2)))
        if prev_usd is not None:
            out.append(Point(series=f"stable:{sym}:net_7d_usd", obs_date=obs_date, value=round(now_usd - prev_usd, 2)))
    if total_now > 0:
        out.append(Point(series="stable:TOTAL:circulating_usd", obs_date=obs_date, value=round(total_now, 2)))
        if total_7d_ago > 0:
            out.append(Point(series="stable:TOTAL:net_7d_usd", obs_date=obs_date, value=round(total_now - total_7d_ago, 2)))
    return out


def parse_defillama_fees(payload: Mapping[str, Any], *, obs_date: date) -> List[Point]:
    """Parse `api.llama.fi/overview/fees` JSON into deduplicated 24h & 7d protocol fees."""
    if not isinstance(payload, Mapping):
        return []
    out: List[Point] = []
    total_24h = parse_float_amount(payload.get("total24h"))
    total_7d = parse_float_amount(payload.get("total7d"))
    if total_24h is not None and total_24h >= 0:
        out.append(Point(series="defi:fees:total_24h_usd", obs_date=obs_date, value=round(total_24h, 2)))
    if total_7d is not None and total_7d >= 0:
        out.append(Point(series="defi:fees:total_7d_usd", obs_date=obs_date, value=round(total_7d, 2)))
    protocols = payload.get("protocols")
    if isinstance(protocols, list):
        top = sorted(
            (p for p in protocols if isinstance(p, Mapping) and parse_float_amount(p.get("total24h")) is not None),
            key=lambda p: float(parse_float_amount(p.get("total24h")) or 0.0),
            reverse=True,
        )
        seen_slugs = set()
        for p in top:
            name = str(p.get("slug") or p.get("name") or "").strip().lower().replace(" ", "_")
            v24 = parse_float_amount(p.get("total24h"))
            if not name or name in seen_slugs or v24 is None or v24 <= 0:
                continue
            seen_slugs.add(name)
            out.append(Point(series=f"defi:protocol:{name}:fees_24h_usd", obs_date=obs_date, value=round(v24, 2)))
            if len(seen_slugs) >= 10:
                break
    return out
