"""
tests/test_public_data_wave4_to_6.py

Unit, collector, and API Gateway tests covering all 14 Wave 4–6 free public feeds:
  - shared/utils/public_liquidity_credit.py (Treasury DTS, NY Fed RRP/SRF/PD, FDIC, NRC)
  - shared/utils/public_cyber_health_infra.py (SEC red flags, CISA KEV/HHS, ClinicalTrials,
    Zillow/Redfin, FAA/Airplanes.live, NOAA Kp/NHC/Cables, Statuspage outages)
  - shared/utils/public_subsidies_trade.py (USAspending grants/loans, CMS Open Payments & Medicare,
    Trade.gov sanctions, Congress.gov bills, NLRB union drives)
  - services/collector-filings/public_corp_wave4.py (`sec_slot()` verification)
  - services/collector-macro/public_macro_wave4.py & services/collector-civic/public_wave4.py
  - services/api_gateway/routes/public_data.py (`/macro` net liquidity & `/risk-radar`)
"""
from __future__ import annotations

import asyncio
from datetime import date
from typing import Any, Dict, List

import pytest

from shared.utils import public_cyber_health_infra as pchi
from shared.utils import public_liquidity_credit as plc
from shared.utils import public_subsidies_trade as pst


# ---------------------------------------------------------------------------
# Wave 4 — Liquidity, Credit & Nuclear Fleet
# ---------------------------------------------------------------------------

def test_treasury_dts_and_net_dollar_liquidity() -> None:
    cash = plc.parse_treasury_dts_cash(
        {
            "data": [
                {
                    "record_date": "2026-12-18",
                    "account_type": "Treasury General Account (TGA) Closing Balance",
                    "close_today_bal": "785400",
                }
            ]
        }
    )
    assert len(cash) == 1
    assert cash[0].series == "tga:closing_balance_m"
    assert cash[0].value == 785400.0

    flows = plc.parse_treasury_dts_flows(
        {
            "data": [
                {
                    "record_date": "2026-12-18",
                    "transaction_catg": "Withheld Income and Employment Taxes",
                    "transaction_today_amt": "14200",
                },
                {
                    "record_date": "2026-12-18",
                    "transaction_catg": "Interest on Treasury Securities",
                    "transaction_today_amt": "3800",
                },
            ]
        }
    )
    by_s = {p.series: p.value for p in flows}
    assert by_s["dts:withheld_taxes_m"] == 14200.0
    assert by_s["dts:debt_interest_m"] == 3800.0

    liq = plc.compute_net_dollar_liquidity_b(tga_millions=785400.0, rrp_billions=120.5, srf_billions=5.0)
    assert liq is not None
    assert liq["tga_billions"] == 785.4
    assert liq["plumbing_drain_billions"] == 900.9


def test_nyfed_repo_ops_and_primary_dealers() -> None:
    rrp = plc.parse_nyfed_repo_ops(
        {
            "repo": {
                "operations": [
                    {
                        "operationDate": "2026-12-18",
                        "totalAmtAccepted": 150_000_000_000,
                        "participatingCpty": 42,
                    }
                ]
            }
        }
    )
    by_s = {p.series: p.value for p in rrp}
    assert by_s["nyfed:on_rrp_b"] == 150.0
    assert by_s["nyfed:on_rrp_cpty"] == 42.0

    pd = plc.parse_nyfed_primary_dealers(
        {"pd": {"timeseries": [{"keyid": "PDPOSGST-TOT", "asofdate": "2026-12-11", "value": "245100"}]}}
    )
    assert len(pd) == 1
    assert pd[0].series == "nyfed:pd:pdposgst-tot"


def test_fdic_financials_and_failures() -> None:
    fin = plc.parse_fdic_financials(
        {
            "data": [
                {
                    "data": {
                        "CERT": "57512",
                        "NAME": "Western Alliance Bank",
                        "STALP": "AZ",
                        "REPDTE": "20260930",
                        "ASSET": 80_000_000,
                        "DEP": 66_000_000,
                        "DEPUNA": 33_000_000,
                        "LNRECONS": 3_000_000,
                        "LNREMULT": 5_000_000,
                        "LNRENRES": 10_000_000,
                        "LNRE": 40_000_000,
                        "EQ": 6_000_000,
                    }
                }
            ]
        }
    )
    assert len(fin) == 1
    assert fin[0]["ticker"] == "WAL"
    assert fin[0]["uninsured_dep_pct"] == 50.0
    assert fin[0]["cre_to_equity_pct"] == 300.0                 # the three commercial parts, not all property loans
    assert fin[0]["stress_flag"] == "elevated"

    fails = plc.parse_fdic_failures(
        {"data": [{"data": {"CERT": "99999", "NAME": "Sample Failed Bank", "PSTALP": "CA", "FAILDATE": "05/01/2026", "QBFASSET": 500000}}]}
    )
    assert len(fails) == 1
    assert fails[0]["stress_flag"] == "failed"


def test_nrc_nuclear_reactor_status() -> None:
    txt = (
        "ReportDt|Unit|Power\n"
        "12/18/2026 12:00:00 AM|Braidwood 1|100\n"
        "12/18/2026 12:00:00 AM|Braidwood 2|0\n"
        "12/18/2026 12:00:00 AM|Vogtle 3|100\n"
    )
    pts = plc.parse_nrc_reactor_status(txt)
    by_s = {p.series: p.value for p in pts}
    assert by_s["nrc:US_FLEET:offline_reactors"] == 1.0
    assert by_s["nrc:CEG:avg_power_pct"] == 50.0
    assert by_s["nrc:SO:avg_power_pct"] == 100.0


# ---------------------------------------------------------------------------
# Wave 4–5 — Red Flags, Cyber, Clinical Trials, Housing, Aviation, Hazards, Cloud
# ---------------------------------------------------------------------------

def test_sec_accounting_red_flags() -> None:
    subs = {
        "filings": {
            "recent": {
                "form": ["10-Q", "NT 10-K", "8-K", "8-K"],
                "accessionNumber": ["0001-26-0001", "0001-26-0002", "0001-26-0003", "0001-26-0004"],
                "filingDate": ["2026-11-01", "2026-11-15", "2026-11-20", "2026-11-25"],
                "items": ["", "", "4.02,9.01", "4.01,9.01"],     # as data.sec.gov sends it: one string a filing
                "primaryDocDescription": ["10-Q", "NT 10-K", "8-K", "8-K"],
            }
        }
    }
    rows = pchi.parse_sec_red_flags(subs, ticker="SMCI", cik="1375365")
    assert len(rows) == 3
    kinds = {r["flag_type"]: r["severity"] for r in rows}
    assert kinds["late_filing_nt"] == "high"
    assert kinds["restatement_4_02"] == "critical"
    assert kinds["auditor_change_4_01"] == "high"


def test_cisa_kev_and_hhs_hipaa_breaches() -> None:
    kev = pchi.parse_cisa_kev(
        {
            "vulnerabilities": [
                {
                    "cveID": "CVE-2026-9999",
                    "vendorProject": "Palo Alto Networks",
                    "product": "PAN-OS",
                    "vulnerabilityName": "Command Injection",
                    "dateAdded": "2026-12-10",
                    "dueDate": "2026-12-31",
                    "knownRansomwareCampaignUse": "Known",
                }
            ]
        }
    )
    assert len(kev) == 1
    assert kev[0]["ticker"] == "PANW"
    assert kev[0]["severity"] == "critical"

    hhs_csv = (
        "Name of Covered Entity,Individuals Affected,Breach Submission Date,Type of Breach,Location of Breached Information\n"
        "Change Healthcare Inc.,100000000,02/21/2026,Hacking/IT Incident,Network Server\n"
    )
    hhs = pchi.parse_hhs_breaches_csv(hhs_csv)
    assert len(hhs) == 1
    assert hhs[0]["ticker"] == "UNH"
    assert hhs[0]["individuals_affected"] == 100000000
    assert hhs[0]["severity"] == "critical"


def test_clinical_trials_v2() -> None:
    rows = pchi.parse_clinical_trials_v2(
        {
            "studies": [
                {
                    "protocolSection": {
                        "identificationModule": {"nctId": "NCT06123456", "briefTitle": "Phase 3 Obesity Oral Agonist"},
                        "statusModule": {"overallStatus": "ACTIVE_NOT_RECRUITING", "primaryCompletionDateStruct": {"date": "2027-03"}},
                        "sponsorCollaboratorsModule": {"leadSponsor": {"name": "Eli Lilly and Company"}},
                        "designModule": {"phases": ["PHASE3"], "enrollmentInfo": {"count": 1800}},
                        "conditionsModule": {"conditions": ["Obesity"]},
                    }
                }
            ]
        }
    )
    assert len(rows) == 1
    assert rows[0]["ticker"] == "LLY"
    assert rows[0]["primary_completion_date"] == date(2027, 3, 1)


def test_zillow_and_redfin_housing_parsers() -> None:
    z_csv = "RegionName,2026-10-31,2026-11-30\nUnited States,2050.5,2062.0\nAustin, TX,1820.0,1810.0\nSmallville,900,905\n"
    z = pchi.parse_zillow_csv(z_csv, metric="zori")
    assert any(p.series == "housing:zori:united_states" and p.value == 2062.0 for p in z)
    assert not any("smallville" in p.series for p in z)

    rf_tsv = "region\tperiod_end\tprice_drops\tmedian_sale_price\nAustin, TX\t2026-11-30\t0.34\t465000\n"
    rf = pchi.parse_redfin_tsv(rf_tsv)
    by_s = {p.series: p.value for p in rf}
    assert by_s["housing:redfin_price_drops_pct:austin_tx"] == 34.0
    assert by_s["housing:redfin_median_usd:austin_tx"] == 465000.0


def test_faa_registry_and_airplanes_live() -> None:
    faa = pchi.parse_faa_master_csv("N-NUMBER,NAME\n887WM,WALMART INC\n12345,PRIVATE INDIVIDUAL\n")
    assert faa["N887WM"][0] == "WMT"

    sightings = pchi.parse_airplanes_live(
        {"ac": [{"hex": "A1B2C3", "r": "N628TS", "flight": "N628TS ", "t": "G650", "lat": 30.2, "lon": -97.7, "alt_baro": 41000}]},
        kind="corporate_jet",
        observed_on=date(2026, 12, 18),
    )
    assert len(sightings) == 1
    assert sightings[0]["ticker"] == "TSLA"


def test_noaa_kp_nhc_storms_cables_and_statuspage() -> None:
    kp = pchi.parse_noaa_kp_index([["time_tag", "Kp"], ["2026-12-18 03:00:00", "6.33"], ["2026-12-18 06:00:00", "4.00"]])
    assert len(kp) == 1 and kp[0].value == 6.33

    storms = pchi.parse_nhc_active_storms(
        {"activeStorms": [{"id": "al092026", "name": "Helene", "classification": "HU", "intensity": 110, "basin": "AL", "lastUpdate": "2026-09-26"}]}
    )
    assert len(storms) == 1 and storms[0]["severity"] == "critical"

    cables = pchi.parse_submarine_cables_geojson({"features": [{"properties": {"id": "aae-1", "name": "Asia Africa Europe-1"}}]})
    assert len(cables) == 1 and cables[0]["source"] == "submarine_cable"

    snap = pchi.parse_statuspage_summary(
        {"status": {"indicator": "major", "description": "Major System Outage"}, "incidents": [{"name": "API elevated errors", "status": "investigating"}]},
        provider="OpenAI",
        ticker="MSFT",
        observed_on=date(2026, 12, 18),
    )
    assert snap["active_incidents"] == 1 and snap["indicator"] == "major"


# ---------------------------------------------------------------------------
# Wave 6 — Subsidies, Healthcare Money, Sanctions, Bills & Union Drives
# ---------------------------------------------------------------------------

def test_usaspending_grants_and_cms_healthcare_money() -> None:
    grants = pst.parse_usaspending_grants(
        {
            "results": [
                {
                    "Award ID": "CHIPS-2026-01",
                    "Recipient Name": "INTEL CORPORATION",
                    "Award Amount": 7865000000,
                    "Awarding Agency": "Department of Commerce",
                    "Award Type": "Project Grant",
                    "Start Date": "2026-11-01",
                    "Description": "CHIPS Act semiconductor fabrication grant",
                }
            ]
        }
    )
    assert len(grants) == 1
    assert grants[0]["ticker"] == "INTC"
    assert grants[0]["award_kind"] == "grant"

    op = pst.parse_cms_open_payments(
        {
            "results": [
                {
                    "record_id": "9981",
                    "applicable_manufacturer_or_applicable_gpo_making_payment_name": "Medtronic USA, Inc.",
                    "total_amount_of_payment_usdollars": "12500.50",
                    "program_year": "2025",
                    "nature_of_payment_or_transfer_of_value": "Consulting Fee",
                }
            ]
        }
    )
    assert len(op) == 1 and op[0]["ticker"] == "MDT"

    med = pst.parse_cms_medicare_drugs(
        [{"Brnd_Name": "Ozempic", "Gnrc_Name": "Semaglutide", "Mftr_Name": "Novo Nordisk", "Tot_Spndng_2024": "9100000000", "Tot_Benes_2024": "1500000"}]
    )
    assert len(med) == 1 and med[0]["ticker"] == "NVO" and med[0]["amount_usd"] == 9100000000.0


def test_trade_sanctions_congress_bills_and_nlrb() -> None:
    csl = pst.parse_trade_screening_list(
        {"results": [{"id": "el-1", "name": "Example Chip Co", "source": "Entity List (EL) - Bureau of Industry and Security", "start_date": "2026-10-01"}]}
    )
    assert len(csl) == 1 and csl[0]["source"] == "trade_sanctions"

    bills = pst.parse_congress_bills(
        {"bills": [{"congress": 119, "type": "HR", "number": "4201", "title": "AI Grid Reliability Act", "originChamber": "House", "latestAction": {"actionDate": "2026-12-05", "text": "Passed committee"}}]}
    )
    assert len(bills) == 1 and bills[0]["event_id"] == "bill:119:HR:4201"

    nlrb = pst.parse_nlrb_cases_csv(
        "Case Number,Case Name,Date Filed,State,Case Type,Status\n"
        "03-RC-345678,Starbucks Corporation,11/10/2026,NY,RC,Open\n"
    )
    assert len(nlrb) == 1 and nlrb[0]["ticker"] == "SBUX" and nlrb[0]["category"] == "Union Election"


# ---------------------------------------------------------------------------
# Collector & API Gateway Route Tests
# ---------------------------------------------------------------------------

def _load_mod(name: str, rel_path: str) -> Any:
    import importlib.util
    import sys
    from pathlib import Path

    root = Path(__file__).resolve().parents[1]
    folder = str((root / rel_path).parent)
    if folder not in sys.path:
        sys.path.append(folder)      # a collector runs as a script, so its own folder is on the path
    spec = importlib.util.spec_from_file_location(name, str(root / rel_path))
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_collector_filings_wave4_enforces_sec_slot(monkeypatch: pytest.MonkeyPatch) -> None:
    mod = _load_mod("collector_filings_wave4", "services/collector-filings/public_corp_wave4.py")
    slots = 0

    async def _fake_slot() -> None:
        nonlocal slots
        slots += 1

    monkeypatch.setattr(mod, "sec_slot", _fake_slot)

    class _Resp:
        status = 200

        async def __aenter__(self) -> "_Resp":
            return self

        async def __aexit__(self, *args: Any) -> bool:
            return False

        async def json(self, content_type: Any = None) -> Dict[str, Any]:
            return {
                "filings": {
                    "recent": {
                        "form": ["NT 10-K"],
                        "accessionNumber": ["0001-26-9999"],
                        "filingDate": ["2026-12-01"],
                        "items": [""],
                        "primaryDocDescription": ["NT 10-K"],
                    }
                }
            }

    class _Session:
        def get(self, *args: Any, **kwargs: Any) -> _Resp:
            return _Resp()

    class _DB:
        def __init__(self) -> None:
            self.rows: List[Any] = []

        async def execute_many(self, sql: str, rows: List[Any]) -> None:
            self.rows.extend(rows)

    db = _DB()
    stored = asyncio.run(mod.poll_sec_red_flags(db, _Session(), {"User-Agent": "test"}, {"1375365": "SMCI"}))
    assert slots == 1
    assert stored == 1


def test_wave4_collector_modules_import_and_dedupe() -> None:
    macro_mod = _load_mod("collector_macro_wave4", "services/collector-macro/public_macro_wave4.py")
    civic_mod = _load_mod("collector_civic_wave4", "services/collector-civic/public_wave4.py")
    assert hasattr(civic_mod, "cyber_breaches_pass") and hasattr(civic_mod, "aviation_intel_pass")

    class _MemDB:
        def __init__(self) -> None:
            self.rows: List[Any] = []

        async def query(self, sql: str, *args: Any) -> List[Dict[str, Any]]:
            return []

        async def execute_many(self, sql: str, rows: List[Any]) -> None:
            self.rows.extend(rows)

    db = _MemDB()
    n = asyncio.run(
        macro_mod.store_points(
            db,
            "treasury_dts",
            [plc.Point(series="tga:closing_balance_m", obs_date=date(2026, 12, 18), value=780000.0)],
        )
    )
    assert n == 1


def test_public_data_wave4_api_routes() -> None:
    from services.api_gateway.routes import public_data as route

    class _FakeDB:
        async def query(self, sql: str, *args: Any) -> List[Dict[str, Any]]:
            if "FROM alt_series" in sql:
                return [
                    {"feed": "treasury_dts", "series": "tga:closing_balance_m", "obs_date": date(2026, 12, 18), "value": 750000.0},
                    {"feed": "nyfed_liquidity", "series": "nyfed:on_rrp_b", "obs_date": date(2026, 12, 18), "value": 100.0},
                ]
            if "FROM fdic_bank_stress" in sql:
                return [{"cert": "57512", "report_date": date(2026, 9, 30), "ticker": "WAL", "bank_name": "Western Alliance", "state": "AZ", "assets_m": 80000.0, "deposits_m": 66000.0, "uninsured_dep_pct": 50.0, "cre_to_equity_pct": 260.0, "stress_flag": "elevated"}]
            return []

    db = _FakeDB()
    macro = asyncio.run(route.get_public_macro_feed(db=db, _user=None))
    assert macro["dollar_liquidity"]["tga_billions"] == 750.0
    assert macro["dollar_liquidity"]["plumbing_drain_billions"] == 850.0

    radar = asyncio.run(route.get_public_risk_radar(limit=10, db=db, _user=None))
    assert len(radar["fdic_bank_stress"]) == 1
    assert radar["fdic_bank_stress"][0]["ticker"] == "WAL"


def test_the_risk_radar_says_which_domains_it_could_not_read() -> None:
    from services.api_gateway.routes import public_data as route

    class _HalfDownDB:
        async def query(self, sql: str, *args: Any) -> List[Dict[str, Any]]:
            if "cloud_infra_outages" in sql or "cyber_breach_events" in sql:
                raise ConnectionError("down")
            return []

    radar = asyncio.run(route.get_public_risk_radar(limit=15, db=_HalfDownDB(), _user=None))
    assert sorted(radar["unavailable"]) == ["active_cloud_outages", "cyber_breaches"]
    assert radar["cyber_breaches"] == [] and radar["fdic_bank_stress"] == []
    assert len(asyncio.run(route.get_public_risk_radar(limit=15, db=None, _user=None))["unavailable"]) == 6


def test_every_risk_radar_domain_is_limited_to_current_rows() -> None:
    """Without a window each domain stays lit for good on old failures, past trials and the last row of an outage day (23 Dec 2026)."""
    from services.api_gateway.routes import public_data as route

    for name, sql in route._RADAR_SQL.items():
        assert "CURRENT_DATE" in sql or "NOW() - INTERVAL" in sql, f"{name} has no window"
