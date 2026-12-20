"""
tests/test_public_data_expansion.py

Unit and route tests covering all 15 free public data expansion feeds:
  - shared/utils/public_accountability.py (6 feeds)
  - shared/utils/public_consumer_corp.py (5 feeds)
  - shared/utils/public_physical_dev.py (4 feeds)
  - services/api_gateway/routes/public_data.py (4 endpoints)
  - services/collector-filings/public_corp_expansion.py (sec_slot enforcement)
"""
from __future__ import annotations

import asyncio
from datetime import date
from typing import Any, Dict, List

import pytest

from shared.utils import public_accountability as pa
from shared.utils import public_consumer_corp as pcc
from shared.utils import public_physical_dev as ppd


# ---------------------------------------------------------------------------
# Wave 1 + 3 Accountability Parsers (6 feeds)
# ---------------------------------------------------------------------------

def test_parse_house_fd_xml_filters_ptrs_and_builds_urls() -> None:
    xml = """<?xml version="1.0" encoding="UTF-8"?>
    <FinancialDisclosure>
      <Member>
        <First>Jane</First>
        <Last>Doe</Last>
        <FilingType>P</FilingType>
        <StateDst>CA12</StateDst>
        <FilingDate>11/15/2026</FilingDate>
        <DocID>20025511</DocID>
      </Member>
      <Member>
        <First>John</First>
        <Last>Skip</Last>
        <FilingType>O</FilingType>
        <StateDst>TX05</StateDst>
        <FilingDate>05/01/2026</FilingDate>
        <DocID>10011122</DocID>
      </Member>
    </FinancialDisclosure>"""
    rows = pa.parse_house_fd_xml(xml, year=2026)
    assert len(rows) == 1
    assert rows[0]["doc_id"] == "house:2026:20025511"
    assert rows[0]["member"] == "Jane Doe"
    assert rows[0]["state"] == "CA"
    assert rows[0]["filed_date"] == date(2026, 11, 15)
    assert rows[0]["source_url"].endswith("/ptr-pdfs/2026/20025511.pdf")
    assert pa.parse_house_fd_xml("<broken", year=2026) == []


def test_parse_senate_ptr_rows_and_committee_conflict() -> None:
    rows = pa.parse_senate_ptr_rows(
        [
            {
                "senator": "Sen. Alex Smith",
                "party": "R",
                "state": "VA",
                "ticker": "LMT",
                "asset_description": "Lockheed Martin Corp",
                "type": "Purchase",
                "amount": "$15,001 - $50,000",
                "transaction_date": "2026-11-10",
                "disclosure_date": "2026-11-22",
            }
        ],
        member_committees={"Sen. Alex Smith": ["Senate Armed Services Committee"]},
    )
    assert len(rows) == 1
    assert rows[0]["chamber"] == "Senate"
    assert rows[0]["side"] == "buy"
    assert rows[0]["ticker"] == "LMT"
    assert rows[0]["committee_conflict"] == "Senate Armed Services Committee"


def test_parse_fec_contributions_maps_ticker_and_cycle() -> None:
    payload = {
        "results": [
            {
                "sub_id": "40112233",
                "committee_id": "C00303024",
                "committee": {"name": "LOCKHEED MARTIN CORPORATION PAC"},
                "recipient_name": "FRIENDS OF SENATOR X",
                "candidate_party": "DEM",
                "candidate_office": "S",
                "disbursement_amount": 5000.0,
                "disbursement_date": "2026-10-14",
                "two_year_transaction_period": 2026,
            }
        ]
    }
    rows = pa.parse_fec_contributions(payload)
    assert len(rows) == 1
    assert rows[0]["ticker"] == "LMT"
    assert rows[0]["amount_usd"] == 5000.0
    assert rows[0]["cycle"] == 2026


def test_parse_fara_principals_csv() -> None:
    csv_text = (
        "Registration Number,Registrant Name,Foreign Principal,Country/Location Represented,"
        "Foreign Principal Registration Date,Foreign Principal Termination Date,Address 1\n"
        "6789,Capitol Advisors LLC,Sovereign Energy Ministry,Saudi Arabia,03/15/2025,,1200 K St NW\n"
    )
    rows = pa.parse_fara_principals(csv_text)
    assert len(rows) == 1
    assert rows[0]["reg_num"] == "6789"
    assert rows[0]["country"] == "Saudi Arabia"
    assert rows[0]["terminated_date"] is None
    assert rows[0]["reg_date"] == date(2025, 3, 15)


def test_parse_socrata_and_muckrock_surveillance_contracts() -> None:
    socrata_rows = [
        {
            "contract_id": "PO-991",
            "vendor_name": "Axon Enterprise Inc",
            "department": "Police Department",
            "description": "Body-worn camera cloud storage renewal",
            "contract_amount": "$1,450,000.00",
            "award_date": "2026-08-01",
        },
        {
            "contract_id": "PO-992",
            "vendor_name": "Office Paper Co",
            "department": "Parks",
            "description": "Copy paper",
            "contract_amount": "$500",
            "award_date": "2026-08-02",
        },
    ]
    parsed = pa.parse_socrata_contracts(socrata_rows, city="Austin", state="TX")
    assert len(parsed) == 1
    assert parsed[0]["ticker"] == "AXON"
    assert parsed[0]["amount_usd"] == 1450000.0

    muckrock = pa.parse_muckrock_foia(
        {
            "results": [
                {
                    "id": 88123,
                    "title": "Flock Safety ALPR Camera Contract & Audit Logs",
                    "agency": {"name": "Metro Police Dept"},
                    "state": "wa",
                    "datetime_done": "2026-09-12T10:00:00Z",
                    "absolute_url": "/foi/metro-88123/",
                }
            ]
        }
    )
    assert len(muckrock) == 1
    assert muckrock[0]["vendor"] == "Flock Safety"
    assert muckrock[0]["ticker"] is None
    assert muckrock[0]["url"].startswith("https://www.muckrock.com/")


def test_parse_epa_echo_and_osha_inspections() -> None:
    epa = pa.parse_epa_echo(
        {
            "Results": {
                "Facilities": [
                    {
                        "RegistryID": "1100001",
                        "FacName": "EXXONMOBIL BAYTOWN REFINERY",
                        "FacState": "TX",
                        "FacLat": "29.74",
                        "FacLong": "-95.01",
                        "FacTotalPenalties": "$250,000",
                        "FacDateLastFormalAction": "09/20/2026",
                        "FacSNCFlg": "Y",
                        "FacQtrsWithNC": "4",
                    }
                ]
            }
        }
    )
    assert len(epa) == 1
    assert epa[0]["ticker"] == "XOM"
    assert epa[0]["penalty_usd"] == 250000.0

    osha = pa.parse_osha_inspections(
        [
            {
                "activity_nr": "998877",
                "estab_name": "Tesla Inc Fremont Factory",
                "site_state": "CA",
                "total_current_penalty": 45000,
                "open_date": "2026-10-01",
                "insp_type": "Complaint",
            }
        ]
    )
    assert len(osha) == 1
    assert osha[0]["ticker"] == "TSLA"
    assert osha[0]["penalty_usd"] == 45000.0


def test_parse_irs_990_orgs() -> None:
    rows = pa.parse_irs_990_orgs(
        {
            "organizations": [
                {
                    "ein": 123456789,
                    "name": "AXON PUBLIC SAFETY FOUNDATION",
                    "ntee_code": "I20",
                    "tax_prd_yr": 2025,
                    "totrevenue": 4200000,
                    "totassetsend": 9500000,
                    "city": "Scottsdale",
                    "state": "AZ",
                }
            ]
        },
        linked_ticker="AXON",
    )
    assert len(rows) == 1
    assert rows[0]["ein"] == "123456789"
    assert rows[0]["linked_ticker"] == "AXON"
    assert rows[0]["assets_usd"] == 9500000.0


# ---------------------------------------------------------------------------
# Wave 1 + 2 Consumer, Executive Pay, Safety, Workforce & Innovation (5 feeds)
# ---------------------------------------------------------------------------

def test_parse_cfpb_complaints_and_velocity_spike() -> None:
    hits: List[Dict[str, Any]] = []
    # 6 baseline days with 1 complaint/day, then day 7 jumps to 10 complaints.
    for day_num in range(1, 7):
        hits.append({
            "_source": {
                "company": "WELLS FARGO & COMPANY",
                "date_received": f"2026-11-0{day_num}",
                "product": "Checking or savings account",
                "timely": "Yes",
            }
        })
    for _ in range(10):
        hits.append({
            "_source": {
                "company": "WELLS FARGO & COMPANY",
                "date_received": "2026-11-07",
                "product": "Checking or savings account",
                "timely": "Yes",
            }
        })
    rows = pcc.parse_cfpb_complaints({"hits": {"hits": hits}})
    assert len(rows) == 7
    spike = rows[-1]
    assert spike["ticker"] == "WFC"
    assert spike["complaint_count"] == 10
    assert spike["velocity_z"] is not None and spike["velocity_z"] >= 5.0


def test_parse_def14a_exec_pay_and_say_on_pay_8k() -> None:
    facts = {
        "facts": {
            "ecd": {
                "PeoTotalCompAmt": {"units": {"USD": [{"fy": 2025, "val": 24000000, "filed": "2026-04-15", "accn": "0001-26-0001"}]}},
                "MedianEmployeeCompAmt": {"units": {"USD": [{"fy": 2025, "val": 80000, "filed": "2026-04-15", "accn": "0001-26-0001"}]}},
            }
        }
    }
    rows = pcc.parse_def14a_exec_pay(facts, ticker="NVDA", cik="1045810")
    assert len(rows) == 1
    assert rows[0]["pay_ratio"] == 300.0
    assert rows[0]["cik"] == "0001045810"

    sop = pcc.parse_say_on_pay_8k(
        "Proposal 2: Advisory Vote on Executive Compensation (Say-on-Pay). Votes For: 1,200,000,000 Votes Against: 300,000,000",
        ticker="NVDA",
        cik="1045810",
        filed_date="2026-06-20",
        accession="0001-26-0002",
    )
    assert sop is not None
    assert sop["say_on_pay_for_pct"] == 80.0


def test_parse_nhtsa_and_openfda_recalls() -> None:
    nhtsa = pcc.parse_nhtsa_recalls(
        {
            "results": [
                {
                    "NHTSACampaignNumber": "26V123000",
                    "Manufacturer": "Tesla, Inc.",
                    "ReportReceivedDate": "2026-10-05",
                    "PotentialNumberOfUnitsAffected": 250000,
                    "Summary": "Rearview camera image may not display.",
                }
            ]
        }
    )
    assert len(nhtsa) == 1
    assert nhtsa[0]["ticker"] == "TSLA"
    assert nhtsa[0]["severity"] == "high"

    fda = pcc.parse_openfda_recalls(
        {
            "results": [
                {
                    "recall_number": "Z-1042-2026",
                    "recalling_firm": "Medtronic Minimed",
                    "classification": "Class I",
                    "report_date": "20261112",
                    "reason_for_recall": "Battery cap contact defect",
                }
            ]
        },
        category="device",
    )
    assert len(fda) == 1
    assert fda[0]["ticker"] == "MDT"
    assert fda[0]["severity"] == "high"
    assert fda[0]["recall_date"] == date(2026, 11, 12)


def test_parse_h1b_lca_and_warn_notices() -> None:
    h1b_csv = (
        "CASE_STATUS,EMPLOYER_NAME,WORKSITE_STATE,WORKSITE_CITY,DECISION_DATE,TOTAL_WORKER_POSITIONS,WAGE_RATE_OF_PAY_FROM,WAGE_UNIT_OF_PAY\n"
        "CERTIFIED,NVIDIA CORPORATION,CA,Santa Clara,2026-10-12,3,210000,Year\n"
        "CERTIFIED,NVIDIA CORPORATION,CA,Santa Clara,2026-10-18,2,230000,Year\n"
        "DENIED,NVIDIA CORPORATION,CA,Santa Clara,2026-10-19,1,100000,Year\n"
    )
    h1b = pcc.parse_h1b_lca_csv(h1b_csv)
    assert len(h1b) == 1
    assert h1b[0]["ticker"] == "NVDA"
    assert h1b[0]["headcount"] == 5
    assert h1b[0]["kind"] == "hiring_h1b"

    warn_csv = (
        "Company,City,No. of Employees,Effective Date\n"
        "Intel Corporation,Folsom,420,12/01/2026\n"
    )
    warn = pcc.parse_warn_notices_csv(warn_csv, state="CA")
    assert len(warn) == 1
    assert warn[0]["ticker"] == "INTC"
    assert warn[0]["headcount"] == 420
    assert warn[0]["kind"] == "layoff_warn"


def test_parse_fcc_and_patentsview() -> None:
    fcc = pcc.parse_fcc_filings(
        {
            "results": [
                {
                    "fcc_id": "BCG-E8888A",
                    "applicant": "Apple Inc.",
                    "equipment_description": "Wearable UWB Transceiver",
                    "grant_date": "2026-11-01",
                }
            ]
        }
    )
    assert len(fcc) == 1
    assert fcc[0]["ticker"] == "AAPL"

    pv = pcc.parse_patentsview_grants(
        {
            "patents": [
                {
                    "patent_id": "12123456",
                    "patent_title": "Optical interconnect for tensor accelerators",
                    "patent_date": "2026-11-05",
                    "assignees": [{"assignee_organization": "NVIDIA Corporation"}],
                    "cpc_current": [{"cpc_group_id": "G06N3/063"}],
                }
            ]
        }
    )
    assert len(pv) == 1
    assert pv[0]["ticker"] == "NVDA"
    assert pv[0]["category"] == "G06N3/063"


# ---------------------------------------------------------------------------
# Wave 1 + 2 + 3 Physical, AI Dev Adoption & DeFi Liquidity (4 feeds)
# ---------------------------------------------------------------------------

def test_parse_eia_rto_demand_and_natgas() -> None:
    rto_pts = ppd.parse_eia_rto_demand(
        {
            "response": {
                "data": [
                    {"respondent": "PJM", "type": "D", "period": "2026-11-20T14", "value": "110000"},
                    {"respondent": "PJM", "type": "D", "period": "2026-11-20T18", "value": "130000"},
                ]
            }
        }
    )
    by_s = {p.series: p.value for p in rto_pts}
    assert by_s["rto:PJM:peak_mwh"] == 130000.0
    assert by_s["rto:PJM:mean_mwh"] == 120000.0

    ng_pts = ppd.parse_eia_natgas_storage(
        {"response": {"data": [{"period": "2026-11-14", "duoarea": "R48", "value": 3915}]}}
    )
    assert len(ng_pts) == 1
    assert ng_pts[0].series == "natgas:R48:bcf"
    assert ng_pts[0].value == 3915.0


def test_parse_dev_adoption_hf_pypi_github() -> None:
    today = date(2026, 11, 20)
    hf = ppd.parse_hf_org_models(
        [{"downloads": 120000, "likes": 450}, {"downloads": 80000, "likes": 250}],
        org="nvidia",
        ticker="NVDA",
        obs_date=today,
    )
    assert {p.series: p.value for p in hf}["hf:NVDA:nvidia:downloads_30d"] == 200000.0

    pypi = ppd.parse_pypi_recent(
        {"data": {"last_day": 50000, "last_week": 340000, "last_month": 1400000}},
        package="pymongo",
        ticker="MDB",
        obs_date=today,
    )
    assert len(pypi) == 3
    assert pypi[0].series == "pypi:MDB:pymongo:day"

    gh = ppd.parse_github_repo_stats(
        {"stargazers_count": 18500, "forks_count": 2100, "open_issues_count": 320},
        repo="NVIDIA/TensorRT-LLM",
        ticker="NVDA",
        obs_date=today,
    )
    assert {p.series: p.value for p in gh}["gh:NVDA:nvidia_tensorrt-llm:stars"] == 18500.0


def test_parse_usgs_water_and_usda_crops() -> None:
    usgs = ppd.parse_usgs_water_iv(
        {
            "value": {
                "timeSeries": [
                    {
                        "sourceInfo": {"siteCode": [{"value": "07032000"}]},
                        "variable": {"variableCode": [{"value": "00065"}]},
                        "values": [
                            {
                                "value": [
                                    {"value": "-6.2", "dateTime": "2026-11-20T12:00:00-06:00"}
                                ]
                            }
                        ],
                    }
                ]
            }
        }
    )
    assert len(usgs) == 1
    assert usgs[0].series == "mississippi_memphis_ft"
    assert usgs[0].value == -6.2

    usda = ppd.parse_usda_crop_progress(
        {
            "data": [
                {"commodity_desc": "CORN", "unit_desc": "PCT GOOD", "Value": "51", "week_ending": "2026-08-16"},
                {"commodity_desc": "CORN", "unit_desc": "PCT EXCELLENT", "Value": "14", "week_ending": "2026-08-16"},
            ]
        }
    )
    assert len(usda) == 1
    assert usda[0].series == "usda:corn:good_excellent_pct"
    assert usda[0].value == 65.0


def test_parse_defillama_stablecoins_and_fees() -> None:
    today = date(2026, 11, 20)
    stables = ppd.parse_defillama_stablecoins(
        {
            "peggedAssets": [
                {
                    "symbol": "USDT",
                    "circulating": {"peggedUSD": 140_000_000_000},
                    "circulatingPrevWeek": {"peggedUSD": 138_500_000_000},
                },
                {
                    "symbol": "USDC",
                    "circulating": {"peggedUSD": 42_000_000_000},
                    "circulatingPrevWeek": {"peggedUSD": 41_000_000_000},
                },
            ]
        },
        obs_date=today,
    )
    by_s = {p.series: p.value for p in stables}
    assert by_s["stable:TOTAL:circulating_usd"] == 182_000_000_000.0
    assert by_s["stable:TOTAL:net_7d_usd"] == 2_500_000_000.0

    fees = ppd.parse_defillama_fees(
        {
            "total24h": 28_500_000,
            "total7d": 195_000_000,
            "protocols": [{"slug": "tether", "total24h": 15_000_000}],
        },
        obs_date=today,
    )
    assert {p.series: p.value for p in fees}["defi:protocol:tether:fees_24h_usd"] == 15_000_000.0


# ---------------------------------------------------------------------------
# API Gateway Route Tests (mocked DB)
# ---------------------------------------------------------------------------

class _FakeDB:
    async def query(self, sql: str, *args: Any) -> List[Dict[str, Any]]:
        if "SELECT COUNT(*)" in sql:
            return [{"n": 3}]
        if "FROM congress_trades" in sql:
            return [{
                "doc_id": "house:2026:1",
                "member": "Jane Doe",
                "chamber": "House",
                "party": "D",
                "state": "CA",
                "ticker": "NVDA",
                "asset_description": "NVIDIA",
                "side": "buy",
                "amount_range": "$15,001 - $50,000",
                "traded_date": date(2026, 11, 10),
                "filed_date": date(2026, 11, 15),
                "committee_conflict": None,
                "source_url": None,
            }]
        if "FROM alt_series" in sql and "GROUP BY feed" in sql:
            return [{"feed": "usgs_water", "n": 5, "latest_date": date(2026, 11, 20)}]
        if "FROM alt_series" in sql and "usgs_water" in (args[0] if args else []):
            return [{"feed": "usgs_water", "series": "mississippi_memphis_ft", "obs_date": date(2026, 11, 20), "value": -6.0}]
        return []


def test_public_data_api_routes_return_structured_payloads() -> None:
    from services.api_gateway.routes import public_data as route

    db = _FakeDB()
    ov = asyncio.run(route.get_public_data_overview(db=db, _user=None))
    assert ov["counts"]["congress_trades"] == 3
    assert ov["series_feeds"]["usgs_water"]["count"] == 5

    tk = asyncio.run(route.get_ticker_public_data("nvda", limit=10, db=db, _user=None))
    assert tk["ticker"] == "NVDA"
    assert len(tk["congress_trades"]) == 1
    assert tk["congress_trades"][0]["traded_date"] == "2026-11-10"

    macro = asyncio.run(route.get_public_macro_feed(db=db, _user=None))
    assert len(macro["usgs_water"]) == 1
    assert macro["usgs_water"][0]["low_water_alert"] is True

    with pytest.raises(Exception):
        asyncio.run(route.get_ticker_public_data("BAD TICKER!!", limit=10, db=db, _user=None))


# ---------------------------------------------------------------------------
# Collector Module Unit Tests (civic, macro, filings + sec_slot verification)
# ---------------------------------------------------------------------------

def _load_module(name: str, rel_path: str) -> Any:
    import importlib.util
    from pathlib import Path

    root = Path(__file__).resolve().parents[1]
    spec = importlib.util.spec_from_file_location(name, str(root / rel_path))
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_collector_civic_public_expansion_zip_helper() -> None:
    import io
    import zipfile

    mod = _load_module("collector_civic_public_expansion", "services/collector-civic/public_expansion.py")
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("2026FD.xml", "<FinancialDisclosure></FinancialDisclosure>")
    extracted = mod._extract_first_zip_member(buf.getvalue(), ".xml")
    assert "<FinancialDisclosure>" in extracted
    assert mod._extract_first_zip_member(buf.getvalue(), ".csv") == ""


def test_collector_macro_public_expansion_store_points_dedupes() -> None:
    mod = _load_module("collector_macro_public_expansion", "services/collector-macro/public_macro_expansion.py")

    class _MemDB:
        def __init__(self) -> None:
            self.inserted: List[Any] = []

        async def query(self, sql: str, *args: Any) -> List[Dict[str, Any]]:
            return [{"series": "stable:TOTAL:circulating_usd", "obs_date": date(2026, 11, 20), "value": 100.0}]

        async def execute_many(self, sql: str, rows: List[Any]) -> None:
            self.inserted.extend(rows)

    db = _MemDB()
    pts = [
        ppd.Point(series="stable:TOTAL:circulating_usd", obs_date=date(2026, 11, 20), value=100.0),
        ppd.Point(series="stable:TOTAL:net_7d_usd", obs_date=date(2026, 11, 20), value=5.0),
    ]
    written = asyncio.run(mod.store_points(db, "defillama_stables", pts))
    assert written == 1
    assert len(db.inserted) == 1
    assert db.inserted[0][1] == "stable:TOTAL:net_7d_usd"


def test_collector_filings_exec_comp_enforces_sec_slot(monkeypatch: pytest.MonkeyPatch) -> None:
    mod = _load_module("collector_filings_public_corp_expansion", "services/collector-filings/public_corp_expansion.py")
    slot_calls = 0

    async def _fake_slot() -> None:
        nonlocal slot_calls
        slot_calls += 1

    monkeypatch.setattr(mod, "sec_slot", _fake_slot)

    class _Resp:
        status = 200

        async def __aenter__(self) -> "_Resp":
            return self

        async def __aexit__(self, *args: Any) -> bool:
            return False

        async def json(self, content_type: Any = None) -> Dict[str, Any]:
            return {
                "facts": {
                    "ecd": {
                        "PeoTotalCompAmt": {"units": {"USD": [{"fy": 2025, "val": 10_000_000, "filed": "2026-04-10"}]}},
                        "MedianEmployeeCompAmt": {"units": {"USD": [{"fy": 2025, "val": 100_000, "filed": "2026-04-10"}]}},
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
    stored = asyncio.run(mod.poll_exec_comp_xbrl(db, _Session(), {"User-Agent": "test"}, {"1045810": "NVDA"}))
    assert slot_calls == 1
    assert stored == 1
    assert db.rows[0][6] == 100.0  # pay_ratio = 10M / 100k

