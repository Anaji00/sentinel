"""Customer names and shares read from annual reports: what is refused, on the sentences that got through (40 reports read twice, 1 Jan 2027)."""
import asyncio
import time
from datetime import date
from typing import Any, Optional
from unittest.mock import AsyncMock, MagicMock

import pytest

from scripts import list_doubtful_customers as review
from services.agents import customer_links_job as job
from shared.utils import customer_checks as cc

WMS = ["Concentrations of Risk - The Company has a large, active customer base of approximately 16,000 customers with two customers, Ferguson and Core "
       "& Main, each representing more than 10% of annual net sales.",
       "These customers in aggregate accounted for 25.8 %, 27.0 %, and 25.8 % of fiscal 2026, 2025 and 2024 net sales, respectively."]
WMS_ONE = ["The Company has two customers, Ferguson Enterprises and Core and Main, each representing more than 10% of annual net sales; such customers "
           "accounted for 25.8 %, 25.5 %, and 24.2 % of fiscal 2024, 2023 and 2022 net sales, respectively."]
MAT = ["During 2025, Mattel's three largest customers (Walmart at $1.08 billion, Target at $0.63 billion, and Amazon at $0.52 billion) accounted for "
       "approximately 42% of worldwide consolidated net sales."]
FBIN = ["Approximately 16% of 2025 net sales were to international markets, and sales to two of the Company’s customers, Lowe’s Companies, Inc.",
        "In 2025, sales to our top ten customers represented approximately 52% of total sales."]
AMBA = ["The customer representing 10% or more of revenue for the fiscal year ended January 31, 2026 was WT, which accounted for approximately 70 % of total revenue.",
        "The customer representing 10% or more of revenue for the fiscal year ended January 31, 2025 was WT, which accounted for approximately 63 % of total revenue."]
TEL = ["● | Sensors (10% of segment’s net sales)— We offer a portfolio of sensor solutions that are used by customers across multiple industries.",
       "Commercial transportation (15% of segment’s net sales)— We deliver reliable connectivity products.",
       "During fiscal 2025, approximately 13% of our net sales were to customers in the digital data networks end market, approximately 12% of our net "
       "sales were to customers in the automation and connected living end market."]


@pytest.mark.parametrize("name,pct,passages,why", [
    ("Ferguson", 25.8, WMS, cc.UNTIED), ("Core & Main", 10.0, WMS, cc.THRESHOLD),
    ("Core and Main", 25.5, WMS_ONE, cc.SHARED), ("Ferguson Enterprises", 25.8, WMS_ONE, cc.SHARED),
    ("Walmart", 42, MAT, cc.SHARED), ("Target", 42, MAT, cc.SHARED), ("Amazon", 42, MAT, cc.SHARED),
    ("Lowe’s Companies, Inc", 16, FBIN, cc.UNTIED),
    ("WT", 63, AMBA, cc.OTHER_YEAR), ("WT", 70, AMBA, ""),
    ("Walmart", 21, ["Walmart accounted for 22 %, 21 % and 20 % of net sales in 2025, 2024 and 2023, respectively."], cc.OTHER_YEAR),
    ("Walmart", 20, ["Walmart accounted for 22 %, 21 % and 20 % of net sales in 2023, 2024 and 2025, respectively."], ""),
    ("Walmart", 22, ["Walmart accounted for 22 %, 21 % and 20 % of net sales in 2023, 2024 and 2025, respectively."], cc.OTHER_YEAR),
    ("Walmart", 31, ["Sales to Walmart represented 31% of net sales of our Pet Food segment."], cc.PART),
    ("Walmart", 31, ["Sales to Walmart represented 31% of our U.S. net sales."], cc.PART),
    ("Walmart", 31, ["Walmart accounted for 31% of accounts receivable and customers paid on time; revenue grew."], cc.PART),
    ("Lowe's", 31, ["Revenue from Lowe's and The Home Depot together was 31% of net sales."], cc.SHARED),
    ("Walmart", 50, ["Our largest customers, including Walmart, represented 50% of net sales."], cc.SHARED),
    ("Target", 20, ["Net sales to Walmart and Target accounted for 20% and 12% of net sales, respectively."], cc.UNTIED),
])
def test_a_share_that_is_not_this_customers_is_refused(name: str, pct: float, passages: list, why: str) -> None:
    assert cc.share_fault(name, pct, passages) == why
    assert cc.checked(name, pct, passages)[:2] == (True, None if why else pct)          # the name stands


@pytest.mark.parametrize("name,pct,passage", [
    ("Apple", 67, "During fiscal 2025, fiscal 2024, and fiscal 2023, Apple, through sales to multiple distributors and contract manufacturers, in the "
                  "aggregate accounted for 67 %, 69 %, and 66 % of our net revenue."),
    ("Walmart Stores, Inc", 26, "Net sales to the Company's largest customer, Walmart Stores, Inc. and its affiliates, were 26%, 27% and 25% of consolidated net sales."),
    ("Walmart Inc", 16, "Sales to Walmart Inc. and its affiliates represent approximately 16% of our total sales."),
    ("Walmart", 20, "One of our largest customers, Walmart, accounted for 20% of net sales."),
    ("Target", 12, "Net sales to Walmart and Target accounted for 20% and 12% of net sales, respectively."),
    ("Target", 14, "Our customers Walmart and Target each accounted for 14% of net sales."),
    ("McKesson", 22, "Approximately 22% of our net sales were to McKesson."),
    ("PACCAR Inc", 11, "Our largest customers were: Daimler AG | 18 % | 20 % | PACCAR Inc | 11 % | 13 % | Traton SE | 10 % | 11 % of net sales."),
    ("Daimler AG", 18, "Sales to Daimler AG, PACCAR Inc and Traton SE accounted for 18%, 11% and 10% of net sales, respectively, in 2025."),
    ("Traton SE", 10, "Sales to Daimler AG, PACCAR Inc and Traton SE accounted for 18%, 11% and 10% of net sales, respectively, in 2025."),
    ("Amazon.com, Inc.", 10.6, "One customer, Amazon.com, Inc. and its affiliates, represented approximately 10.6% of our consolidated revenues in 2025."),
    ("Walmart", 19.5, "Walmart, our largest customer, accounted for approximately 19.5% of our consolidated net sales in fiscal 2025 and 2024."),
    ("Cencora, Inc", 30, "McKesson Corporation | 34 % | 33 % | 35 % | Cencora, Inc. | 30 % | 29 % | 31 % | of total customers' gross revenues."),
    ("Boeing", 31, "Approximately 31%, 34% and 36% of our net sales in 2025, 2024 and 2023, respectively, were made to Boeing, our largest customer."),
    ("TSMC", 23, "In 2025, TSMC and Intel each accounted for more than 10% of our revenue, representing 23% and 12%, respectively."),
    ("PepsiCo", 14, "PepsiCo accounted for 14% of our net sales in 2025, and trade receivables from PepsiCo were 21% of total receivables."),
    ("AT&T", 19, "For 2025, T-Mobile represented 36% of our site rental revenues, AT&T 19% and Verizon 19%."),
    ("SCPPA", 17.8, "Our customer SCPPA accounted for 17.8% of our total revenues for the year ended December 31, 2025."),
    ("Texas AirSystems", 16.4, "One customer, Texas AirSystems, accounted for approximately 16.4% of our sales during 2025."),
    ("Volkswagen", 13, "Sales to the Company's largest customers were: Volkswagen | 13 % | 12 % and Ford | 12 % | 12 % of net sales."),
    ("SK hynix Inc", 19.2, "Customers over 10% of revenues: SK hynix Inc | 19.2 % | 14.1 % | Intel Corporation | 12.4 % | 20.0 %."),
])
def test_a_plain_share_is_kept(name: str, pct: float, passage: str) -> None:
    assert cc.checked(name, pct, [passage], "ALLISON TRANSMISSION HOLDINGS INC", date(2026, 2, 12)) == (True, float(pct), "")


def test_a_figure_from_well_before_the_report_is_another_year() -> None:
    p = ["In 2023, sales to Walmart accounted for 31% of net sales in 2023."]
    assert cc.share_fault("Walmart", 31, p, filed=date(2024, 2, 1)) == ""
    assert cc.share_fault("Walmart", 31, p, filed=date(2026, 2, 1)) == cc.OTHER_YEAR


@pytest.mark.parametrize("name,passages,company,why", [
    ("Mattel", MAT, "MATTEL INC /DE/", cc.SELF), ("Mattel", MAT, "", cc.SELF),
    ("Mississippi Power", ["The contracts with these wholesale customers represented 12.9% of Mississippi Power's total operating revenues in 2025."],
     "SOUTHERN CO", cc.SELF),
    ("Sensors", TEL, "TE Connectivity plc", cc.SEGMENT), ("Commercial transportation", TEL, "TE Connectivity plc", cc.SEGMENT),
    ("digital data networks", TEL, "", cc.SEGMENT), ("automation and connected living", TEL, "", cc.SEGMENT),
    ("NGLs and oil", ["We had two customers that accounted for 10% or more of natural gas, NGLs and oil sales."], "", cc.SEGMENT),
    ("Energy and Other", ["Energy and Other | 19 % of revenues from customers."], "", cc.SEGMENT),
    ("Competition Industrial Powertrain Solutions", ["9 Competition Industrial Powertrain Solutions and Automation & Motion Control Segments The principal "
     "markets are fragmented. There were no customers that accounted for more than 10% of net sales."], "", cc.SEGMENT),
    ("Dow Jones Energy", ["Professional information business revenues increased $85 million, or 9%, primarily due to increases in Dow Jones Risk & "
     "Compliance and Dow Jones Energy revenues, respectively, driven by price increases, new customers and product expansion."], "", cc.NO_CUSTOMER),
    ("Factiva", ["Energy revenues, respectively, driven by new customers, new products and price increases, partially offset by the impact of a "
     "customer dispute at Factiva."], "", cc.NO_CUSTOMER),
    ("BCA", ["The following tables present BCA, BDS and BGS revenues from contracts with customers; 4 % of assets were abroad."], "", cc.NO_CUSTOMER),
    ("KALYDECO", ["Sales of KALYDECO were 5% of revenues from customers."], "", cc.SEGMENT),
])
def test_segments_products_and_the_company_are_no_customers(name: str, passages: list, company: str, why: str) -> None:
    assert cc.name_fault(name, passages, company) == why
    assert cc.checked(name, 10.0, passages, company) == (False, None, why)


@pytest.mark.parametrize("name,passage", [
    ("Ferguson", WMS[0]), ("Core & Main", WMS[0]), ("Amazon", MAT[0]), ("Lowe’s Companies, Inc", FBIN[0]), ("WT", AMBA[0]),
    ("Chicony", "The customers representing 10% or more of revenue for the fiscal years ended January 31, 2024 and 2023 were WT and Chicony."),
    ("Intelligence", "46% were attributable to \"Intelligence and other federal government agencies\" and the remainder to customers."),
    ("agencies of the U.S. federal government", "The table sets forth the percentage of total revenues earned directly or indirectly from agencies of the "
     "U.S. federal government for each year: 31%."),
    ("SK hynix", "Our customers include SK hynix, at 19% of revenue."),
    ("Ford Motor Company", "Sales to Ford Motor Company were 12% of net sales."),
])
def test_real_customers_stand(name: str, passage: str) -> None:
    assert cc.name_fault(name, [passage], "FORTUNE BRANDS INNOVATIONS, INC.") == ""


def test_a_name_the_report_calls_a_segment_elsewhere_is_no_customer() -> None:
    p = ["Advanced Alloys & Solutions accounted for 48% of total sales to customers in 2025."]
    assert cc.name_fault("Advanced Alloys & Solutions", p, "ATI INC") == ""
    assert cc.name_fault("Advanced Alloys & Solutions", p, "ATI INC", "The Advanced Alloys & Solutions segment makes titanium.") == cc.SEGMENT


def test_an_empty_or_absent_name_does_not_fail() -> None:
    share: Optional[float] = cc.checked("Walmart", None, WMS)[1]
    assert share is None and cc.name_fault("", [""], "") and cc.share_fault("Walmart", 10, []) == cc.UNTIED


def _job_with(monkeypatch: pytest.MonkeyPatch, passages: list, answer: list) -> Any:
    monkeypatch.setattr(job.cl, "passages", lambda text: passages)
    monkeypatch.setattr(job, "record_figures", AsyncMock())
    j = job.CustomerLinksJob(MagicMock(execute=AsyncMock()), MagicMock())
    monkeypatch.setattr(j, "_get", AsyncMock(return_value="<p>x</p>"))
    monkeypatch.setattr(j, "_propose", AsyncMock())
    tickers = {"Walmart": "WMT", "Target": "TGT", "Ferguson": "FERG", "Mattel": "MAT"}
    monkeypatch.setattr(j, "_resolve", AsyncMock(side_effect=tickers.get))
    llm = MagicMock(infer=AsyncMock(return_value=job.cl.Customers(customers=answer)))
    n = asyncio.run(j._filing(MagicMock(), llm, "ABC", 1, "0001", "d.htm", date(2026, 2, 20), "ABC INC"))
    stored = [c.args[2:5] for c in j.db.execute.await_args_list]
    assert n == len(stored)
    return stored


def test_the_job_stores_the_name_without_a_shared_share(monkeypatch: pytest.MonkeyPatch) -> None:
    """Patterns: both resolve, and each was credited with the 42% of the two."""
    got = _job_with(monkeypatch, ["Walmart and Target accounted for 42% of net sales to customers in 2025."], [])
    assert got == [("Walmart", "WMT", None), ("Target", "TGT", None)]


def test_the_job_checks_what_the_model_read(monkeypatch: pytest.MonkeyPatch) -> None:
    got = _job_with(monkeypatch, [WMS[0].replace("customers, ", "customers: "), WMS[1]],
                    [{"name": "Ferguson", "pct": 25.8}, {"name": "Core & Main", "pct": 10}])
    assert got == [("Ferguson", "FERG", None), ("Core & Main", None, None)]


def test_a_stated_share_is_stored_before_a_bare_name(monkeypatch: pytest.MonkeyPatch) -> None:
    got = _job_with(monkeypatch, ["Walmart and Target accounted for 42% of net sales to customers in 2025.",
                                  "Walmart accounted for 30% of net sales in 2025."], [])
    assert got == [("Walmart", "WMT", 30.0), ("Target", "TGT", None)]


def test_the_review_list_judges_stored_rows() -> None:
    row = {"supplier": "MAT", "filed": date(2026, 2, 20), "accession": "a", "method": "model"}
    assert review.judge({**row, "customer_name": "Mattel", "pct": 42}, MAT, "MATTEL INC") == (review.NAME, cc.SELF)
    assert review.judge({**row, "customer_name": "Target", "pct": 42}, MAT, "MATTEL INC") == (review.SHARE, cc.SHARED)
    assert review.judge({**row, "customer_name": "Target", "pct": None}, MAT, "MATTEL INC") == (review.OK, "")
    assert review.judge({**row, "customer_name": "Kohl's", "pct": 12}, MAT, "MATTEL INC") == (review.UNSEEN, "")
    rows = [{"supplier": "A", "accession": "2"}, {"supplier": "B", "accession": "3"}, {"supplier": "A", "accession": "1"}]
    assert [[r["accession"] for r in g] for g in review.reports(rows, False, 0)] == [["2"], ["3"]]
    assert len(review.reports(rows, True, 0)) == 3 and len(review.reports(rows, True, 1)) == 1


def test_long_passages_are_checked_quickly() -> None:
    p = ("Sales to customers of Alpha Beta, Gamma Delta and Our Largest Customers, " * 9)[:600]
    t = time.perf_counter()
    cc.checked("Gamma Delta", 20, [p] * 8, "ABC INC")
    assert time.perf_counter() - t < 2
