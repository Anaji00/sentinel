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
    keep, share, _ = cc.checked(name, pct, passages)
    assert keep and (share == pct if not why else share != pct)                         # the name stands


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


ROKU = "Amazon, Best Buy, Walmart, and Target collectively accounted for 81% of our Devices revenue for the year ended December 31, 2025."


@pytest.mark.parametrize("name,pct,own,year,passage", [
    ("Walmart Inc", 23, 23, 2026, "In each of the years ended December 31, 2025, 2024 and 2023, net sales to our largest customer, Walmart Inc. and its "
     "affiliates (“Walmart”), were approximately 23% of our consolidated net sales."),
    ("Ingram Micro Inc", 14, 14, 2026, "In fiscal years 2026, 2025 and 2024, Ingram Micro Inc. and its affiliated entities together accounted for 14% , 14% and "
     "13% of our gross sales, respectively."),
    ("TD Synnex", 12, 12, 2026, "TD Synnex and its affiliated entities together accounted for 12% , 12%, and 14% of our gross sales in fiscal years 2026, 2025, "
     "and 2024, respectively."),
    ("Lam Research Corporation", 26, 11, 2025, "During the year ended December 31, 2024, Applied Materials, Inc. and Lam Research Corporation accounted for 26% "
     "and 11%, respectively, of our total revenue."),
    ("Qualcomm", 29.8, 11.1, 2026, "Direct sales to Apple and Qualcomm accounted for 29.8% and 11.1% of our net sales, respectively, for the year ended December 31, 2025."),
    ("Walmart", 10, 13, 2026, "Our largest customers, Target, Walmart, Amazon and Sephora, accounted for 18%, 13%, 11% and 10%, respectively, of our net sales in "
     "the fiscal year ended March 31, 2026."),
    ("Ingram Micro, Inc", 11, 10, 2026, "Major Customers Two customers, TD Synnex Corp and Ingram Micro, Inc., accounted for 11 % and 10% of our net revenue for "
     "fiscal year 2026, respectively."),
    ("TD Synnex Corporation", 21, 24, 2025, "Sales to customers Arrow Electronics, Inc. and TD Synnex Corporation accounted for 21% and 24% of our net revenues, "
     "respectively, in fiscal 2025."),
    ("McKesson", 18.5, 17.5, 2026, "For the year ended December 31, 2025, sales to the Company ’ s three largest product distributors, ASD Specialty Healthcare "
     "(Cencora), McKesson and Shanghai Pharmaceutical represented approximately 18.5 %, 17.5 % and 10.1 % of product revenue, respectively, and collectively, "
     "represented approximately 46% of product revenue."),
    ("Shell", 10, 13, 2026, "For the years ended December 31, 2025 and December 31, 2024 only one customer, Shell plc (“Shell”), accounted for 10% or more of our "
     "revenues (approximately 13% and 13%, respectively)."),
    ("Albertsons Companies, Inc", 3.8, None, 2026, "At December 31, 2025, the Company’s five largest tenants were The TJX Companies, Ross Stores, Burlington Stores, "
     "Inc., Amazon/Whole Foods Market, and Albertsons Companies, Inc., which represented 3.8%, 1.9%, 1.8%, 1.8% and 1.7%, respectively, of the Company’s "
     "annualized base rental revenues."),
    ("Energy Transfer Crude Marketing", 14, None, 2024, "For the 2021 Successor Period, sales to Valero Energy Corporation and Energy Transfer Crude Marketing "
     "accounted for approximately 14% and 11%, respectively, of total revenues (before the effects of hedging)."),
    ("Shell Energy North America", 17, 10, 2024, "For the 2023 Successor Period, sales to Valero Energy Corporation and Shell Energy North America accounted for "
     "approximately 17% and 10%, respectively, of total revenues (before the effects of hedging)."),
    ("Oracle", 12.4, None, 2026, "In 2025, 2024 and 2023 , Microsoft accounted for 28.8%, 43.7% and 46.6% of our revenue, respectively, and in 2024, Oracle accounted "
     "for 12.4% of our revenue."),
    ("Aumovio", 17, None, 2026, "Combined sales to Aumovio and Continental AG during 2025 represented 17% of MT's revenue, and approximately 6% of ITT's total revenue."),
    ("Equifax", 60, None, 2026, "During fiscal 2026, 2025 and 2024, revenues generated from our agreements with Experian, TransUnion and Equifax collectively accounted "
     "for 60%, 51% and 45% of our total revenues, respectively."),
    ("Medtronic", 10, None, 2026, "During 2025, three of our customers, Abbott Laboratories, Boston Scientific and Medtronic were each in excess of 10% of total sales "
     "and collectively accounted for 49% of our total sales."),
    ("Walmart", 10, None, 2026, "Our largest retailers include Amazon, Costco and Walmart, each of which accounted for more than 10% of our net sales, and together "
     "made up 45.7% of our net sales for the year ended December 31, 2025."),
    ("Home Depot, Inc", 10, None, 2025, "Sales to The Home Depot, Inc. represented less than 10% of our consolidated net sales for fiscal 2025, 2024, and 2023, and 24%, "
     "23% and 23% of our Consumer segment net sales for fiscal 2025, 2024 and 2023."),
    ("Shell", 10, None, 2026, "For the years ended December 31, 2024 and 2023, we had one customer, Shell, together with certain of its affiliates, that accounted for "
     "10% or more of our total annual revenues at approximately 11% and 12%, respectively."),
    ("TD Synnex Corporation", 33, 33, 2025, "Revenue through our largest distributor, TD Synnex Corporation and its global affiliates (collectively, “TD Synnex”), "
     "accounted for 33%, 39%, and 37% of our net revenue for the fiscal years ended January 31, 2025, 2024 and 2023."),
    ("Walmart Inc", 15.6, 15.6, 2026, "Major Customers: Sales to Walmart Inc. and its subsidiaries (Walmart) represented 15.6 % or $ 2.0 billion, 15.6 % or $ 2.0 "
     "billion, and 15.5 % or $ 2.0 billion of the Company’s consolidated gross sales."),
    ("Enbridge, Inc", 16, None, 2024, "For the year ended December 31, 2021, revenue for Enbridge, Inc. represented 16 % of the Company’s total consolidated revenue."),
    ("McKesson Corporation", 46, None, 2024, "Product sales of VIVITROL during the year ended December 31, 2023 to Cardinal Health, McKesson Corporation and "
     "AmerisourceBergen Corporation represented approximately 27%, 23% and 16%, respectively, of total VIVITROL gross sales."),
    ("PACCAR Inc", 18, 11, 2024, "Our top three customers, Daimler AG, Traton SE and PACCAR Inc., accounted for approximately 18%, 11% and 11%, respectively, of our "
     "net sales during 2023."),
    ("Ulta Beauty", 25, 16, 2024, "Our largest three customers, Target, Walmart and Ulta Beauty, accounted for 25%, 17% and 16%, respectively, of our net sales in "
     "the fiscal year ended March 31, 2024."),
    ("Shell", 10, 12, 2024, "For the years ended December 31, 2023, 2022 and 2021, we had one customer, Shell, together with certain of its affiliates, that accounted "
     "for 10% or more of our total annual revenues at approximately 12%, 15% and 13%, respectively."),
    ("Target", 81, None, 2026, ROKU), ("Walmart", 81, None, 2026, ROKU),
    ("Ulta Beauty", 10, None, 2026, "Ulta Beauty | * | 12 | % | 16 | %. * Customer comprised less than 10% of net sales at the period ended."),
    ("SK Hynix Inc", 10, None, 2024, "SK Hynix Inc. | | ^ | | * | | ^. * The customer accounted for 10% or more of total revenue during the period. ^ The customer "
     "accounted for less than 10% of total revenue during the period."),
    ("Cardinal Health, Inc", 10, None, 2026, "Cardinal Health, Inc. | * | * | 5 | %. 15 Table of Contents * Net sales represented less than 10% of consolidated net "
     "sales during the period."),
])
def test_the_stored_rows_read_by_hand(name: str, pct: float, own: Optional[float], year: int, passage: str) -> None:
    """The 59 stored rows refused on NAJITOP, 1 Jan 2027: three good shares and three customers in starred tables were refused too, and eight
    rows held the first customer's figure while the sentence gave this one's."""
    assert cc.checked(name, pct, [passage], "ACME CORP", date(year, 12, 1) if year == 2026 and "2026" in passage else date(year, 2, 20))[:2] == (True, own)


@pytest.mark.parametrize("name,passage", [
    ("Coca-Cola Company", "In 2025, we and The Coca-Cola Company represented approximately 16% and 20%, respectively, of the U.S. liquid refreshment beverage "
     "category by estimated retail sales in measured channels."),
    ("Greif", "As of and for the year ended December 31, 2025, Greif accounted for approximately 18% of the Company’s consolidated total assets and approximately "
     "4% of the Company’s consolidated net sales."),
    ("HP Inc", "HP Inc. | 10 | % | N/A ( 1 ) | N/A ( 1 ). __________________ (1) Revenue generated from products purchased from this vendor was less than 10% of "
     "consolidated revenue during the period."),
    ("Cisco Systems", "During 2023, sales of Microsoft and Cisco Systems products accounted for approximately 17% and 10% of our consolidated net sales."),
    ("HP Inc", "Sales of product from our top five manufacturers/publishers as a group (Microsoft, Cisco Systems, Dell, Lenovo, and HP Inc.) accounted for "
     "approximately 51% of our consolidated net sales during 2023."),
    ("Microsoft", "During 2025, sales of Microsoft products accounted for approximately 17% of our consolidated net sales."),
])
def test_rivals_suppliers_and_bought_businesses_are_no_customers(name: str, passage: str) -> None:
    assert not cc.checked(name, 16, [passage])[0]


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
