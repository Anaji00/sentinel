"""shared/utils/local_money.py: federal spending by county and Form D raises by state (Everyday reader features, F3)."""
from datetime import date

from shared.utils import local_money as lm

FUND_D = """<?xml version="1.0"?>
<edgarSubmission>
  <schemaVersion>X0708</schemaVersion>
  <submissionType>D</submissionType>
  <primaryIssuer>
    <cik>0002170001</cik>
    <entityName>Hill Country Growth Partners II, LP</entityName>
    <issuerAddress><street1>1 Main St</street1><city>AUSTIN</city><stateOrCountry>TX</stateOrCountry><zipCode>78701</zipCode></issuerAddress>
    <issuerPhoneNumber>512-555-0100</issuerPhoneNumber>
    <entityType>Limited Partnership</entityType>
    <yearOfInc><withinFiveYears>true</withinFiveYears><value>2025</value></yearOfInc>
  </primaryIssuer>
  <relatedPersonsList>
    <relatedPersonInfo>
      <relatedPersonName><firstName>Pat</firstName><lastName>Example</lastName></relatedPersonName>
      <relatedPersonAddress><street1>9 Private Rd</street1><city>Austin</city></relatedPersonAddress>
    </relatedPersonInfo>
  </relatedPersonsList>
  <offeringData>
    <industryGroup>
      <industryGroupType>Pooled Investment Fund</industryGroupType>
      <investmentFundInfo><investmentFundType>Private Equity Fund</investmentFundType><is40Act>false</is40Act></investmentFundInfo>
    </industryGroup>
    <issuerSize><revenueRange>Decline to Disclose</revenueRange></issuerSize>
    <federalExemptionsExclusions><item>06c</item><item>3C.7</item></federalExemptionsExclusions>
    <typeOfFiling><newOrAmendment><isAmendment>false</isAmendment></newOrAmendment><dateOfFirstSale><value>2026-11-30</value></dateOfFirstSale></typeOfFiling>
    <typesOfSecuritiesOffered><isPooledInvestmentFundType>true</isPooledInvestmentFundType><isEquityType>false</isEquityType></typesOfSecuritiesOffered>
    <minimumInvestmentAccepted>250000</minimumInvestmentAccepted>
    <offeringSalesAmounts><totalOfferingAmount>Indefinite</totalOfferingAmount><totalAmountSold>42,500,000</totalAmountSold></offeringSalesAmounts>
    <investors><hasNonAccreditedInvestors>false</hasNonAccreditedInvestors><totalNumberAlreadyInvested>31</totalNumberAlreadyInvested></investors>
  </offeringData>
</edgarSubmission>"""

COMPANY_D = FUND_D.replace(
    "<industryGroupType>Pooled Investment Fund</industryGroupType>\n      <investmentFundInfo><investmentFundType>Private Equity Fund</investmentFundType><is40Act>false</is40Act></investmentFundInfo>",
    "<industryGroupType>Other Health Care</industryGroupType>").replace(
    "<isPooledInvestmentFundType>true</isPooledInvestmentFundType>", "<isOtherType>true</isOtherType><descriptionOfOtherType>SAFE</descriptionOfOtherType>").replace(
    "<isAmendment>false</isAmendment>", "<isAmendment>true</isAmendment>").replace(
    "<totalOfferingAmount>Indefinite</totalOfferingAmount>", "<totalOfferingAmount>5000000</totalOfferingAmount>")


def test_codes():
    assert lm.state_code(" tx ") == "TX" and lm.state_code("XX") is None and lm.state_code(None) is None
    assert lm.county_fips("48453") == "48453"
    assert lm.county_fips("99001") is None and lm.county_fips("4845") is None and lm.county_fips("4845a") is None
    assert lm.STATE_BY_FIPS["06"] == "CA" and len(lm.STATES) == 52


def test_fiscal_year():
    assert lm.fiscal_year(date(2026, 12, 16)) == 2026
    assert lm.fiscal_year(date(2026, 9, 30)) == 2025
    assert lm.fiscal_year(date(2026, 10, 1)) == 2026
    assert lm.fiscal_window(2026) == {"start_date": "2025-10-01", "end_date": "2026-09-30"}


def test_county_rows_filters_state_and_orders_by_total():
    # Ordered by total since 17 Dec: per resident put Brewster County, TX (9,500 people, one $3.8bn border contract) first.
    payload = {"results": [
        {"shape_code": "48113", "display_name": "Dallas County", "aggregated_amount": 46.3e9, "population": 2613539, "per_capita": 17720.06},
        {"shape_code": "48453", "display_name": "Travis County", "aggregated_amount": 21.9e9, "population": 1290188, "per_capita": 16952.65},
        {"shape_code": "48999", "display_name": "No population", "aggregated_amount": 1e6, "population": None, "per_capita": None},
        {"shape_code": "06037", "display_name": "Los Angeles County", "aggregated_amount": 80e9, "population": 10e6, "per_capita": 8000},
        {"shape_code": "48201", "display_name": "Harris County", "aggregated_amount": 28.1e9, "population": 4731145},
        {"shape_code": "bad", "aggregated_amount": 5},
        {"shape_code": "48001", "aggregated_amount": None},
    ]}
    rows = lm.county_rows(payload, "TX")
    assert [r["fips"] for r in rows] == ["48113", "48201", "48453", "48999"]
    assert rows[1]["per_capita"] == round(28.1e9 / 4731145, 2)
    assert lm.rank_of(rows, "48453") == {"per_capita": 2, "total": 3, "of": 4}
    assert lm.rank_of(rows, "48201") == {"per_capita": 3, "total": 2, "of": 4}
    assert lm.rank_of(rows, "06037") is None


def test_county_change():
    assert lm.county_change(110.0, 100.0) == 10.0
    assert lm.county_change(110.0, 0.0) is None and lm.county_change(None, 5.0) is None


def test_agency_and_award_rows():
    ag = lm.agency_rows({"results": [{"name": "Department of Education", "code": "ED", "amount": 4.5e9},
                                     {"name": "Department of Homeland Security", "code": "DHS", "amount": 9.2e9}, {"name": "x"}]})
    assert [a["code"] for a in ag] == ["DHS", "ED"]
    aw = lm.award_rows({"results": [{"Award ID": "36C10A20F0309", "Recipient Name": "AT&T ENTERPRISES, LLC", "Award Amount": 1.6e9,
                                     "Awarding Agency": "Department of Veterans Affairs", "Description": "NETWORK", "Start Date": "2020-09-30",
                                     "generated_internal_id": "CONT_AWD_36C10A20F0309_3600_GS00Q17NSD3000_4732"},
                                    {"Award ID": "x", "Award Amount": 5, "generated_internal_id": "bad id/../"}]})
    assert aw[0]["recipient"] == "At&T Enterprises, Llc" and aw[0]["url"].endswith("CONT_AWD_36C10A20F0309_3600_GS00Q17NSD3000_4732")
    assert aw[1]["url"] is None and aw[1]["recipient"] == "Unknown Recipient"


def test_efts_hits():
    payload = {"hits": {"total": {"value": 190, "relation": "eq"}, "hits": [
        {"_id": "0002170397-26-000001:primary_doc.xml", "_source": {
            "ciks": ["0002170397"], "display_names": ["OpenMotion AI, Inc  (CIK 0002170397)"], "file_date": "2026-12-15",
            "biz_locations": ["Dripping Springs, TX"], "file_type": "D", "adsh": "0002170397-26-000001"}},
        {"_id": "0002170397-26-000001:primary_doc.xml", "_source": {"ciks": ["0002170397"], "adsh": "0002170397-26-000001"}},
        {"_id": "0001000000-26-000002:primary_doc.xml", "_source": {
            "ciks": ["0001000000"], "display_names": ["Old Fund LP  (CIK 0001000000)"], "biz_locations": ["IRVING, TX"],
            "file_type": "D/A", "adsh": "0001000000-26-000002"}},
        {"_id": "junk", "_source": {"ciks": []}},
    ]}}
    hits, total = lm.efts_hits(payload)
    assert total == 190 and len(hits) == 2
    assert hits[0] == {"accession": "0002170397-26-000001", "cik": "2170397", "name": "OpenMotion AI, Inc", "city": "Dripping Springs",
                       "state": "TX", "file_date": "2026-12-15", "amendment": False}
    assert hits[1]["amendment"] and hits[1]["city"] == "Irving"
    assert lm.form_d_doc_url("2170397", "0002170397-26-000001") == \
        "https://www.sec.gov/Archives/edgar/data/2170397/000217039726000001/primary_doc.xml"
    assert lm.form_d_index_url("2170397", "0002170397-26-000001").endswith("/0002170397-26-000001-index.htm")


def test_parse_form_d_fund_and_no_people():
    f = lm.parse_form_d(FUND_D)
    assert f is not None
    assert (f["name"], f["city"], f["state"], f["category"]) == ("Hill Country Growth Partners II, LP", "Austin", "TX", "private_equity")
    assert f["amount_sold"] == 42_500_000 and f["offering_amount"] is None and f["investors"] == 31
    assert f["exemptions"] == ["06c", "3C.7"] and f["securities"] == ["pooled investment fund"] and f["first_sale"] == "2026-11-30"
    flat = repr(f)
    assert "Pat" not in flat and "Private Rd" not in flat and "555" not in flat


def test_parse_form_d_company_amendment():
    f = lm.parse_form_d(COMPANY_D)
    assert f["category"] == "company" and f["amendment"] and f["offering_amount"] == 5_000_000
    assert f["securities"] == ["other", "SAFE"]


def test_parse_form_d_refuses_bad_documents():
    assert lm.parse_form_d("") is None
    assert lm.parse_form_d("<edgarSubmission><broken>") is None
    assert lm.parse_form_d("<other/>") is None
    assert lm.parse_form_d('<!DOCTYPE x [<!ENTITY a "aaaa">]><edgarSubmission>&a;</edgarSubmission>') is None
    assert lm.parse_form_d("<edgarSubmission>" + " " * lm.MAX_FORM_D_BYTES + "</edgarSubmission>") is None


def test_categorise():
    assert lm.categorise("Pooled Investment Fund", "Venture Capital Fund") == "venture"
    assert lm.categorise("Pooled Investment Fund", "Hedge Fund") == "hedge"
    assert lm.categorise("Pooled Investment Fund", "Other Investment Fund") == "other_fund"
    assert lm.categorise("Pooled Investment Fund", None) == "other_fund"
    assert lm.categorise("Commercial", None) == "real_estate"
    assert lm.categorise("Other Technology", None) == "company"


def test_summarise_raises_counts_amendments_but_not_their_dollars():
    rows = [{"city": "Austin", "category": "private_equity", "amount_sold": 40e6, "amendment": False},
            {"city": "Austin", "category": "company", "amount_sold": 1e6, "amendment": False},
            {"city": "Irving", "category": "company", "amount_sold": 9e6, "amendment": True},
            {"city": None, "category": None, "amount_sold": None, "amendment": False}]
    s = lm.summarise_raises(rows)
    assert s["by_city"][0] == {"city": "Austin", "count": 2, "amount_sold": 41e6}
    cats = {c["category"]: c for c in s["by_category"]}
    assert cats["company"]["count"] == 3 and cats["company"]["amount_sold"] == 1e6
    assert cats["private_equity"]["label"] == "Private equity fund"


def test_counties_due_largest_missing_first_capped():
    by_state = {"TX": [{"fips": "48201", "amount": 5e9}, {"fips": "48453", "amount": 9e9}, {"fips": "bad", "amount": 1e12}],
                "CA": [{"fips": "06037", "amount": 8e10}, {"fips": "06001", "amount": None}]}
    assert lm.counties_due(by_state, ["06037"], 2) == ["48453", "48201"]
    assert lm.counties_due(by_state, [], 10) == ["06037", "48453", "48201", "06001"]
    assert lm.counties_due(by_state, [], 0) == [] and lm.counties_due({}, [], 5) == []


def test_give_up_after_three_tries():
    assert [lm.give_up(n) for n in (1, 2, 3, 4)] == [False, False, True, True]



# Brewster County, TX, fiscal 2026 as USAspending reported it on 17 Dec: $6.59bn for about 9,500 people, 58% to one contractor.
BREWSTER_RECIPIENTS = {"results": [
    {"amount": 3817164000.0, "name": "FISHER SAND & GRAVEL CO", "recipient_id": "fa0b"},
    {"amount": 1720040000.0, "name": "SOUTHWEST VALLEY CONSTRUCTORS CO", "recipient_id": "5073"},
    {"amount": 960423540.0, "name": "BARNARD CONSTRUCTION COMPANY, INCORPORATED", "recipient_id": "cbd0"},
    {"amount": 59884946.64, "name": "MULTIPLE RECIPIENTS", "recipient_id": None},
    {"amount": None, "name": "NOBODY"}]}
BREWSTER_AWARDS = [{"award_id": "W9126G26C0001", "recipient": "Fisher Sand & Gravel Co", "amount": 4.1e9,
                    "agency": "Department of Homeland Security", "url": "https://www.usaspending.gov/award/CONT_AWD_X"},
                   {"award_id": "SMALL", "recipient": "Fisher Sand & Gravel Co.", "amount": 2e6, "agency": "Department of Defense", "url": None},
                   {"award_id": "OTHER", "recipient": "Southwest Valley Constructors Co", "amount": 1.9e9, "agency": "DHS", "url": None}]


def test_one_award_names_the_recipient_award_and_agency_when_it_has_over_half():
    recipients = lm.recipient_rows(BREWSTER_RECIPIENTS)
    assert [r["name"] for r in recipients][:1] == ["FISHER SAND & GRAVEL CO"] and len(recipients) == 3   # buckets and blanks dropped
    flag = lm.one_award(6592789345.09, recipients, BREWSTER_AWARDS)
    assert flag == {"recipient": "Fisher Sand & Gravel Co", "amount": 3817164000.0, "share_pct": 57.9, "award_id": "W9126G26C0001",
                    "agency": "Department of Homeland Security", "url": "https://www.usaspending.gov/award/CONT_AWD_X"}
    # Half or less is not flagged; an unknown total never is; no matching award still names the recipient.
    assert lm.one_award(2 * 3817164000.0, recipients, BREWSTER_AWARDS) is None
    assert lm.one_award(None, recipients, BREWSTER_AWARDS) is None and lm.one_award(0, recipients, []) is None
    assert lm.one_award(6.59e9, recipients, [])["award_id"] is None


TX_ROWS = [{"fips": "48453", "name": "Travis County", "amount": 21.9e9, "population": 1290188, "per_capita": 16974.0},
           {"fips": "48043", "name": "Brewster County", "amount": 6592789345.09, "population": 9546, "per_capita": 690633.7},
           {"fips": "48301", "name": "Loving County", "amount": 3e6, "population": 64, "per_capita": 46875.0},
           {"fips": "48999", "name": "No population", "amount": 1e6, "population": None, "per_capita": None}]


def test_a_one_off_award_never_puts_a_small_county_at_the_top():
    flag = lm.one_award(6592789345.09, lm.recipient_rows(BREWSTER_RECIPIENTS), BREWSTER_AWARDS)
    checked = {"48453": None, "48043": flag, "48999": None}           # Loving County's detail is not read yet
    total = lm.sort_counties(TX_ROWS, "total", checked)
    assert [c["fips"] for c in total] == ["48453", "48043", "48301", "48999"]
    assert total[1]["one_award"]["share_pct"] == 57.9 and total[0]["one_award"] is None and total[2]["checked"] is False
    head = lm.sort_counties(TX_ROWS, "per_resident", checked)
    # Without Fisher's $3.8bn Brewster is still $290k a head, but ranked on that, and named; Loving waits until it is checked.
    assert [c["fips"] for c in head] == ["48043", "48453", "48999", "48301"]
    assert head[0]["per_capita_without_one_award"] == round((6592789345.09 - 3817164000.0) / 9546, 2)
    assert head[0]["one_award"]["recipient"] == "Fisher Sand & Gravel Co"


def test_counties_due_takes_the_top_per_resident_counties_early_too():
    rows = {"TX": [{"fips": "48201", "amount": 28e9, "per_capita": 5900.0}, {"fips": "48113", "amount": 46e9, "per_capita": 17700.0},
                   {"fips": "48043", "amount": 6.6e9, "per_capita": 690633.7}, {"fips": "48453", "amount": 21.9e9, "per_capita": 16974.0}]}
    # Brewster is 4th by total but 1st per resident, so it is collected in the first pair.
    assert lm.counties_due(rows, [], 2) == ["48043", "48113"]
