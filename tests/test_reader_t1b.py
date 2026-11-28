"""The Reader's schema, the masking that keeps T1(b) from reading its own labels, the free keyword rule it must beat, and the scoring, on made-up filings
(27 Nov 2026)."""
from datetime import date

from shared.utils import checker as ck
from shared.utils import reader as rd

COVER = "UNITED STATES SECURITIES AND EXCHANGE COMMISSION FORM 8-K. Common Stock, par value $0.001. "
SIGN = " SIGNATURES Pursuant to the requirements of the Securities Exchange Act, the registrant has signed. Chief Executive Officer"


def _filing(heading, body):
    return COVER + heading + " " + body + SIGN


def test_the_reader_never_sees_the_item_numbers_or_the_tested_headings():
    headings = ["Item 3.01. Notice of Delisting or Failure to Satisfy a Continued Listing Rule or Standard; Transfer of Listing.",
                "ITEM 3.02 UNREGISTERED SALES OF EQUITY SECURITIES.",
                "Item 4.02 Non-Reliance on Previously Issued Financial Statements or a Related Audit Report or Completed Interim Review.",
                "Items 3.01. Notice of Delisting or Failure to Satisfy Continued Listing Requirements."]
    for heading in headings:
        out = rd.masked_body(_filing(heading, "On Monday the company held its annual meeting."))
        assert out == "On Monday the company held its annual meeting.", (heading, out)
    two = rd.masked_body(_filing("Item 3.02 Unregistered Sales of Equity Securities. Nothing more. Item 9.01 Financial Statements and Exhibits.", "x"))
    assert "3.02" not in two and "9.01" not in two and "Unregistered Sales" not in two


def test_the_body_starts_at_the_first_item_ends_before_the_signature_and_is_capped():
    text = _filing("Item 8.01 Other Events.", "word " * 3000)
    out = rd.masked_body(text)
    assert len(out) <= rd.MAX_BODY_CHARS and "COMMISSION" not in out and "Chief Executive" not in rd.body_of(text)
    assert rd.masked_body("A letter with no item number at all.") == "A letter with no item number at all."


def test_the_keyword_rule():
    assert rd.keyword_types("Nasdaq notified the company that it is not in compliance with the minimum bid price rule.") == {"delisting"}
    assert rd.keyword_types("The shares were issued in a private placement under Section 4(a)(2).") == {"equity_offering"}
    assert rd.keyword_types("The 2025 statements should no longer be relied upon.") == {"non_reliance"}
    assert rd.keyword_types("The lenders agreed to a private placement of the term loan.") == set()
    assert rd.keyword_types("The company appointed a new director. It owns many shares.") == set()


def test_a_fact_is_kept_only_when_its_quote_is_in_the_text_and_numbers_are_read_in_code():
    body = "On Monday the company sold 4 million shares of common stock for $12.5 million in a private placement."
    answer = rd.ReaderAnswer(events=[
        rd.ReaderEvent(quote=body, kind="equity_offering", direction="raised", numbers_as_written=["4 million", "$12.5 million", "none"]),
        rd.ReaderEvent(quote="The company will be delisted from the exchange next week.", kind="delisting")])
    out = rd.typed_facts(answer, ticker="ACME", cik="123", accession="a-1", published=date(2026, 11, 27), body=body)
    assert out["ungrounded"] == 1
    (fact,) = out["facts"]
    assert fact.values == [4e6, 12.5e6] and fact.direction is None and fact.fact_id == "a-1:0"
    assert ck.check(fact, ck.Source(cik="0123", text=body)).passed
    assert rd.ReaderEvent(quote="q", kind="guidance", direction="Up a bit").direction is None


def test_scoring_judges_only_types_with_enough_cases_in_a_large_enough_set():
    truth = {f"d{i}": {"delisting"} for i in range(40)}
    truth.update({f"n{i}": {"non_reliance"} for i in range(5)})
    truth.update({f"o{i}": set() for i in range(170)})
    predicted = {f"d{i}": {"delisting"} for i in range(36)}
    predicted["o0"] = {"delisting"}
    out = rd.score(truth, predicted)
    assert out["filings"] == 215 and out["without_any_type"] == 170
    d = out["types"]["delisting"]
    assert (d["precision"], d["recall"], d["passed"]) == (round(36 / 37, 4), 0.9, True)
    assert out["types"]["non_reliance"]["judged"] is False and out["types"]["non_reliance"]["passed"] is None
    predicted.update({f"o{i}": {"delisting"} for i in range(3)})
    assert rd.score(truth, predicted)["types"]["delisting"]["passed"] is False      # precision under 0.95
    assert rd.score({k: truth[k] for k in list(truth)[:100]}, predicted)["types"]["delisting"]["judged"] is False
    assert rd.true_types(["3.01", "9.01", "3.02"]) == {"delisting", "equity_offering"}
