"""The small faults left from the collector review of 26 December 2026."""
import asyncio
import importlib.util
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import AsyncMock

import pytest

from shared.utils import federal_register as fr
from shared.utils import public_accountability as pa
from shared.utils import public_consumer_corp as pcc
from shared.utils import public_subsidies_trade as pst
from shared.utils import public_wave7 as w7
from tests.collection_fakes import Resp, Session, load

COMPANY = next(iter(pcc.CFPB_COMPANY_TICKERS))
TODAY = datetime.now(timezone.utc).date()


def _doc(*slugs, title="Fisheries of the Northeastern United States; Atlantic Herring", kind="Rule"):
    return fr.parse_public_inspection({"results": [{"document_number": "2026-1", "title": title, "type": kind, "agencies": [{"slug": s} for s in slugs]}]})[0]


@pytest.mark.parametrize("slugs, category", [
    (("commerce-department", "national-oceanic-and-atmospheric-administration"), "other"),
    (("justice-department", "drug-enforcement-administration"), "other"),
    (("justice-department", "antitrust-division"), "antitrust_enforcement"),
    (("commerce-department", "industry-and-security-bureau"), "export_controls"),
    (("commerce-department",), "export_controls"),
])
def test_a_department_does_not_name_the_subject_of_its_bureaus_paper(slugs, category):
    assert _doc(*slugs).category == category


def test_the_label_changes_and_the_weight_does_not():
    noaa = _doc("commerce-department", "national-oceanic-and-atmospheric-administration")
    assert (noaa.materiality_score, noaa.is_material) == (0.85, True)
    assert _doc("commerce-department", "patent-and-trademark-office", title="Changes to the entity list").category == "export_controls"


@pytest.mark.parametrize("title, ticker", [
    ("Start-Ups for Veterans Act", None), ("A bill to follow ups on benefits", None), ("Amazon Rainforest Protection Act", None),
    ("Apple Growers Relief Act", None), ("Law Enforcement Intel Sharing Act", None), ("Justice Department Sues Apple for Monopolizing Markets", "AAPL"),
    ("UPS to Pay $4 Million to Settle", "UPS"), ("Amazon.com Agrees to Injunction", "AMZN"), ("boeing agrees to plead guilty", "BA"),
])
def test_a_title_names_a_company_only_in_the_companys_own_spelling(title, ticker):
    assert pa.match_company_in_prose(title) == ticker
    assert pst.parse_congress_bills({"bills": [{"number": "1", "type": "HR", "title": title}]})[0]["ticker"] == ticker
    rss = f"<rss><channel><item><title>{title}</title><link>https://x/1</link></item></channel></rss>"
    assert w7.parse_doj_antitrust_rss(rss)[0]["ticker"] == ticker


def test_a_register_of_names_still_matches_in_any_spelling():
    assert pa.match_company_ticker("APPLE INC") == "AAPL" and pa.match_company_ticker("ups supply chain") == "UPS"


def _hits(days):
    return [{"_source": {"company": COMPANY, "date_received": d.isoformat(), "product": "Card", "timely": "Yes"}} for d in days]


def test_quiet_days_count_for_a_small_firm_only_with_the_switch(monkeypatch):
    exp = load("services/collector-filings/public_corp_expansion.py", "corp_expansion_quiet_test")
    monkeypatch.setattr(exp.asyncio, "sleep", AsyncMock())
    monkeypatch.setattr(exp.pcc, "CFPB_COMPANY_TICKERS", {COMPANY: pcc.CFPB_COMPANY_TICKERS[COMPANY]})
    # one or two complaints every eighth day, then five in one day: against its complaint days alone that is no more than usual spread
    days = [TODAY - timedelta(days=10 + 8 * i) for i in range(9) for _ in range(1 + i % 2)] + [TODAY - timedelta(days=3)] * 5

    def z(value):
        monkeypatch.setenv("CFPB_ZERO_DAYS", value)
        db = AsyncMock()
        asyncio.run(exp.poll_cfpb_complaints(db, Session(lambda _u, _p: Resp(js={"hits": {"hits": _hits(days)}}))))
        rows = {r[0]: r for r in db.execute_many.await_args.args[1]}
        assert len(rows) == 10 and rows[TODAY - timedelta(days=3)][5] == 100.0
        return {d: r[6] for d, r in rows.items()}

    off, on = z(""), z("1")
    first = TODAY - timedelta(days=10 + 8 * 8)
    assert off[first] is None and on[first] is not None, "sixteen quiet days are a baseline; no complaint days are not"
    assert on[TODAY - timedelta(days=3)] == round((5 - 13 / 87) / 1.0, 3)


def test_the_measurement_compares_small_firms_and_leaves_large_ones_out():
    spec = importlib.util.spec_from_file_location("cfpb_effect", Path("scripts/cfpb_zero_days_effect.py"))
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    today = date(2026, 12, 26)
    row = {"ticker": "X", "company_name": COMPANY, "product": "Card", "timely_pct": 100.0, "velocity_z": None}
    rows = [{**row, "day": today - timedelta(days=5), "complaint_count": 6}]
    before, after, firms = m.compared(rows, today)
    assert (before, len(after), firms) == (set(), 1, 1)
    assert m.compared([{**rows[0], "complaint_count": 500}], today) == (set(), set(), 0)


@pytest.mark.parametrize("on, ordered", [("", 0), ("1", 3)])
def test_the_policy_score_reads_the_newest_rows_only_once_switched_on(monkeypatch, on, ordered):
    from services.api_gateway.routes.intel_hub import get_stock_signals
    monkeypatch.setenv("POLICY_NEWEST_ROWS", on)
    db = AsyncMock()
    db.query.return_value = []
    redis = AsyncMock()
    redis.get.return_value = None
    asyncio.run(get_stock_signals(f"ZZ{ordered}", db=db, redis=redis, _user={"role": "viewer"}))
    reads = [c.args[0] for c in db.query.call_args_list
             if any(t in c.args[0] for t in ("lobbying_shocks", "award_usd FROM material_federal_contracts", "SELECT is_material FROM federal_register"))]
    assert len(reads) == 3 and sum("ORDER BY" in q for q in reads) == ordered
