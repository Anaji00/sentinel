"""24 Dec 2026: a full 500-complaint page covers a large bank's newest few days, so its complaint velocity was blank or measured on a handful."""
import asyncio
from datetime import date, datetime, timedelta, timezone
from unittest.mock import AsyncMock

import pytest

from shared.utils import public_consumer_corp as pcc
from tests.collection_fakes import Resp, Session, load

exp = load("services/collector-filings/public_corp_expansion.py", "corp_expansion_cfpb_test")
COMPANY = next(iter(pcc.CFPB_COMPANY_TICKERS))
TODAY = datetime.now(timezone.utc).date()
SPIKE = TODAY - timedelta(days=3)


def _aggs(**counts):
    return {"aggregations": {"product": {"product": {"buckets": [{"key": k, "doc_count": v} for k, v in counts.items()]}}}}


def test_an_answer_without_aggregations_is_not_a_day_without_complaints():
    assert pcc.cfpb_product_counts(_aggs()) == {}
    assert pcc.cfpb_product_counts({"hits": {}}) is None


def test_quiet_days_are_in_the_baseline_and_one_complaint_is_not_a_spike():
    start = date(2026, 11, 1)
    daily = {start + timedelta(days=i): {} for i in range(20)}
    daily[start + timedelta(days=10)] = {"Rare": 1}
    daily[start + timedelta(days=19)] = {"Rare": 1, "Card": 40}
    rows = {(r["day"].day, r["product"]): r["velocity_z"] for r in pcc.cfpb_rows_from_counts(COMPANY, daily)}
    assert rows[(20, "Card")] == 40.0
    assert rows[(20, "Rare")] < 1.0


@pytest.fixture
def poll(monkeypatch):
    monkeypatch.setattr(exp.asyncio, "sleep", AsyncMock())
    monkeypatch.setattr(exp.pcc, "CFPB_COMPANY_TICKERS", {COMPANY: pcc.CFPB_COMPANY_TICKERS[COMPANY]})
    page = {"hits": {"hits": [{"_source": {"company": COMPANY, "date_received": (TODAY - timedelta(days=2 + i // 400)).isoformat(),
                                           "product": "Card", "timely": "Yes"}} for i in range(500)]}}

    def run(day_answer):
        db = AsyncMock()

        def answer(_url, params):
            return Resp(js=page) if params["size"] == "500" else day_answer(date.fromisoformat(params["date_received_min"]))
        asyncio.run(exp.poll_cfpb_complaints(db, Session(answer)))
        return {r[0]: r for r in db.execute_many.await_args.args[1]}
    return run


def test_a_large_bank_gets_a_full_series(poll):
    rows = poll(lambda day: Resp(js=_aggs(Card=400 if day == SPIKE else 100)))
    assert len(rows) == exp.CFPB_COUNT_DAYS
    assert rows[SPIKE][4] == 400 and rows[SPIKE][6] == 30.0
    assert rows[TODAY - timedelta(days=2)][5] == 100.0


def test_one_unanswered_day_keeps_the_page_rows(poll):
    rows = poll(lambda day: Resp(status=503) if day == SPIKE else Resp(js=_aggs(Card=100)))
    assert list(rows) == [TODAY - timedelta(days=2)]
