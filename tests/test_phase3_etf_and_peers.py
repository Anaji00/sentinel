"""The two Phase 3 gaps closed on 30 Nov 2026: fund sizes and holdings from N-PORT, and a grounded model reading of 10-K peers."""
import asyncio
from datetime import date
from types import SimpleNamespace

import pytest

from services.agents import edgar_fundamentals_job as ej
from shared.utils import etf_flows as etf
from shared.utils import schema_peers as sp
from shared.utils import stock_features as sf

XML = """<edgarSubmission xmlns="http://www.sec.gov/edgar/nport"><formData><genInfo><seriesName>X</seriesName><seriesId>S1</seriesId>
<repPdDate>2026-06-30</repPdDate></genInfo><fundInfo><netAssets>1000.5</netAssets></fundInfo><invstOrSecs>
<invstOrSec><cusip>00724F101</cusip><pctVal>60.0</pctVal><payoffProfile>Long</payoffProfile><assetCat>EC</assetCat></invstOrSec>
<invstOrSec><cusip>007903107</cusip><pctVal>40.0</pctVal><payoffProfile>Long</payoffProfile><assetCat>EC</assetCat></invstOrSec>
<invstOrSec><cusip>500754106</cusip><pctVal>9.0</pctVal><payoffProfile>Short</payoffProfile><assetCat>EC</assetCat></invstOrSec>
<invstOrSec><cusip>912828XX1</cusip><pctVal>5.0</pctVal><payoffProfile>Long</payoffProfile><assetCat>DBT</assetCat></invstOrSec>
</invstOrSecs></formData></edgarSubmission>"""


def test_a_fund_report_gives_its_size_and_its_long_stock_weights():
    got = etf.parse_report(XML)
    assert (got.series_id, got.report_date, got.net_assets) == ("S1", date(2026, 6, 30), 1000.5)
    assert dict(got.holdings) == {"00724F101": 0.6, "007903107": pytest.approx(0.4)}
    assert etf.parse_report(XML.replace("<netAssets>1000.5</netAssets>", "")) is None
    atom = "<feed><entry><filing-date>2026-05-28</filing-date><accession-number>0001-26-000001</accession-number></entry>" \
           "<entry><accession-number>0001-26-000002</accession-number><filing-date>2026-08-28</filing-date></entry></feed>"
    assert etf.listed_reports(atom) == [(date(2026, 8, 28), "0001-26-000002"), (date(2026, 5, 28), "0001-26-000001")]
    table = {"fields": ["cik", "seriesId", "classId", "symbol"], "data": [[5, "S9", "C", "TQQQ"], [6, "S8", "C", "ZZZZ"]]}
    assert etf.series_ids(table) == {"TQQQ": (5, "S9")}


def _stored(filed, weights=None, assets=100.0, report=date(2026, 6, 30)):
    return etf.Stored(filed, report, assets, weights or {})


def test_a_report_counts_only_from_the_day_after_it_was_filed_and_not_when_stale():
    reports = [_stored(date(2026, 8, 28))]
    assert etf.known_report(reports, date(2026, 8, 28)) is None
    assert etf.known_report(reports, date(2026, 8, 29)) is not None
    assert etf.known_report(reports, date(2027, 3, 1)) is None


def test_leveraged_and_inverse_funds_push_the_same_way_and_reach_each_holding_by_weight():
    day = date(2026, 9, 1)
    reports = {"TQQQ": [_stored(date(2026, 8, 1), assets=10.0)], "SQQQ": [_stored(date(2026, 8, 1), assets=5.0)],
               "QQQ": [_stored(date(2026, 8, 1), {"AAA": 0.5, "BBB": 0.5})]}
    forced = etf.rebalance_by_underlying(day, reports, {"QQQ": 0.02})
    assert forced == {"QQQ": pytest.approx((10 * 3 * 2 + 5 * -3 * -4) * 0.02)}
    got = etf.stock_pressure(day, reports, forced, {"AAA": 12.0})
    assert got == {"AAA": pytest.approx(0.5 * forced["QQQ"] / 12.0)}           # no dollar volume, no figure for BBB
    assert etf.rebalance_by_underlying(day, reports, {}) == {}


def test_the_etf_gap_needs_enough_covered_weight_and_is_shared_to_holdings():
    day = date(2026, 9, 1)
    reports = {"XLK": [_stored(date(2026, 8, 1), {"AAA": 0.7, "BBB": 0.3})], "XLF": [_stored(date(2026, 8, 1), {"AAA": 0.1, "CCC": 0.9})]}
    gaps = etf.nav_gaps(day, reports, {"XLK": 0.05, "XLF": 0.0, "AAA": 0.02})
    assert gaps == {"XLK": pytest.approx(0.03)}                                 # XLF's priced weight is only 10%
    assert etf.stock_nav_gaps(day, reports, gaps) == {"AAA": pytest.approx(0.03), "BBB": pytest.approx(0.03)}
    assert set(etf.HOLDING_ETFS) >= {u for u, _ in etf.LEVERAGED.values()}      # every underlying has holdings
    assert {"lev_rebalance_pressure", "etf_nav_gap_5", "etf_lead_lag_days"} <= set(sf.TRIAL_REGISTRY)


PASSAGE = ("We compete with Intel Corporation and Qualcomm in processors. We rely on Taiwan Semiconductor Manufacturing as a sole-source "
           "supplier of our wafers. Our technology uses machine learning to schedule fabrication of integrated circuits.")


def _claims(**kw):
    return sp.PeerFields(**kw)


def test_the_models_reading_is_kept_only_where_the_filing_says_it():
    got = sp.grounded_fields(_claims(
        competitors=["Intel Corporation", "Qualcomm", "NVIDIA", "Qual"], suppliers=["Taiwan Semiconductor Manufacturing"],
        customers=["Apple"], technologies=[
            {"key": "artificial_intelligence", "quote": "uses machine learning to schedule"},
            {"key": "semiconductors", "quote": "a quotation the filing never had"},
            {"key": "warp_drive", "quote": "fabrication of integrated circuits"}]), PASSAGE)
    assert got == {"competitor": ["Intel Corporation", "Qualcomm"], "supplier": ["Taiwan Semiconductor Manufacturing"], "customer": [],
                   "technology": ["artificial_intelligence"]}
    assert "compete" in sp.model_passages(PASSAGE + " The weather was fine on the day the report was signed by the board.")
    assert "weather" not in sp.model_passages(PASSAGE + " The weather was fine on the day the report was signed by the board.")
    assert len(sp.model_passages(" ".join([PASSAGE] * 200))) <= sp.MODEL_PASSAGE_CHARS


class _Redis:
    def __init__(self):
        self.sets, self.kv, self.hashes = {}, {}, {}

    async def sadd(self, key, value):
        self.sets.setdefault(key, set()).add(value)

    async def sismember(self, key, value):
        return value in self.sets.get(key, set())

    async def get(self, key):
        return self.kv.get(key)

    async def incr(self, key):
        self.kv[key] = int(self.kv.get(key) or 0) + 1

    async def expire(self, key, ttl):
        return True

    async def hincrby(self, key, field, n):
        h = self.hashes.setdefault(key, {})
        h[field] = h.get(field, 0) + n
        return h[field]


class _Db:
    def __init__(self):
        self.rows = []

    async def execute_many(self, sql, rows):
        self.rows.extend(rows)


def _job(monkeypatch, infer, room=True):
    async def capacity(raw, model, tokens=0, reserve=0.0, site=""):
        assert reserve == ej.HOSTED_RESERVE and site == "edgar_fundamentals_job"      # its backup is open to named jobs only
        return room

    async def resolve(raw, name):
        return {"Intel Corporation": "INTC", "Qualcomm": "QCOM", "Taiwan Semiconductor Manufacturing": "TSM"}.get(name)

    monkeypatch.setattr(ej, "has_capacity", capacity)
    monkeypatch.setattr(ej, "resolve_company", resolve)
    job = ej.EdgarFundamentalsJob(_Db(), _Redis())
    job.llm = SimpleNamespace(infer=infer)
    return job


def test_a_model_reading_is_made_once_marked_as_the_models_and_capped(monkeypatch):
    calls = []

    async def infer(system, text, **kw):
        calls.append(kw["schema"])
        return sp.PeerFields(competitors=["Intel Corporation", "Made Up Co"], suppliers=["Taiwan Semiconductor Manufacturing"])

    job = _job(monkeypatch, infer)
    out = {"fields": 0, "model_filings": 0}
    assert asyncio.run(job._model_read("AMD", "acc", date(2026, 2, 1), PASSAGE, out)) is True
    assert calls == [sp.PeerFields] and sorted((r[1], r[2], r[5]) for r in job.db.rows) == [("competitor", "INTC", "model"), ("supplier", "TSM", "model")]
    assert "acc" in job.raw.sets[ej.LLM_DONE_KEY] and out["model_filings"] == 1
    job._llm_calls = [ej.time.time()] * ej.MAX_LLM_PER_HOUR
    assert asyncio.run(job._model_read("AMD", "acc2", date(2026, 2, 1), PASSAGE, out)) is False and len(calls) == 1
    job._llm_calls = []
    job.raw.kv[ej.LLM_DAY_KEY.format(day=ej.datetime.now(ej.timezone.utc).date().isoformat())] = ej.MAX_LLM_PER_DAY
    assert asyncio.run(job._model_room()) is False


def test_without_hosted_room_no_call_is_made_and_a_failing_filing_is_parked(monkeypatch):
    async def never(*a, **k):
        raise AssertionError("must not be called")

    job = _job(monkeypatch, never, room=False)
    assert asyncio.run(job._model_read("AMD", "a", date(2026, 2, 1), PASSAGE, {"fields": 0, "model_filings": 0})) is False

    async def broken(*a, **k):
        raise TimeoutError("busy")

    job = _job(monkeypatch, broken)
    results = [asyncio.run(job._model_read("AMD", "b", date(2026, 2, 1), PASSAGE, {"fields": 0, "model_filings": 0})) for _ in range(3)]
    assert results == [False, False, True] and "b" in job.raw.sets[ej.LLM_DONE_KEY] and job.db.rows == []
