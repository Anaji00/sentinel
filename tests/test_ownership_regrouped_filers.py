"""A tracked institution whose 13F became a notice is read from the managers the notice names.

Live on 26 December 2026 the pages showed Vanguard's December 2025 stakes beside everyone else's September 2026 ones. Vanguard Group has filed
only 13F-NT notices since the March 2026 quarter, naming ten Vanguard managers; Pershing Square Capital Management since the June one.
"""
import asyncio
import json
from types import SimpleNamespace
from typing import Any, Dict, List, Optional, Tuple

import pytest

from shared.utils import ownership as own
from tests.test_ownership_graph import _job, _Pipe

VG, VCM, VPM, ADV = "0000102909", "0002100119", "0002100121", "0000947529"
Q3, Q2 = "2026-09-30", "2026-06-30"
NVDA, MU = "67066G104", "595112103"


def _cover(managers: Tuple[str, ...] = (), amendment: str = "") -> bytes:
    named = "".join(f"<otherManager><cik>{c}</cik><name>M</name></otherManager>" for c in managers)
    kind = f"<amendmentInfo><amendmentType>{amendment}</amendmentType></amendmentInfo>" if amendment else ""
    return (f'<edgarSubmission xmlns="http://www.sec.gov/edgar/thirteenffiler"><formData><coverPage>{kind}'
            f"<otherManagersInfo>{named}</otherManagersInfo></coverPage><summaryPage><otherManagers2Info><otherManager2><otherManager>"
            f"<cik>0000000009</cik></otherManager></otherManager2></otherManagers2Info></summaryPage></formData></edgarSubmission>").encode()


def _table(rows: Dict[str, int]) -> bytes:
    return ("<informationTable>" + "".join(
        f"<infoTable><nameOfIssuer>X</nameOfIssuer><cusip>{c}</cusip><value>{n * 100}</value><shrsOrPrnAmt><sshPrnamt>{n}</sshPrnamt>"
        "<sshPrnamtType>SH</sshPrnamtType></shrsOrPrnAmt></infoTable>" for c, n in rows.items()) + "</informationTable>").encode()


class _Sec:
    """EDGAR in memory: filings per CIK, newest first, as (form, accession, period, cover, table)."""

    def __init__(self, filings: Dict[str, List[Tuple[str, str, str, bytes, Optional[bytes]]]]) -> None:
        self.filings, self.urls = filings, []

    def get(self, url: str, **_: Any) -> "_Reply":
        self.urls.append(url)
        if "submissions" in url:
            got = self.filings.get(url.split("CIK")[1][:10], [])
            return _Reply({"filings": {"recent": {
                "form": [f[0] for f in got] + ["SCHEDULE 13G"], "accessionNumber": [f[1] for f in got] + ["g"],
                "reportDate": [f[2] for f in got] + [""], "filingDate": ["2026-11-13" for _ in got] + ["2026-12-01"]}}})
        accession, name = url.split("/")[-2:]
        filing = next(f for listed in self.filings.values() for f in listed if f[1] == accession)
        if name == "index.json":
            items = [{"name": "primary_doc.xml", "size": "1"}] + ([{"name": "table.xml", "size": "9"}] if filing[4] else [])
            return _Reply({"directory": {"item": items}})
        return _Reply(filing[3] if name == "primary_doc.xml" else filing[4])


class _Reply:
    status = 200

    def __init__(self, body: Any) -> None:
        self.body = body
        self.content = SimpleNamespace(iter_chunked=self._chunks)

    async def _chunks(self, _: int):
        yield self.body

    async def __aenter__(self) -> "_Reply":
        return self

    async def __aexit__(self, *_: Any) -> bool:
        return False

    def raise_for_status(self) -> None:
        return None

    async def json(self) -> Any:
        return self.body

    async def read(self) -> bytes:
        return self.body


class _Redis:
    def __init__(self) -> None:
        self.kv: Dict[str, str] = {}
        self.hashes: Dict[str, Dict[str, str]] = {}

    async def get(self, key: str) -> Optional[str]:
        return self.kv.get(key)

    async def set(self, key: str, value: str, **_: Any) -> None:
        self.kv[key] = value

    async def hget(self, key: str, field: str) -> Optional[str]:
        return self.hashes.get(key, {}).get(field)

    async def hset(self, key: str, field: str, value: str) -> None:
        self.hashes.setdefault(key, {})[field] = value

    async def expire(self, key: str, _: int) -> None:
        return None

    async def hgetall(self, key: str) -> Dict[bytes, str]:
        return {k.encode(): v for k, v in self.hashes.get(key, {}).items()}

    def pipeline(self, transaction: bool = False) -> _Pipe:
        return _Pipe(self.hashes)


def _raw() -> _Redis:
    """Redis as NAJITOP has it: Vanguard's December filing, and companies' share counts."""
    raw = _Redis()
    for cusip, ticker in ((NVDA, "NVDA"), (MU, "MU")):
        raw.hashes.setdefault("sentinel:cusip:ticker", {})[cusip] = ticker
        raw.kv[f"sentinel:shares_out:{ticker}"], raw.kv[f"sentinel:mcap_usd:{ticker}"] = "1000", "100000"
    raw.kv[own.FILER_KEY.format(filer_id="VANGUARD")] = json.dumps({
        "name": "Vanguard Group", "period": "2025-12-31", "holdings": [{"ticker": "NVDA", "pct_outstanding": 7.0}, {"ticker": "OLD", "pct_outstanding": 3.0}]})
    for ticker in ("NVDA", "OLD"):
        raw.hashes[own.HOLDERS_KEY.format(ticker=ticker)] = {
            "VANGUARD": json.dumps({"filer": "Vanguard Group", "pct_outstanding": 7.0, "period": "2025-12-31"}),
            "BLACKROCK": json.dumps({"filer": "BlackRock, Inc.", "pct_outstanding": 8.0, "period": Q3})}
    return raw


def _filings() -> Dict[str, List[Tuple[str, str, str, bytes, Optional[bytes]]]]:
    return {
        VG: [("13F-NT", "n3", Q3, _cover((VCM, VPM, ADV)), None), ("13F-HR", "h0", "2025-12-31", _cover(), _table({NVDA: 70}))],
        VCM: [("13F-HR", "a3", Q3, _cover(), _table({NVDA: 60, MU: 40})), ("13F-HR", "a2", Q2, _cover(), _table({NVDA: 999}))],
        VPM: [("13F-HR", "b3", Q3, _cover(), _table({NVDA: 30}))],
        ADV: [("13F-NT", "c3", Q3, _cover((VCM,)), None)],
    }


@pytest.fixture
def job(monkeypatch: pytest.MonkeyPatch) -> Any:
    mod = _job()
    monkeypatch.setattr(mod, "SEC_PAUSE_SEC", 0)

    async def no_wait() -> None:
        return None

    monkeypatch.setattr(mod, "sec_slot", no_wait)
    return mod


def _refresh(job: Any, raw: _Redis, sec: _Sec, cik: str = VG) -> int:
    async def go() -> int:
        n = await job.refresh_regrouped(None, sec, raw, cik, lambda *_: None, {"NVDA", "MU"}, {})
        await job.write_regrouped_index(raw, own.OWNERSHIP_FILERS[cik].filer_id)
        return n
    return asyncio.run(go())


def test_a_notice_is_read_from_the_managers_it_names(job: Any) -> None:
    raw = _raw()
    assert _refresh(job, raw, _Sec(_filings())) == 2
    page = asyncio.run(own.current_holders(raw, "nvda"))
    assert page["VANGUARD"]["shares"] == 90 and page["VANGUARD"]["pct_outstanding"] == 9.0 and page["VANGUARD"]["period"] == Q3
    assert page["VANGUARD"]["filer"] == "Vanguard Group" and page["BLACKROCK"]["pct_outstanding"] == 8.0
    assert asyncio.run(own.current_filer(raw, "VANGUARD"))["period"] == Q3
    assert asyncio.run(own.regrouped_managers(raw)) == {"VANGUARD": {"name": "Vanguard Group", "ciks": [VCM, VPM]}}


def test_a_stock_the_managers_no_longer_hold_leaves_the_page(job: Any) -> None:
    raw = _raw()
    _refresh(job, raw, _Sec(_filings()))
    assert set(asyncio.run(own.current_holders(raw, "OLD"))) == {"BLACKROCK"}


def test_the_same_reports_are_not_downloaded_twice(job: Any) -> None:
    raw = _raw()
    _refresh(job, raw, _Sec(_filings()))
    sec = _Sec(_filings())
    assert _refresh(job, raw, sec) == 0 and not any("table.xml" in u for u in sec.urls)


def test_nothing_is_stored_until_every_named_manager_has_reported(job: Any) -> None:
    filings = _filings()
    filings[VPM] = [("13F-HR", "b2", Q2, _cover(), _table({NVDA: 30}))]
    raw = _raw()
    assert _refresh(job, raw, _Sec(filings)) == 0
    assert asyncio.run(own.current_holders(raw, "NVDA"))["VANGUARD"]["period"] == "2025-12-31"


def test_a_manager_tracked_under_its_own_name_is_not_added_again(job: Any) -> None:
    filings = _filings()
    blackrock = "0002012383"
    filings[VG][0] = ("13F-NT", "n3", Q3, _cover((VCM, VPM, blackrock)), None)
    filings[blackrock] = [("13F-HR", "x3", Q3, _cover(), _table({NVDA: 80}))]
    raw = _raw()
    _refresh(job, raw, _Sec(filings))
    assert asyncio.run(own.current_holders(raw, "NVDA"))["VANGUARD"]["shares"] == 90


def test_amendments_replace_or_add_as_their_cover_says(job: Any) -> None:
    """Vanguard Capital Management amended March 2026 twice: values restated, then 80 lines it had left out."""
    filings = _filings()
    filings[VCM][:1] = [("13F-HR/A", "a3n", Q3, _cover((), "NEW HOLDINGS"), _table({MU: 5})),
                        ("13F-HR/A", "a3r", Q3, _cover((), "RESTATEMENT"), _table({NVDA: 61})),
                        ("13F-HR", "a3", Q3, _cover(), _table({NVDA: 60, MU: 40}))]
    raw = _raw()
    _refresh(job, raw, _Sec(filings))
    assert asyncio.run(own.current_holders(raw, "NVDA"))["VANGUARD"]["shares"] == 91
    assert asyncio.run(own.current_holders(raw, "MU"))["VANGUARD"]["shares"] == 5


def test_a_filer_with_its_own_report_is_left_to_the_usual_path(job: Any) -> None:
    raw, filings = _raw(), _filings()
    filings[VG].insert(0, ("13F-HR", "h4", "2026-12-31", _cover((VCM,)), _table({NVDA: 70})))
    assert _refresh(job, raw, _Sec(filings)) == 0
    own_record, regrouped = {"VANGUARD": {"period": "2026-12-31"}}, {"VANGUARD": {"period": Q3, "gone": True}}
    assert own.newer_records(own_record, regrouped) == own_record


def _share(job: Any, raw: _Redis, sec: _Sec, graph: Any, cik: str) -> bool:
    return asyncio.run(job.share_regrouped(None, sec, raw, graph, cik, lambda *_: None, {"NVDA", "MU"}, {}))


def test_the_graph_and_the_prompt_get_the_managers_figures_once(job: Any) -> None:
    """Until the late-December agent read these were for pages only; the graph and the scenario prompt now follow."""
    links = []

    async def link(filer: str, relation: str, ticker: str, properties: Dict[str, Any], **_: Any) -> None:
        links.append((filer, relation, ticker, properties["shares"], properties["period"]))

    raw, sec, graph = _raw(), _Sec(_filings()), SimpleNamespace(link_entities=link)
    _refresh(job, raw, sec)
    assert _share(job, raw, sec, graph, VG) and not _share(job, raw, sec, graph, VG)
    assert sorted(links) == [("VANGUARD", "HOLDS_STAKE_IN", "MU", 40.0, Q3), ("VANGUARD", "HOLDS_STAKE_IN", "NVDA", 90.0, Q3)]
    assert not any("changes" in k for k in raw.hashes)      # an index manager's moves count toward no flow, so its last quarter is not fetched
    from services.reasoning import context_builder
    assert context_builder.current_holders is own.current_holders


def test_pershing_square_is_compared_with_the_quarter_before_not_its_last_own_report(job: Any) -> None:
    psc, psi = "0001336528", "0002026053"
    sec = _Sec({psc: [("13F-NT", "p3", Q3, _cover((psi,)), None), ("13F-NT", "p2", Q2, _cover((psi,)), None),
                      ("13F-HR", "p1", "2026-03-31", _cover(), _table({NVDA: 1}))],
                psi: [("13F-HR", "s3", Q3, _cover(), _table({NVDA: 60, MU: 10})), ("13F-HR/A", "s2a", Q2, _cover((), "NEW HOLDINGS"), _table({MU: 10})),
                      ("13F-HR", "s2", Q2, _cover(), _table({NVDA: 40}))]})
    raw = _raw()
    _refresh(job, raw, sec, psc)
    assert _share(job, raw, sec, None, psc)
    changes = json.loads(raw.hashes[own.CHANGES_KEY.format(period=Q3)]["Pershing Square Capital Management"])
    assert changes == {"NVDA": {"kind": "add", "change": 0.5}}      # MU was held in June too: the amendment says so


def test_the_filings_page_compares_two_quarters_not_two_filings(monkeypatch: pytest.MonkeyPatch) -> None:
    from tests.test_domain_expansion import thirteen_f_mod as tf

    assert "0002026053" in tf.PROMINENT_FILERS and "0001336528" not in tf.PROMINENT_FILERS
    read = []

    async def holdings(_session: Any, _cik: str, accession: str, *_: Any) -> List[Dict[str, Any]]:
        read.append(accession)
        return [{"ticker": "NVDA", "shares": 10.0, "market_value_usd": 100.0}]

    async def nothing(*_: Any) -> Dict[str, str]:
        return {}

    monkeypatch.setattr(tf, "_fetch_13f_xml_holdings", holdings)
    monkeypatch.setattr(tf, "load_sec_company_tickers", nothing)
    monkeypatch.setattr(tf, "sec_slot", nothing)
    listed = {"form": ["13F-HR/A", "13F-HR", "13F-HR"], "accessionNumber": ["s2a", "s3", "s2"], "reportDate": [Q2, Q3, Q2],
              "filingDate": ["2026-11-16", "2026-11-16", "2026-08-14"], "primaryDocument": ["d", "d", "d"]}
    session = SimpleNamespace(get=lambda *_, **__: _Reply({"filings": {"recent": listed}}))
    report = asyncio.run(tf.fetch_live_13f_from_edgar(session, "0002026053", tf.PROMINENT_FILERS["0002026053"]))
    assert read == ["s3", "s2"] and report.report_period == Q3 and not report.new_positions


def test_a_cover_without_a_cik_cannot_be_followed() -> None:
    xml = b"<a><otherManagersInfo><otherManager><name>M</name></otherManager><otherManager><cik>12</cik></otherManager></otherManagersInfo></a>"
    assert own.parse_cover(xml) == own.Cover("", ("0000000012",), 1)


def test_the_largest_holders_line_adds_one_firms_managers() -> None:
    rows = [{"cik": 2012383, "name": "BlackRock, Inc.", "share": 0.10}, {"cik": int(VCM), "name": "VANGUARD CAPITAL MANAGEMENT LLC", "share": 0.08},
            {"cik": int(VPM), "name": "VANGUARD PORTFOLIO MANAGEMENT LLC", "share": 0.04}, {"cik": 5, "name": "Other", "share": None}]
    got = own.group_holders(rows, {"VANGUARD": {"name": "Vanguard Group", "ciks": [VCM, VPM]}}, 2)
    assert [(h["name"], round(h["share"], 4)) for h in got] == [("Vanguard Group", 0.12), ("BlackRock, Inc.", 0.10)]
    assert [h["name"] for h in own.group_holders(rows, {}, 1)] == ["BlackRock, Inc."]
