"""Faults found in the collector modules no review had read (26 Dec 2026)."""
import asyncio
import importlib.util
import json
import sys
from datetime import date, datetime
from pathlib import Path

from shared.utils import federal_register as fr
from shared.utils import lobbying as lb
from shared.utils import procurement as pr
from shared.utils import user_intel as ui

ROOT = Path(__file__).resolve().parents[1]


def _module(service: str, name: str):
    """A collector module by path: the folders have hyphens and share file names."""
    folder = str(ROOT / "services" / service)
    sys.path.insert(0, folder)
    try:
        spec = importlib.util.spec_from_file_location(f"review26_{name}", f"{folder}/{name}.py")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module
    finally:
        sys.path.remove(folder)


# ── Lobbying ─────────────────────────────────────────────────────────────────

def _filing(quarter, amount, kind=None, registrant="Firm A", in_house=False, posted="2026-04-20", year=2026, issues=("Defense",)):
    return {"vendor": "Axon", "client_name": "Axon Enterprise", "registrant": registrant, "in_house": in_house, "year": year,
            "period": f"{quarter} Quarter", "filing_type": kind or f"Q{quarter[0]}", "amount": amount, "posted": posted, "issues": list(issues), "entities": []}


def test_an_amendment_replaces_the_report_it_restates() -> None:
    first, amended = _filing("1st", 100_000.0), _filing("1st", 120_000.0, kind="1A")
    for rows in ([first, amended], [amended, first]):                      # posted the same day, read in any order
        (q,) = lb.aggregate_quarterly_lobbying(rows)
        assert q.total_spend_usd == 120_000.0 and q.filing_count == 1
    other_firm = _filing("1st", 30_000.0, registrant="Firm B")
    assert lb.aggregate_quarterly_lobbying([first, amended, other_firm])[0].total_spend_usd == 150_000.0


def test_a_companys_own_report_already_holds_what_it_paid_its_firms() -> None:
    own = _filing("1st", 400_000.0, registrant="Axon Enterprise", in_house=True)
    firm = _filing("1st", 100_000.0, issues=("Trade",))
    (q,) = lb.aggregate_quarterly_lobbying([own, firm])
    assert q.total_spend_usd == 400_000.0 and q.issues == ("Defense", "Trade")
    assert lb.aggregate_quarterly_lobbying([firm])[0].total_spend_usd == 100_000.0


def test_a_registration_still_adds_its_topics() -> None:
    (q,) = lb.aggregate_quarterly_lobbying([_filing("1st", 100_000.0), _filing("1st", None, kind="RR", issues=("Trade",))])
    assert q.issues == ("Defense", "Trade") and q.total_spend_usd == 100_000.0


def test_a_stored_spike_that_an_amendment_took_back_is_corrected() -> None:
    rows = [_filing("1st", 100_000.0), _filing("2nd", 150_000.0), _filing("2nd", 160_000.0, kind="2A")]
    quarterly = lb.aggregate_quarterly_lobbying(rows)
    assert lb.detect_lobbying_shocks(quarterly) == []
    written = {}

    class Db:
        async def query(self, sql, *_a):
            return rows if "FROM lobbying_filings" in sql else []

        async def execute_many(self, sql, values):
            written[sql] = values

    osint = _module("collector-civic", "corporate_osint")
    assert "registrant" in __import__("inspect").getsource(osint.corporate_lobbying_pass)

    class NoResolver:
        def resolve_to_parent(self, *_a, **_k):
            return None

    asyncio.run(osint.corporate_lobbying_pass(Db(), None, resolver=NoResolver()))
    assert written == {osint._LOBBY_QUIET_SQL: [("Axon", 2026, 2, 160_000.0, 100_000.0, 1.6)]}


# ── Names, rules and ratios ──────────────────────────────────────────────────

def test_an_award_recipient_is_read_as_a_name_and_not_as_a_symbol() -> None:
    asked = []

    class Resolver:
        def resolve_to_parent(self, raw, **kw):
            asked.append(kw["allow_ticker"])

    pr.evaluate_procurement_awards([pr.ProcurementAward("a", "CORE", 1.0, "DOD")], {"CORE": 10.0}, resolver=Resolver())
    assert asked == [False]


def _category(title):
    body = {"results": [{"document_number": "1", "title": title, "type": "Notice", "agencies": []}]}
    return fr.parse_public_inspection(body)[0].category


def test_an_ear_device_and_a_bis_chemical_are_not_export_controls() -> None:
    assert _category("Classification of the Middle Ear Prosthesis") == "other"
    assert _category("Tolerance for Bis(2-ethylhexyl) Phthalate") == "other"
    assert _category("Additions to the Entity List; Revisions to the EAR") == _category("entity list additions") == "export_controls"


def test_contracts_without_a_lobbying_record_have_no_ratio() -> None:
    assert ui.compute_lobbying_contract_roi("BA", contracts=[{"award_usd": 5e9}])["contract_per_lobby_dollar"] is None
    assert ui.compute_lobbying_contract_roi("BA", contracts=[{"award_usd": 100.0}], lobbying_shocks=[{"current_spend_usd": 50.0}])["contract_per_lobby_dollar"] == 2.0


# ── The minute-bar stream ────────────────────────────────────────────────────

def test_the_bar_subscription_fits_the_servers_message_limit() -> None:
    stream = _module("collector-tradfi", "alpaca_stream")
    names = [f"SYM{n:04d}"[:6] for n in range(1600)]
    sent = stream.bar_requests("subscribe", names)
    assert [s for r in sent for s in r["bars"]] == names and all(r["bars"] == r["updatedBars"] for r in sent)
    assert max(len(json.dumps(r)) for r in sent) < 16_384
    assert stream.bar_requests("unsubscribe", []) == []


# ── Commodity prices ─────────────────────────────────────────────────────────

def test_an_evening_the_price_source_refused_is_tried_again_and_then_let_go(monkeypatch) -> None:
    com = _module("collector-tradfi", "commodities")
    stored, runs, sleeps = {}, [], []

    class Raw:
        async def get(self, key):
            return stored.get(key)

        async def set(self, key, value):
            stored[key] = value

    class Redis:
        raw = Raw()

    class Evening(datetime):
        @classmethod
        def now(cls, tz=None):
            return cls(2026, 12, 28, 19, 0, tzinfo=tz)

    async def redis():
        return Redis()

    async def run_once(_session, today, backfill, raw):
        runs.append(today)
        return {"futures": 0}

    async def sleep(_sec):
        sleeps.append(DONE in stored)
        if len(sleeps) == 5:
            raise asyncio.CancelledError

    DONE = com.DONE_KEY
    monkeypatch.setattr(com, "get_redis", redis)
    monkeypatch.setattr(com, "run_once", run_once)
    monkeypatch.setattr(com, "datetime", Evening)
    monkeypatch.setattr(com.asyncio, "sleep", sleep)
    try:
        asyncio.run(com.run_forever())
    except asyncio.CancelledError:
        pass
    assert runs == [date(2026, 12, 28)] * com.MAX_TRIES and sleeps == [False, False, True, True, True]


# ── Public records ───────────────────────────────────────────────────────────

class _Answer:
    def __init__(self, payload=None, status=200):
        self.payload, self.status = payload, status

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_exc):
        return False

    async def json(self, content_type=None):
        return self.payload


class _Session:
    """Answers every request with what `reply(url, params)` returns."""
    def __init__(self, reply):
        self.reply = reply

    def get(self, url, params=None, **_kw):
        return self.reply(url, params or {})

    def post(self, url, json=None, **_kw):
        return self.reply(url, json or {})

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_exc):
        return False


class _Db:
    def __init__(self, rows=()):
        self.rows, self.written = list(rows), []

    async def query(self, _sql, *_args):
        return self.rows

    async def execute_many(self, sql, rows):
        self.written += [(sql, r) for r in rows]

    async def execute(self, sql, *args):
        self.written.append((sql, args))


def _no_wait(monkeypatch, module) -> None:
    async def sleep(_sec):
        return None
    monkeypatch.setattr(module.asyncio, "sleep", sleep)


def test_a_committee_that_is_not_the_companys_is_refused(monkeypatch) -> None:
    pe = _module("collector-civic", "public_expansion")
    _no_wait(monkeypatch, pe)
    monkeypatch.setenv("FEC_API_KEY", "test")
    names = {"C00303024": "LOCKHEED MARTIN CORPORATION EMPLOYEES' PAC"}

    def reply(_url, params):
        cid = params["committee_id"]
        return _Answer({"results": [{"sub_id": f"s{cid}", "committee_id": cid, "committee": {"name": names.get(cid, "SOME PARTY COMMITTEE")},
                                     "recipient_name": "DOE FOR CONGRESS", "disbursement_amount": 5000, "disbursement_date": "2026-11-02"}]})

    db = _Db()
    asyncio.run(pe.fec_pac_pass(db, _Session(reply)))
    stored = [r for sql, r in db.written if sql == pe._UPSERT_FEC]
    assert len(stored) == 1 and "LMT" in stored[0]
    (cleared,) = [r for sql, r in db.written if sql == pe._UNTRACKED_PACS_SQL]
    assert "C00303024" in cleared[0] and "C00075820" not in cleared[0]


def test_company_names_match_whole_words() -> None:
    pe = _module("collector-civic", "public_expansion")
    assert pe._named(r"axon", "AXON FOUNDATION") and not pe._named(r"axon", "SAXON FOUNDATION")
    assert pe._named(r"j\.?p\.? ?morgan", "JPMORGAN CHASE & CO. FEDERAL PAC")


def test_city_contracts_keep_their_own_number_and_words() -> None:
    from shared.utils.public_accountability import parse_socrata_contracts
    chicago = [{"vendor_name": "AXON ENTERPRISE, INC.", "purchase_order_description": "BODY WORN CAMERAS", "purchase_order_contract_number": "12345",
                "revision_number": str(n), "award_amount": "100", "start_date": "2020-01-01", "approval_date": f"2026-0{n}-15"} for n in (1, 2)]
    rows = parse_socrata_contracts(chicago, city="Chicago", state="IL")
    assert len({r["record_id"] for r in rows}) == 2 and all("12345" in r["record_id"] for r in rows)
    assert [r["award_date"] for r in rows] == [date(2026, 1, 15), date(2026, 2, 15)]
    again = parse_socrata_contracts(chicago[::-1], city="Chicago", state="IL")
    assert {r["record_id"] for r in again} == {r["record_id"] for r in rows}
    (sf,) = parse_socrata_contracts([{"supplier_name": "Axon Enterprise", "vendor": "Axon Enterprise", "contract_title": "Body camera storage",
                                      "contract_no": "1000", "agreed_amt": "2500", "term_start_date": "2026-03-01"}], city="San Francisco", state="CA")
    assert "1000" in sf["record_id"] and 2500 in sf.values() and sf["award_date"] == date(2026, 3, 1)


def test_only_checked_tail_numbers_are_company_planes() -> None:
    from shared.utils.public_cyber_health_infra import KNOWN_CORPORATE_TAILS
    assert set(KNOWN_CORPORATE_TAILS) == {"N628TS", "N272BG", "N1KE", "N1PG", "N68885"}


def test_treasury_cash_and_flows_as_published_now() -> None:
    from shared.utils import public_liquidity_credit as lc
    (cash,) = lc.parse_treasury_dts_cash({"data": [
        {"record_date": "2026-12-22", "account_type": "Treasury General Account (TGA) Closing Balance", "open_today_bal": "812345", "close_today_bal": "null"}]})
    assert cash.value == 812345
    rows = [("Taxes - Withheld Individual/FICA", "Deposits", "9000"), ("DoD - Military Active Duty Pay", "Withdrawals", "300"),
            ("DoD - Miscellaneous", "Deposits", "7")]
    flows = {p.series: p.value for p in lc.parse_treasury_dts_flows({"data": [
        {"record_date": "2026-12-22", "transaction_catg": c, "transaction_type": t, "transaction_today_amt": a} for c, t, a in rows]})}
    assert flows == {"dts:withheld_taxes_m": 9000, "dts:defense_outlays_m": 300}


def test_nhtsa_dates_are_day_first() -> None:
    from shared.utils.public_consumer_corp import parse_nhtsa_recalls
    rows = parse_nhtsa_recalls({"results": [{"NHTSACampaignNumber": f"26V{i}", "Manufacturer": "Ford Motor Company", "ReportReceivedDate": d}
                                            for i, d in enumerate(("09/05/2026", "23/11/2026"))]})
    assert [r["recall_date"] for r in rows] == [date(2026, 5, 9), date(2026, 11, 23)]


# ── Contracts, rules, share counts ───────────────────────────────────────────

def test_jacobs_technology_is_amentums() -> None:
    from shared.utils.contracts import parent_ticker
    assert parent_ticker("JACOBS TECHNOLOGY INC.") == "AMTM" and parent_ticker("JACOBS ENGINEERING GROUP INC") == "J"


def test_a_refused_contract_search_is_a_failed_pass(monkeypatch) -> None:
    ct = _module("collector-filings", "contracts")
    _no_wait(monkeypatch, ct)
    day = date(2026, 12, 22)
    try:
        asyncio.run(ct.fetch_transactions(_Session(lambda *_: _Answer(status=503)), day, day))
    except RuntimeError as e:
        assert "503" in str(e)
    else:
        raise AssertionError("a refusal read as no contracts")
    page = {"results": [{"Award ID": str(i)} for i in range(100)], "page_metadata": {"hasNext": True}}
    later = _Session(lambda _url, body: _Answer(page) if body["page"] == 1 else _Answer(status=503))
    assert len(asyncio.run(ct.fetch_transactions(later, day, day))) == 100


def test_only_the_trade_acts_section_301_names_importers() -> None:
    rg = _module("collector-macro", "regulatory")
    named = ("Notice of Action: China's Acts, Section 301 Investigation", "tariffs under section 301 of the Trade Act of 1974",
             "Section 301(b) of the Trade Act")
    assert all("AAPL" in rg.affected_tickers(t) for t in named)
    other = ("under section 301 of the Communications Act", "Section 301(h) of the Clean Water Act", "Section 3010 notice")
    assert not any(rg.affected_tickers(t) for t in other)
    assert rg.affected_tickers("Export Controls on Semiconductor items")[:2] == ["NVDA", "AMD"]


def test_one_stocks_failure_does_not_end_the_share_count_pass(monkeypatch) -> None:
    vs = _module("collector-filings", "vendor_shares")
    db, waits = _Db([{"ticker": t} for t in ("AAA", "BBB", "CCC")]), []

    def reply(_url, params):
        if params["symbol"] == "AAA":
            raise OSError("no route")
        return _Answer(status=500) if params["symbol"] == "BBB" else _Answer({"shareOutstanding": 2})

    async def sleep(sec):
        waits.append(sec)
        if sec >= 900:
            raise asyncio.CancelledError

    async def timescale():
        return db

    async def slot(_name):
        return None
    monkeypatch.setenv("FINNHUB_API_KEY", "test")
    monkeypatch.setattr(vs, "get_timescale", timescale)
    monkeypatch.setattr(vs.api_pace, "slot", slot)
    monkeypatch.setattr(vs.aiohttp, "ClientSession", lambda **_kw: _Session(reply))
    monkeypatch.setattr(vs.asyncio, "sleep", sleep)
    try:
        asyncio.run(vs.run_forever())
    except asyncio.CancelledError:
        pass
    assert [args for _sql, args in db.written] == [("CCC", 2e6)] and waits[-1] == vs.INTERVAL_SEC
