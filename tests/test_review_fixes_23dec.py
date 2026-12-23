"""One test for each fix of the review of 23 Dec 2026 that has no suite of its own. Each failed on the code before the fix."""
from __future__ import annotations

import ast
import asyncio
import hashlib
import hmac
import base64
import re
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List

import pytest

from shared.utils import public_consumer_corp as pcc
from shared.utils import public_cyber_health_infra as pchi
from shared.utils import public_graph_proposals as pgp
from shared.utils import public_liquidity_credit as plc
from shared.utils import public_subsidies_trade as pst
from shared.utils.accounts import is_valid_email
from shared.utils.candles import join_bars

ROOT = Path(__file__).resolve().parents[1]


# ── session cookie ────────────────────────────────────────────────────────

def _cookie(payload: str) -> str:
    sig = hmac.new(b"review-secret", payload.encode(), hashlib.sha256).hexdigest()
    return base64.urlsafe_b64encode(payload.encode()).rstrip(b"=").decode() + "." + sig


def test_a_session_cookie_has_exactly_its_documented_fields(monkeypatch: pytest.MonkeyPatch) -> None:
    from services.api_gateway import dependencies as dep

    monkeypatch.setenv("SESSION_SECRET", "review-secret")
    if hasattr(dep, "SESSION_SECRET"):
        monkeypatch.setattr(dep, "SESSION_SECRET", "review-secret")
    later = int((time.time() + 600) * 1000)
    assert dep.verify_session_token(_cookie(f"a@example.com:ANALYST:{later}")) == (True, "a@example.com", "ANALYST")
    assert dep.verify_session_token(_cookie(f"a@example.com:{later}")) == (True, "a@example.com", "VIEWER")
    assert dep.verify_session_token(_cookie(f"a@example.com:VIEWER:{later}:{later}"))[0] is False


def test_an_account_email_has_no_field_separator() -> None:
    assert is_valid_email("first.last+tag@example.co.uk")
    assert not is_valid_email("a:b@example.com") and not is_valid_email("a@example.com:b")


# ── SEC filings that report several items ─────────────────────────────────

@pytest.mark.parametrize("items, flag", [
    ("4.02,9.01", "restatement_4_02"), ("3.01,8.01,9.01", "delisting_notice_3_01"), ("3.01, 4.01,4.02", "restatement_4_02"),
    (["4.01,9.01"], "auditor_change_4_01"), ("2.02,9.01", None), ("", None), (None, None),
])
def test_a_flagged_item_is_found_among_the_others(items: Any, flag: Any) -> None:
    filing = {"filings": {"recent": {"form": ["8-K"], "accessionNumber": ["0001-26-1"], "filingDate": ["2026-11-20"], "items": [items]}}}
    assert [r["flag_type"] for r in pchi.parse_sec_red_flags(filing, ticker="ACME", cik="1")] == ([flag] if flag else [])


# ── congressional trades ──────────────────────────────────────────────────

def test_only_a_purchase_shows_that_a_member_holds_the_stock() -> None:
    rows = [{"member": f"M {side}", "ticker": "NVDA", "side": side} for side in ("buy", "sell", "exchange", "disclosure", None)]
    assert [p["entity_id"] for p in pgp.proposals_from_congress_trades(rows)] == ["M BUY"]


# ── bank property loans ───────────────────────────────────────────────────

def _bank(**loans: float) -> Dict[str, Any]:
    row = {"CERT": "1", "NAME": "Bank", "REPDTE": "20260930", "ASSET": 100, "DEP": 80, "DEPUNA": 8, "EQ": 10, **loans}
    return plc.parse_fdic_financials({"data": [{"data": row}]})[0]


def test_home_mortgages_are_not_commercial_property_loans() -> None:
    assert _bank(LNRECONS=1, LNREMULT=2, LNRENRES=3, LNRE=70)["cre_to_equity_pct"] == 60.0
    assert _bank(LNRECONS=0, LNREMULT=0, LNRENRES=5, LNRE=70)["cre_to_equity_pct"] == 50.0
    mortgages_only = _bank(LNRE=70)
    assert mortgages_only["cre_to_equity_pct"] is None and mortgages_only["stress_flag"] == "normal"


def test_the_collector_asks_for_every_field_the_ratio_needs() -> None:
    src = (ROOT / "services/collector-filings/public_corp_wave4.py").read_text(encoding="utf-8")
    asked = re.search(r'"fields": "([^"]+)"', src)
    assert asked and {"LNRECONS", "LNREMULT", "LNRENRES", "EQ"} <= set(asked.group(1).split(","))


# ── company names ─────────────────────────────────────────────────────────

def test_a_company_name_is_matched_as_whole_words() -> None:
    labor, tech = pst.LABOR_EMPLOYER_TICKERS, pcc.TECH_INNOVATION_TICKERS
    for name in ("Upstate Medical Group", "Coffee Groups LLC", "Targeted Staffing LLC", "Pineapple Express"):
        assert pst._match(name, labor) is None, name
    assert pst._match("Intelligent Systems Inc", pst.SUBSIDY_RECIPIENT_TICKERS) is None
    assert pcc._match_from_table("Intelligent Systems Inc", tech) is None
    assert pcc._match_from_table("Purchase Finance LLC", pcc._CFPB_FRAGMENTS) is None
    assert pchi._match_table("Pineapple Express", pchi.CYBER_VENDOR_TICKERS) is None
    for name, ticker in (("UPS Supply Chain", "UPS"), ("Target Corporation", "TGT"), ("McDonald's USA, LLC", "MCD"), ("MCDONALDS #4411", "MCD"),
                         ("AT&T Mobility", "T"), ("Lowe's Home Centers", "LOW"), ("EXXONMOBIL BAYTOWN", "XOM")):
        assert pst._match(name, labor) == ticker, name
    # Brands written as one longer word are whole words of their own.
    for name, ticker in (("UnitedHealthcare Services Inc", "UNH"), ("OptumRx, Inc.", "UNH"), ("OptumCare", "UNH"), ("Optum360", "UNH")):
        assert pchi._match_table(name, pchi.HEALTH_BREACH_TICKERS) == ticker, name
    assert pcc._match_from_table("JPMorganChase", pcc._CFPB_FRAGMENTS) == "JPM"
    assert pst._match("JPMorganChase", labor) == "JPM" and pst._match("UnitedHealthcare", labor) == "UNH"


# ── backtest bars ─────────────────────────────────────────────────────────

def _bar(hour: int, o: float, h: float, low: float, c: float) -> Dict[str, Any]:
    return {"timestamp": datetime(2026, 12, 1, hour, 30, tzinfo=timezone.utc).isoformat(), "open": o, "high": h, "low": low, "close": c,
            "volume": 10.0, "vwap": c}


def test_hourly_bars_join_into_four_hour_bars_on_the_stores_boundaries() -> None:
    got = join_bars([_bar(14, 10, 12, 9, 11), _bar(15, 11, 15, 10, 14), _bar(16, 14, 14, 8, 9)], 4 * 3600)
    assert [b["timestamp"] for b in got] == ["2026-12-01T12:00:00+00:00", "2026-12-01T16:00:00+00:00"]
    assert (got[0]["open"], got[0]["high"], got[0]["low"], got[0]["close"], got[0]["volume"]) == (10, 15, 9, 14, 20.0)
    assert join_bars([], 3600) == []


class _Yahoo:
    def __init__(self) -> None:
        self.urls: List[str] = []

    def __call__(self, *a: Any, **kw: Any) -> "_Yahoo":
        return self

    async def __aenter__(self) -> "_Yahoo":
        return self

    async def __aexit__(self, *a: Any) -> bool:
        return False

    status = 200

    def get(self, url: str) -> "_Yahoo":
        self.urls.append(url)
        return self

    async def json(self, content_type: Any = None) -> Dict[str, Any]:
        start = int(datetime(2026, 12, 1, 12, tzinfo=timezone.utc).timestamp())
        prices = [10.0 + i for i in range(8)]
        return {"chart": {"result": [{"timestamp": [start + 3600 * i for i in range(8)],
                                      "indicators": {"quote": [{k: prices for k in ("open", "high", "low", "close", "volume")}]}}]}}


def test_the_backtester_never_passes_one_bar_width_off_as_another(monkeypatch: pytest.MonkeyPatch) -> None:
    from services.reasoning import strategy_backtester as sb

    yahoo = _Yahoo()
    monkeypatch.setattr(sb.aiohttp, "ClientSession", yahoo)
    engine = sb.StrategyBacktester(db_client=None, redis_client=None)

    def fetch(tf: str, ticker: str = "NVDA") -> List[Dict[str, Any]]:
        return asyncio.run(engine._fetch_external_bars(ticker, tf, 500))

    assert len(fetch("4h")) == 2 and "interval=1h" in yahoo.urls[-1]
    assert fetch("1w") and "interval=1wk" in yahoo.urls[-1]
    assert fetch("1mth") and "interval=1mo" in yahoo.urls[-1]
    asked = len(yahoo.urls)
    assert fetch("10m") == [] and fetch("2h") == [] and len(yahoo.urls) == asked
    fetch("1d", "A/../B?x=1")
    assert "/chart/A%2F..%2FB%3Fx%3D1?range=" in yahoo.urls[-1]
    assert set(sb.SUPPORTED_TIMEFRAMES) == set(sb._YF_INTERVAL_MAP)


# ── refused requests are counted ──────────────────────────────────────────

def test_every_public_feed_counts_a_refused_request() -> None:
    silent = []
    for path in sorted((ROOT / "services").glob("collector-*/public_*.py")):
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            test = ast.unparse(node.test) if isinstance(node, ast.If) else ""
            if not re.fullmatch(r"\w+\.status (==|!=) 200", test):
                continue
            refused = node.orelse if "==" in test else node.body
            counted = any("_record_drop(" in ast.unparse(n) for n in refused)
            if not counted:
                silent.append(f"{path.name}:{node.lineno}")
    assert not silent, silent
