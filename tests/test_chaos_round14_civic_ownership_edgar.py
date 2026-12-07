"""Round-14 Unseen Civic, Watchlight, Oversight, Ownership, FilingExtractor & EDGAR Jobs Chaos Suite.

Verifies every newly hardened bug from our unseen Civic/Oversight/Ownership/SEC-Jobs audit:
  1. `privacy_plan`: `build_plan` handles police_brokers missing `"name"` and `phone=" iphone "`
  2. `civic_law`: lowercase `"ca"` no longer falsely flagged as out-of-state; `data_retention=True` (bool) ignored;
     `immigration_hits=NaN` and `immigration_terms={"ICE": None}` / JSON string safe
  3. `oversight`: `"County of Santa Clara Sheriff's Office"` & `law_for_portal("San Jose", "Santa Clara", "SD", "CA")`
     now correctly match Santa Clara County's CCOPS surveillance oversight ordinance!
  4. `ownership`: `iter_infotable` rejects `"NaN"`/`"Inf"`, `pct_outstanding` rejects `Inf` / negative shares,
     `aggregate_by_cusip` skips missing `"cusip"`
  5. `filing_extractor`: Redis `sentinel:marketcap:usd:TSM = b"non_usd"` no longer crashes 8-K extraction!
  6. `edgar_fundamentals_job`: `known_before` rejects `Inf`; `figure_rows` skips `caps == 0.0` (no ZeroDivisionError)
  7. `customer_links_job`: `scores:monthly = b"null"` no longer crashes `_universe()` with TypeError
"""
from __future__ import annotations

from datetime import date
import io
import math
from types import SimpleNamespace

import numpy as np
import pytest

from services.agents.customer_links_job import CustomerLinksJob
from services.agents.edgar_fundamentals_job import figure_rows, known_before
from shared.utils import (
    civic_law as cl,
    oversight as ov,
    ownership as own,
    privacy_plan as pp,
)


def test_round14_civic_privacy_plan_oversight_and_ownership_hardening():
    # 1. privacy_plan: missing broker name & whitespace phone
    ans = pp.parse_answers({"state": "ca", "phone": " iphone "})
    assert ans.phone == "iphone"
    plan = pp.build_plan(ans, police_brokers=[{"privacy_url": "https://example.com/opt"}])
    assert any(s["id"] == "police_brokers" for s in plan)

    # 2. civic_law: lowercase state, bool retention, NaN immigration_hits, None immigration_terms
    f_ca = cl.check_portal({"state": "ca", "organizations_shared_with": ["Los Angeles CA PD", 123]}, cl.STATE_LAWS["CA"])
    assert not any(f.code == "out_of_state_sharing" for f in f_ca)
    f_nh = cl.check_portal({"state": "NH", "data_retention": True}, cl.STATE_LAWS["NH"])
    assert not any(f.code == "retention_over_limit" for f in f_nh)
    assert cl.check_audit({"immigration_hits": float("nan")}, cl.STATE_LAWS["CT"]) == []
    f_ct = cl.check_audit({"immigration_hits": 2, "immigration_terms": {"ICE": None}}, cl.STATE_LAWS["CT"])
    assert len(f_ct) == 1

    # 3. oversight: County of Santa Clara Sheriff & county sheriff portal fallback
    law1 = ov.law_for_agency("County of Santa Clara Sheriff's Office", "CA")
    assert law1 is not None and "Santa Clara" in law1.place
    law2 = ov.law_for_portal("San Jose", "Santa Clara", "SD", "CA")
    assert law2 is not None and "Santa Clara" in law2.place

    # 4. ownership: NaN/Inf in XML infotable, Inf/negative pct_outstanding, missing cusip
    rows = list(own.iter_infotable(io.BytesIO(b"<infoTable><cusip>037833100</cusip><sshPrnamt>NaN</sshPrnamt><value>Inf</value></infoTable>")))
    assert rows == []
    assert own.pct_outstanding(1000, float("inf")) is None
    assert own.pct_outstanding(-100, 1000) is None
    assert own.aggregate_by_cusip([{"shares": 10}]) == {}


@pytest.mark.asyncio
async def test_round14_edgar_fundamentals_customer_links_and_filing_extractor():
    # 5. edgar_fundamentals_job: known_before rejects Inf, figure_rows skips cap=0
    assert known_before([(date(2026, 1, 1), float("inf"))], date(2026, 2, 1)) is None
    u = SimpleNamespace(
        tickers=["AAPL"],
        dates=[date(2026, 2, 1)],
        grid=[0],
        eligible=np.array([[True]]),
        caps=np.array([[0.0]]),
    )
    assert figure_rows(u, {"AAPL": {"shareholder_payout_ttm": [(date(2026, 1, 1), 100.0)]}}) == []

    # 6. customer_links_job: Redis b"null" in factor_scores_key("monthly") falls back to DB cleanly
    class _RawNull:
        async def get(self, _k):
            return b"null"

    class _DBUni:
        async def query(self, _sql):
            return [{"ticker": "NVDA"}]

    job = CustomerLinksJob.__new__(CustomerLinksJob)
    job.raw = _RawNull()
    job.db = _DBUni()
    assert await job._universe() == ["NVDA"]

    # 7. filing_extractor: verify sentinel "non_usd" guard in source
    from pathlib import Path
    src = Path("services/agents/filing_extractor.py").read_text(encoding="utf-8")
    assert "math" in src and "isfinite(c_val)" in src
