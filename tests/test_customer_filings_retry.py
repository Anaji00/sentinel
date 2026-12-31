"""CUSTOMER_FILINGS_RETRY: an annual report no model read is not marked read (31 Dec 2026)."""
import asyncio
import json
import time
from typing import Any, Dict, List, Optional
from unittest.mock import AsyncMock, MagicMock

import pytest

from services.agents import customer_links_job as job
from shared.utils import customer_links as cl
from shared.utils import switches
from shared.utils.ollama import InferenceError, SchemaViolationError

PASSAGE = "Our largest customer, named in the table above, accounted for 40% of our revenue in the year."


class Redis:
    def __init__(self) -> None:
        self.done: set = set()
        self.kv: Dict[str, str] = {}
        self.tries: Dict[str, int] = {}

    async def sismember(self, key: str, v: str) -> bool:
        return v in self.done

    async def sadd(self, key: str, v: str) -> None:
        self.done.add(v)

    async def hincrby(self, key: str, f: str, n: int) -> int:
        self.tries[f] = self.tries.get(f, 0) + n
        return self.tries[f]

    async def hdel(self, key: str, f: str) -> None:
        self.tries.pop(f, None)

    async def hget(self, *a: Any) -> None:
        return None

    async def exists(self, key: str) -> bool:
        return key in self.kv

    async def get(self, key: str) -> Optional[str]:
        return self.kv.get(key)

    async def set(self, key: str, v: str, ex: Optional[int] = None) -> None:
        self.kv[key] = v


def _job(monkeypatch: pytest.MonkeyPatch, tickers: List[str], retry: bool) -> Any:
    monkeypatch.setenv(switches.CUSTOMER_FILINGS_RETRY, "1" if retry else "")
    monkeypatch.setattr(job.cl, "passages", lambda text: [PASSAGE])
    monkeypatch.setattr(job, "record_figures", AsyncMock())
    j = job.CustomerLinksJob(MagicMock(query=AsyncMock(return_value=[{"cik": 1}]), execute=AsyncMock()), Redis())
    monkeypatch.setattr(j, "_universe", AsyncMock(return_value=tickers))
    monkeypatch.setattr(j, "write_features", AsyncMock(return_value=0))
    recent = {"form": ["10-K"], "accessionNumber": ["0001"], "filingDate": ["2026-11-01"], "primaryDocument": ["d.htm"]}

    async def get(session: Any, url: str, as_json: bool) -> Any:
        return json.loads(json.dumps({"filings": {"recent": recent}})) if as_json else "<p>x</p>"

    monkeypatch.setattr(j, "_get", get)
    return j


def _checked(j: Any, ticker: str) -> bool:
    return job.CHECKED_KEY.format(ticker=ticker) in j.raw.kv


@pytest.mark.parametrize("retry", [False, True])
def test_a_spent_allowance_leaves_the_filing_unread(monkeypatch: pytest.MonkeyPatch, retry: bool) -> None:
    j = _job(monkeypatch, ["ABC"], retry)
    j._llm_calls = [time.time()] * job.MAX_LLM_PER_HOUR
    llm = MagicMock(infer=AsyncMock(return_value=cl.Customers()))
    asyncio.run(j.run_once(None, llm))
    assert llm.infer.await_count == 0
    assert ("0001" in j.raw.done) is not retry and _checked(j, "ABC") is not retry
    j._llm_calls = []                                     # the hour has passed
    asyncio.run(j.run_once(None, llm))
    assert llm.infer.await_count == int(retry) and "0001" in j.raw.done and _checked(j, "ABC")


def test_an_unavailable_model_is_not_the_filings_fault(monkeypatch: pytest.MonkeyPatch) -> None:
    j = _job(monkeypatch, ["ABC", "DEF"], True)
    llm = MagicMock(infer=AsyncMock(side_effect=InferenceError("quota")))
    for _ in range(5):
        out = asyncio.run(j.run_once(None, llm))
    assert not j.raw.done and not j.raw.tries and out["tickers"] == 0
    assert llm.infer.await_count == 5                     # one a pass: the companies behind it are not tried on a model that is down


def test_an_unreadable_filing_is_set_aside_and_does_not_hold_the_queue(monkeypatch: pytest.MonkeyPatch) -> None:
    j = _job(monkeypatch, ["ABC"], True)
    llm = MagicMock(infer=AsyncMock(side_effect=SchemaViolationError("bad")))
    asyncio.run(j.run_once(None, llm))
    assert "0001" not in j.raw.done
    asyncio.run(j.run_once(None, llm))
    assert "0001" in j.raw.done and _checked(j, "ABC") and not j.raw.tries


def test_only_reports_with_no_reading_on_record_are_read_again() -> None:
    from scripts.reread_customer_filings import to_reread

    assert to_reread({b"0001", b"0002", "0003"}, ["0002"]) == ["0001", "0003"]


def test_the_reread_can_be_held_to_one_filing_year() -> None:
    from scripts.reread_customer_filings import filed_year, to_reread

    done = {b"0000796343-26-000003", "0000796343-25-000004", "0002600001-24-000006"}
    assert to_reread(done, [], "2026") == ["0000796343-26-000003"]
    assert filed_year(["-", "--year", "2026", "--apply"]) == "2026" and filed_year(["-"]) == ""
    for slip in (["-", "--year"], ["-", "--year", "--apply"]):
        with pytest.raises(SystemExit):
            filed_year(slip)
