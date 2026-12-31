"""With the local model off (LOCAL_LLM=0), a filing no hosted model had room for is read later, not set aside (31 Dec 2026)."""
import asyncio

import pytest

from services.agents import filing_extractor as job
from shared.utils.ollama import LocalModelOff


class _Redis:
    def __init__(self):
        self.done, self.tries = set(), {}

    async def sismember(self, key, member):
        return member in self.done

    async def sadd(self, key, member):
        self.done.add(member)

    async def hincrby(self, key, field, n):
        self.tries[field] = self.tries.get(field, 0) + n
        return self.tries[field]

    async def expire(self, *a):
        pass


class _Db:
    async def query(self, sql, *a):
        return [{"filing_data": {"ticker": "ACME", "accession_number": "acc-1"}}] if sql == job._FILINGS_SQL else []


@pytest.mark.parametrize("error,set_aside", [(LocalModelOff("no hosted model had room"), False), (ValueError("unreadable"), True)])
def test_only_the_filings_own_failures_count_against_it(monkeypatch, error, set_aside) -> None:
    async def scenario() -> bool:
        raw = _Redis()
        j = job.FilingExtractor(_Db(), None)
        j.raw = raw

        async def ranked() -> set:
            return {"ACME"}

        async def read(*a):
            raise error

        monkeypatch.setattr(j, "_ranked", ranked)
        monkeypatch.setattr(j, "_read", read)
        for _ in range(job.MAX_ATTEMPTS + 1):
            await j.run_once(None, None)
        return "acc-1" in raw.done

    assert asyncio.run(scenario()) is set_aside
