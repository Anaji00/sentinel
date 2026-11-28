"""K8 and layer-audit R10 (27 Nov 2026). 424B3 and 424B5 are kept but tagged low_value (collector part only: nothing is skipped or rescored). A
Cboe refusal closed the day with nothing in source health to show it; it is now recorded and shown. The block is not worked around."""
import asyncio
import pathlib

from shared.utils import filing_forms as ff
from shared.utils import source_refusal as sr

ROOT = pathlib.Path(__file__).resolve().parents[1]


def test_424b3_and_424b5_are_tagged_and_424b4_and_8k_are_not():
    for form in ("424B3", "424B5", " 424b5 "):
        assert ff.value_tags(form) == ["low_value"] and not ff.is_low_value_form(form), "tagged, never skipped"
    for form in ("424B4", "8-K", "S-1", "SC 13D", "4", "", None):
        assert ff.value_tags(form) == []


def test_both_filing_pollers_add_the_tags():
    for rel in ("services/collector-filings/main.py", "services/collector-filings/edgar_firehose.py"):
        assert "*value_tags(form)" in (ROOT / rel).read_text(encoding="utf-8"), rel


class _Raw:
    def __init__(self, fail=False):
        self.h, self.fail = {}, fail

    async def hset(self, key, field, value):
        if self.fail:
            raise ConnectionError("down")
        self.h.setdefault(key, {})[field] = value

    async def hdel(self, key, field):
        self.h.get(key, {}).pop(field, None)

    async def hgetall(self, key):
        return {k.encode(): v.encode() for k, v in self.h.get(key, {}).items()}


def test_a_refusal_is_recorded_shown_and_cleared():
    raw = _Raw()
    asyncio.run(sr.record_refusal(raw, "cboe_chains", day="2026-11-27", status=403, written=0, total=600))
    (r,) = asyncio.run(sr.refusals(raw))
    assert r["source"] == "cboe_chains" and r["status"] == 403 and r["written"] == 0 and r["total"] == 600 and r["at"]
    merged = sr.merge_into_report({"counts": {"ok": 2}, "sources": [{"source": "x", "status": "ok"}]}, [r])
    assert merged["counts"] == {"ok": 2, "refused": 1} and merged["sources"][0]["status"] == "refused"
    assert "403" in merged["sources"][0]["reason"] and "0 of 600" in merged["sources"][0]["reason"]
    asyncio.run(sr.clear_refusal(raw, "cboe_chains"))
    assert asyncio.run(sr.refusals(raw)) == []


def test_a_refusal_shows_even_before_the_health_report_exists_and_never_raises():
    merged = sr.merge_into_report({"generated_at": None, "counts": {}, "sources": []}, [{"source": "cboe_chains", "status": 403, "day": "d",
                                                                                          "written": 1, "total": 2, "at": "t"}])
    assert merged["sources"][0]["source"] == "cboe_chains"
    asyncio.run(sr.record_refusal(_Raw(fail=True), "cboe_chains", day="d", status=403, written=0, total=1))
    assert asyncio.run(sr.refusals(None)) == []
    assert sr.merge_into_report({"counts": {}, "sources": []}, []) == {"counts": {}, "sources": []}


def test_the_collector_records_and_clears_and_the_route_shows_it():
    cboe = (ROOT / "services/collector-tradfi/cboe_chains.py").read_text(encoding="utf-8")
    assert "record_refusal(raw" in cboe and "clear_refusal(raw" in cboe
    assert "except SourceRefused as refusal:" in cboe and "await raw.set(DONE_KEY, day.isoformat()" in cboe, "the day is still closed: no retry"
    route = (ROOT / "services/api_gateway/routes/system.py").read_text(encoding="utf-8")
    assert "merge_into_report(" in route
