"""The one-off 8-K gap backfill (26 Nov 2026: the host slept through 24-25 Nov). Archive only, never the live events table or Kafka: the
trader's 8-K veto and the filing extractor read rows by created_at, so a late row in `events` would move a veto and spend model calls."""
import asyncio
import pathlib
from datetime import datetime, timezone

from shared.utils import edgar_gap as eg

ROOT = pathlib.Path(__file__).resolve().parents[1]

IDX = """Description:           Daily Index of EDGAR Dissemination Feed by Form Type
Last Data Received:    Nov 24, 2026

Form Type   Company Name                                                  CIK         Date Filed  File Name
---------------------------------------------------------------------------------------------------------------------------------------------
4           SMITH JOHN                                                    1111111     20261124    edgar/data/1111111/0001111111-26-000001.txt
8-K         ACME CORP                                                     320193      20261124    edgar/data/320193/0000320193-26-000101.txt
8-K         TWO  SPACES  HOLDINGS INC                                     789019      20261124    edgar/data/789019/0000789019-26-000007.txt
8-K/A       ACME CORP                                                     320193      20261124    edgar/data/320193/0000320193-26-000102.txt
8-K12B      SUCCESSOR CO                                                  555         20261124    edgar/data/555/0000000555-26-000001.txt
424B2       BIG BANK                                                      70858       20261124    edgar/data/70858/0000070858-26-000009.txt
"""


def test_only_plain_8ks_are_taken_from_the_daily_index():
    got = eg.parse_form_index(IDX)
    assert got == {"320193": {"0000320193-26-000101"}, "789019": {"0000789019-26-000007"}}


def test_the_index_url_follows_the_quarter():
    from datetime import date
    assert eg.daily_index_url(date(2026, 11, 24)) == "https://www.sec.gov/Archives/edgar/daily-index/2026/QTR4/form.20261124.idx"
    assert "/QTR1/" in eg.daily_index_url(date(2027, 1, 4))


def _row(acc, hour, day=24):
    return (f"edgar8k:{acc}", datetime(2026, 11, day, hour, tzinfo=timezone.utc), "h", "s", ["filing"], "AAA",
            {"ticker": "AAA", "items": ["2.02"], "accession_number": acc})


def test_rows_already_stored_or_outside_the_window_or_not_in_the_index_are_dropped():
    since, until = datetime(2026, 11, 23, tzinfo=timezone.utc), datetime(2026, 11, 26, 5, tzinfo=timezone.utc)
    rows = [_row("a-1", 12), _row("a-2", 13), _row("a-3", 9, day=26), _row("a-4", 14), _row("a-1", 12)]
    out = eg.new_rows(rows, wanted={"a-1", "a-2", "a-3"}, stored={"a-2"}, since=since, until=until)
    assert [r[0] for r in out] == ["edgar8k:a-1"], "a-2 stored, a-3 after the window, a-4 not in the index, the repeat once"


def test_the_gap_code_writes_only_the_study_archive():
    """27 Nov (K4): the logic moved from the script into the collector module, which both use; the same guarantees are checked there."""
    job = (ROOT / "services" / "collector-filings" / "eight_k_gap.py").read_text(encoding="utf-8")
    script = (ROOT / "scripts" / "backfill_8k_gap.py").read_text(encoding="utf-8")
    assert "history._INSERT_SQL" in job, "the existing archive insert, not a new one"
    for src in (job, script):
        for forbidden in ("INSERT INTO events", "SentinelProducer", "producer.send", "ollama", "hosted_llm"):
            assert forbidden not in src
    assert "await sec_slot()" in job and "SEC_HEADERS" in script and "--apply" in script and "eight_k_gap.fill(" in script


def _gap_job():
    import importlib.util
    import sys
    sys.path.insert(0, str(ROOT / "services" / "collector-filings"))
    spec = importlib.util.spec_from_file_location("eight_k_gap_under_test", ROOT / "services" / "collector-filings" / "eight_k_gap.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class _Raw:
    def __init__(self):
        self.kv = {}

    async def get(self, k):
        return self.kv.get(k)

    async def set(self, k, v, **kw):
        self.kv[k] = v

    async def incr(self, k):
        self.kv[k] = int(self.kv.get(k, 0)) + 1
        return self.kv[k]

    async def expire(self, k, s):
        return True


def _check(job, monkeypatch, stored_count, fill_failed=0, raw=None, boom=False):
    wanted = {str(i): {f"acc-{i}"} for i in range(40)}
    filled = []

    async def index_for(session, headers, day, cik_ticker):
        if boom:
            raise RuntimeError("HTTP 403")
        return wanted

    async def stored(db, since):
        return {f"acc-{i}" for i in range(stored_count)}

    async def fill(*a, **kw):
        filled.append(kw.get("apply"))
        return {"written": 7, "failed": fill_failed, "rows": 7, "companies": 7, "listed": 40}

    monkeypatch.setattr(job, "index_for", index_for)
    monkeypatch.setattr(job, "stored_accessions", stored)
    monkeypatch.setattr(job, "fill", fill)
    from datetime import date
    out = asyncio.run(job.check_day(None, None, raw if raw is not None else _Raw(), {}, {}, {}, date(2026, 11, 24)))
    return out, filled


def test_a_normal_day_costs_one_index_request_and_fills_nothing(monkeypatch):
    out, filled = _check(_gap_job(), monkeypatch, stored_count=34)
    assert out["gap"] is False and filled == []


def test_a_holed_day_is_filled_once_and_then_left_alone(monkeypatch):
    job, raw = _gap_job(), _Raw()
    out, filled = _check(job, monkeypatch, stored_count=3, raw=raw)
    assert out["gap"] is True and filled == [True]
    again, filled_again = _check(job, monkeypatch, stored_count=3, raw=raw)
    assert again is None and filled_again == []


def test_a_refused_pass_is_not_marked_done_and_a_failing_day_is_parked(monkeypatch):
    job, raw = _gap_job(), _Raw()
    _check(job, monkeypatch, stored_count=3, fill_failed=job.MAX_FAILURES, raw=raw)
    assert not any("done" in k for k in raw.kv), "stopped on failures: not success"
    for _ in range(5):
        try:
            _check(job, monkeypatch, stored_count=3, raw=raw, boom=True)
        except RuntimeError:
            pass
    assert raw.kv["sentinel:filings:8k_gap:tries:2026-11-24"] == job.MAX_ATTEMPTS


def test_the_filings_collector_starts_the_check():
    assert "_eight_k_gap.gap_loop(" in (ROOT / "services" / "collector-filings" / "main.py").read_text(encoding="utf-8")
