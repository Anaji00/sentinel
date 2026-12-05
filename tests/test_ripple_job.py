"""The live ripple job: stored before any model is asked, one alert per name per day, a hard daily cap, hosted only, one attempt (5 Dec 2026)."""
import asyncio
import json
import math
from datetime import datetime, timedelta, timezone

from services.agents import ripple_job as rj
from shared.utils import ripple as rp

NOW = datetime(2026, 12, 4, 10, 0, tzinfo=timezone.utc)
TODAY = NOW.date()
LISTED = ["MU", "ORCL", "MSFT", "KO", "NVDA"]


class _Raw:
    def __init__(self, listed=True):
        self.kv, self.lists, self.hashes = {}, {}, {}
        if listed:
            self.kv[rj.factor_scores_key("monthly")] = json.dumps({t: {} for t in LISTED})

    async def get(self, k):
        return self.kv.get(k)

    async def set(self, k, v, nx=False, ex=None):
        if nx and k in self.kv:
            return None
        self.kv[k] = v
        return True

    async def incr(self, k):
        self.kv[k] = int(self.kv.get(k, 0)) + 1
        return self.kv[k]

    async def expire(self, k, s):
        return True

    async def lpush(self, k, v):
        self.lists.setdefault(k, []).insert(0, v)

    async def ltrim(self, k, a, b):
        return True

    async def hset(self, k, f, v):
        self.hashes.setdefault(k, {})[f] = v


def _row(day, headline, entity, tags):
    return {"day": day, "headline": headline, "entity": entity, "tags": tags, "score": 0.5}


class _Db:
    def __init__(self, bursts=("OPENAI",)):
        self.rows = []
        for k in range(1, 21):
            d = TODAY - timedelta(days=k)
            for name in bursts:
                self.rows.append(_row(d, f"{name} signs a cloud agreement {k}", name, ["orcl", "msft"]))
            self.rows += [_row(d, f"Coca-Cola opens a plant {k}-{j}", "KO", ["exposes:KO"]) for j in range(60)]
        for name in bursts:
            self.rows += [_row(TODAY, f"{name} trails revenue target, report {i} says", name, []) for i in range(14)]

    async def query(self, sql, *args):
        if sql == rj._NEWS_SQL:
            return [r for r in self.rows if r["day"] == args[0].date()]
        return []


class _Llm:
    def __init__(self, raw, boom=False):
        self.raw, self.boom, self.calls = raw, boom, []

    async def infer(self, system, user, schema, **kw):
        assert self.raw.lists[rj.ALERTS_KEY], "the alert is stored before the model is asked"
        self.calls.append(kw)
        if self.boom:
            raise RuntimeError("no capacity")
        quote = next(line[2:] for line in user.splitlines() if line.startswith("- "))
        return schema(links=[rp.Proposal(quote=quote, ticker="NVDA", relation="supplier", effect="hurt", mechanism="It sells what that spending pays for")])


def _job(monkeypatch, raw, db, capacity=True):
    async def has(*a, **k):
        return capacity

    monkeypatch.setattr(rj.hosted_llm, "has_capacity", has)
    return rj.RippleJob(db, raw)


def test_a_burst_is_stored_once_a_day_and_gets_one_hosted_attempt(monkeypatch):
    raw, db = _Raw(), _Db()
    job, llm = _job(monkeypatch, raw, db), _Llm(raw)

    async def run():
        return await job.run_once(llm, NOW), await job.run_once(llm, NOW + timedelta(minutes=15))

    first, second = asyncio.run(run())
    assert (first["new"], first["model_calls"], first["accepted"]) == (1, 1, 1) and (second["new"], second["model_calls"]) == (0, 0)
    stored = json.loads(raw.lists[rj.ALERTS_KEY][0])
    assert stored["anchor"] == "OPENAI" and stored["made_at"] == NOW.isoformat() and len(raw.lists[rj.ALERTS_KEY]) == 1
    assert llm.calls[0]["fallback_model"] is None and llm.calls[0]["max_retries"] == 1 and llm.calls[0]["model"].count("/") >= 1
    proposed = json.loads(raw.hashes[rj.PROPOSED_KEY][f"{TODAY.isoformat()}:OPENAI"])
    assert proposed["accepted"][0]["status"] == "probation"


def test_the_daily_cap_and_missing_quota_leave_the_rule_alert_standing(monkeypatch):
    names = tuple(f"NAME{i}CORP" for i in range(rj.DAILY_CAP + 2))
    raw, db = _Raw(), _Db(bursts=names)
    job, llm = _job(monkeypatch, raw, db), _Llm(raw)
    out = asyncio.run(job.run_once(llm, NOW))
    assert out["new"] == len(names) and out["model_calls"] == rj.DAILY_CAP == len(llm.calls)
    raw2 = _Raw()
    job2, llm2 = _job(monkeypatch, raw2, _Db(), capacity=False), _Llm(raw2)
    out2 = asyncio.run(job2.run_once(llm2, NOW))
    assert out2["new"] == 1 and llm2.calls == [] and rj.CALLS_KEY.format(day=TODAY.isoformat()) not in raw2.kv


def test_a_failed_call_is_not_retried_and_the_alert_remains(monkeypatch):
    raw, db = _Raw(), _Db()
    job, llm = _job(monkeypatch, raw, db), _Llm(raw, boom=True)
    out = asyncio.run(job.run_once(llm, NOW))
    assert out["new"] == 1 and out["accepted"] == 0 and len(llm.calls) == 1 and raw.lists[rj.ALERTS_KEY]


def test_without_ranked_stocks_nothing_runs(monkeypatch):
    raw = _Raw(listed=False)
    assert asyncio.run(_job(monkeypatch, raw, _Db()).run_once(_Llm(raw), NOW))["new"] == 0


def test_excess_history_needs_every_session():
    rows = [{"ticker": t, "day": f"2026-11-{d:02d}", "close": 100 + d + math.sin(d)} for d in range(1, 12) for t in ("SPY", "MU")]
    rows += [{"ticker": "ORCL", "day": "2026-11-01", "close": 1.0}]
    got = rj.excess_history(rows, 5)
    assert set(got) == {"MU"} and len(got["MU"]) == 5 and all(abs(x) < 1e-12 for x in got["MU"])
