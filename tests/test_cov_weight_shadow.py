import asyncio
import json
from datetime import date, timedelta

import numpy as np

from shared.utils import cov_weight_shadow as cw

DAY = date(2026, 11, 25)
LONGS = [f"L{i}" for i in range(6)]
SHORTS = [f"S{i}" for i in range(6)]


def closes(names, n=140, short_history=(), stale=()):
    rng = np.random.default_rng(3)
    out = {}
    for k, name in enumerate(names):
        vol = 0.005 + 0.004 * (k % 4)                                              # different risks, so the weights differ from equal
        px = 100 * np.cumprod(1 + rng.normal(0, vol, n))
        rows = [(DAY - timedelta(days=n - 1 - i), float(p)) for i, p in enumerate(px)]
        if name in short_history:
            rows = rows[-50:]
        if name in stale:
            rows = rows[:-3]
        out[name] = rows
    return out


def test_picks_sides_and_leg_gross_are_unchanged_and_weights_stay_in_bounds():
    out = cw.build_record(DAY, LONGS, SHORTS, closes(LONGS + SHORTS))
    w = out["weights"]
    assert set(w) == set(LONGS + SHORTS)
    assert all(w[n][1] > 0 for n in LONGS) and all(w[n][1] < 0 for n in SHORTS)            # no pick changes side or drops
    for names, sign in ((LONGS, 1), (SHORTS, -1)):
        assert abs(sum(w[n][1] for n in names) - sign * 0.5) < 1e-5 and abs(sum(w[n][0] for n in names) - sign * 0.5) < 1e-5            # stored to 6 decimals
        share = 0.5 / len(names)
        assert all(0.5 * share - 1e-6 <= abs(w[n][1]) <= 2.0 * share + 1e-6 for n in names)
    assert out["half_l1_distance"] > 0 and out["exante_daily_vol"]["cov"] <= out["exante_daily_vol"]["equal"] + 1e-12
    assert out["applied"] is False
    json.dumps(out)


def test_a_name_without_full_history_keeps_the_equal_share_and_is_listed():
    out = cw.build_record(DAY, LONGS, SHORTS, closes(LONGS + SHORTS, short_history=("L0",), stale=("S1",)))
    assert out["without_history"] == ["L0", "S1"] and out["eligible"] == 10
    assert out["relative"]["L0"] == 1.0 and out["relative"]["S1"] == 1.0                    # neutral, never guessed
    assert abs(sum(out["weights"][n][1] for n in LONGS) - 0.5) < 1e-6


def test_too_few_eligible_names_records_nothing():
    c = closes(LONGS + SHORTS, short_history=tuple(LONGS))
    assert cw.build_record(DAY, LONGS, SHORTS, c) is None


def test_job_writes_once_per_session_counts_failures_and_never_reaches_the_broker():
    from services.agents import cov_weight_shadow as job

    data = closes(LONGS + SHORTS)

    class Raw:
        async def get(self, k):
            return json.dumps({"rebalanced_on": "2026-10-29", "long": LONGS, "short": SHORTS})

    class Db:
        def __init__(self, fail=False):
            self.rows, self.fail = {}, fail

        async def query(self, sql, *a):
            return [{"ticker": t, "day": d, "close": c} for t, rows in data.items() for d, c in rows]

        async def query_one(self, sql, *a):
            if "max(day)" in sql:
                return {"d": DAY}
            return {"n": int((a[0], a[1]) in self.rows)}

        async def execute(self, sql, day, kind, payload):
            assert isinstance(payload, dict)
            if self.fail:
                raise RuntimeError("db down")
            self.rows[(day, kind)] = payload

    db = Db()
    j = job.CovWeightShadow(db, Raw())
    assert asyncio.run(j.run_once(DAY))["recorded"] == 1 and list(db.rows) == [(DAY, "cov_weights")]
    assert asyncio.run(j.run_once(DAY + timedelta(days=2)))["recorded"] == 0               # a weekend run is the same session
    bad = asyncio.run(job.CovWeightShadow(Db(fail=True), Raw()).run_once(DAY))
    assert bad["recorded"] == 0 and bad["failed"] == 1
    src = open(job.__file__, encoding="utf-8").read().lower()
    assert "submit_order" not in src and "broker" not in src
