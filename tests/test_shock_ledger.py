import asyncio
import json
from datetime import date, timedelta

from shared.utils import shock_ledger as sl

DAY = date(2026, 11, 20)


def series(daily_ret, n=80, last5=0.0, start=100.0):
    """n closes ending on DAY; alternating +/- daily_ret noise, then a 5-session move of `last5` in total."""
    out, px = [], start
    for i in range(n):
        d = DAY - timedelta(days=n - 1 - i)
        if i >= n - 5:
            px *= (1 + last5) ** (1 / 5)
        else:
            px *= 1 + (daily_ret if i % 2 else -daily_ret)
        out.append((d, px))
    return out


def test_window_move_needs_history_and_scales_by_daily_sd():
    assert sl.window_move(series(0.01, n=30), DAY) is None                                   # too short: skipped, never zero
    ret, z = sl.window_move(series(0.01, last5=0.10), DAY)
    assert abs(ret - 0.10) < 1e-9 and z > 3
    assert sl.window_move(series(0.0, last5=0.0), DAY) is None                               # flat: no sd, no z


def test_payload_records_a_catch_up_with_provenance_and_emits_nothing():
    closes = {"SRC": series(0.01, last5=0.12), "LAG": series(0.01, last5=0.0), "FAR": series(0.01, last5=0.0)}
    peers = [("SRC", "LAG", 0.9, "250 bars")]
    out = sl.build_payload(DAY, peers, {}, closes)
    assert out["emitted"] is False and out["links"] == {"peer_of": 2, "customer_link": 0, "commodity_link": 0}
    assert [s["ticker"] for s in out["shocks"]] == ["SRC"]
    sig = out["signals"]
    assert [s["ticker"] for s in sig] == ["LAG"] and sig[0]["gap"] > 0
    assert sig[0]["paths"][0]["path"] == ["SRC", "LAG"] and sig[0]["paths"][0]["provenance"] == ["250 bars"]
    json.dumps(out)                                                                           # a plain dict: the pool's jsonb codec encodes it


def test_stale_bars_are_skipped_and_counted():
    stale = [(d - timedelta(days=8), c) for d, c in series(0.01, n=90, last5=0.30)]            # a 30% "move" in bars that ended 8 days before `day`
    assert sl.window_move(stale, DAY) is None
    fresh = series(0.01, last5=0.0)
    old = [(d - timedelta(days=4), c) for d, c in series(0.01, last5=0.30)]                    # 4 sessions behind the others: stale
    out = sl.build_payload(DAY, [("OLD", "LAG", 0.9, "w")], {}, {"OLD": old, "LAG": fresh, "ALSO": fresh})
    assert out["skipped_stale"] == 1 and out["shocked_total"] == 0 and out["signals"] == []


def test_each_signal_records_its_sign_relationship():
    closes = {"SRC": series(0.01, last5=0.08), "SAME": series(0.01, last5=0.005), "OPP": series(0.01, last5=-0.04), "FLAT": series(0.01, last5=0.0)}
    peers = [("SRC", "SAME", 0.9, "w"), ("SRC", "OPP", 0.9, "w"), ("SRC", "FLAT", 0.9, "w")]
    by = {s["ticker"]: s for s in sl.build_payload(DAY, peers, {}, closes)["signals"]}
    assert by["SAME"]["same_direction"] is True and by["SAME"]["overshoot_opposite"] is False      # moved the right way, not far enough
    assert by["OPP"]["same_direction"] is False and by["OPP"]["realized"] < 0 < by["OPP"]["implied"]   # moved the other way
    assert by["OPP"]["overshoot_opposite"] == (abs(by["OPP"]["realized"]) > by["OPP"]["implied"])
    assert by["FLAT"]["same_direction"] is False and by["FLAT"]["overshoot_opposite"] is False     # did not move: neither
    assert sl.sign_flags(0.02, -0.03) == (False, True)                                             # opposite and larger than the implied size
    assert sl.sign_flags(0.02, -0.01) == (False, False)                                            # opposite but smaller than the implied size
    assert sl.sign_flags(-0.02, -0.03) == (True, False)


def test_customer_link_reaches_the_supplier_and_a_name_that_already_moved_is_not_a_signal():
    closes = {"CUST": series(0.01, last5=-0.15), "SUPP": series(0.01, last5=0.0), "DONE": series(0.01, last5=-0.10)}
    cust = {"SUPP": [(date(2026, 2, 1), "CUST", 40.0)], "DONE": [(date(2026, 2, 1), "CUST", 40.0)]}
    out = sl.build_payload(DAY, [], cust, closes)
    assert out["links"]["customer_link"] == 2
    names = [s["ticker"] for s in out["signals"]]
    assert "SUPP" in names and "DONE" not in names                                            # DONE already absorbed an equal-sign move
    assert sl.build_payload(DAY, [], {}, {"X": series(0.01)})["signals"] == []                # no shock, no signal


def test_job_writes_once_a_day_counts_failure_and_never_reaches_the_broker():
    from services.agents import shock_ledger_job as job

    class Db:
        def __init__(self, fail=False):
            self.rows, self.fail = {}, fail

        async def query(self, sql, *a):
            if "customer_links" in sql or "commodity_prices" in sql:          # 30 Nov 2026: the job also reads commodity series
                return []
            return [{"ticker": t, "day": d, "close": c} for t, s in {"SRC": series(0.01, last5=0.12), "LAG": series(0.01)}.items() for d, c in s]

        async def query_one(self, sql, *a):
            if "max(day)" in sql:
                return {"d": DAY}                                                                  # the last completed session: Friday
            return {"n": int((a[0], a[1]) in self.rows)}

        async def execute(self, sql, day, kind, payload):
            assert isinstance(payload, dict)
            if self.fail:
                raise RuntimeError("db down")
            self.rows[(day, kind)] = payload

    class Neo:
        async def query(self, cypher, params=None):
            assert "MERGE" not in cypher.upper() and "CREATE" not in cypher.upper() and "SET " not in cypher.upper()   # read only
            return [{"src": "SRC", "dst": "LAG", "rho": 0.9, "window": "250_bars"}]

    db = Db()
    j = job.ShockLedgerJob(db, None, neo=Neo())
    first = asyncio.run(j.run_once(DAY))
    assert first["recorded"] == 1 and list(k for _, k in db.rows) == ["shock_catch_up"]
    assert asyncio.run(j.run_once(DAY))["recorded"] == 0
    saturday, sunday = DAY + timedelta(days=1), DAY + timedelta(days=2)
    assert asyncio.run(j.run_once(saturday))["recorded"] == 0 and asyncio.run(j.run_once(sunday))["recorded"] == 0   # weekend runs are Friday's row
    assert list(db.rows) == [(DAY, "shock_catch_up")]
    fresh = Db()
    assert asyncio.run(job.ShockLedgerJob(fresh, None, neo=Neo()).run_once(saturday))["day"] == DAY.isoformat()   # a Saturday run records Friday, once
    bad = asyncio.run(job.ShockLedgerJob(Db(fail=True), None, neo=Neo()).run_once(DAY))
    assert bad["recorded"] == 0 and bad["failed"] == 1                                        # counted, not reported as success
    src = open(job.__file__, encoding="utf-8").read().lower()
    assert "submit_order" not in src and "broker" not in src
