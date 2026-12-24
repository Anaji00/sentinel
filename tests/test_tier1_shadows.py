"""Tier 1 record-only items: persisted chain fields (Q2), interaction-term shadow (Q3), hierarchical hit-rate shadow (Q4)."""
import asyncio
import json
import math
import sys
from datetime import date, timedelta
from pathlib import Path

import pytest

from services.agents.interaction_shadow import InteractionShadow
from shared.db.migrate import MIGRATIONS
from shared.utils import interaction_shadow as ish
from shared.utils import reaction_study as rs

ROOT = Path(__file__).resolve().parents[1]
DAY = date(2026, 11, 20)


# -- Q2: the chain fields are stored -------------------------------------------------------------------------------------


def test_migration_adds_every_new_chain_column_and_the_row_fills_them():
    mig = next(m for m in MIGRATIONS if m["version"] == "0103_option_chain_daily_surface")
    sys.path.insert(0, str(ROOT / "services" / "collector-tradfi"))
    import cboe_chains as cc

    for col in ("net_gex", "gamma_flip", "risk_reversal_25d", "butterfly_25d", "net_charm", "vrp"):
        assert f"ADD COLUMN IF NOT EXISTS {col}" in mig["sql"]
        assert col in cc.UPSERT_SQL
    s = {"day": DAY, "call_volume": 1, "put_volume": 1, "call_oi": 1, "put_oi": 1, "pcr_volume": 1, "pcr_oi": 1, "iv30": 0.3,
         "atm_iv": 0.3, "skew_25d": 0.02, "expiry_days": 30, "contracts": 100, "spot": 10.0, "net_gex": -5.0,
         "gamma_flip": 9.0, "risk_reversal_25d": -0.02, "butterfly_25d": 0.01, "net_charm": 3.0, "vrp": 0.05}
    r = cc.row("XYZ", s)
    assert len(r) == cc.UPSERT_SQL.count("$") and r[-12:-6] == (-5.0, 9.0, -0.02, 0.01, 3.0, 0.05)      # 30 Nov 2026: six surface columns now follow these


def test_rv20_is_a_fraction_and_none_when_thin():
    sys.path.insert(0, str(ROOT / "services" / "collector-tradfi"))
    import cboe_chains as cc

    class Db:
        def __init__(self, closes):
            self.closes = closes

        async def query(self, sql, *args):
            return [{"close": c} for c in self.closes]                  # newest first, as the SQL returns them

    closes = [100.0 * (1 + 0.01 * ((-1) ** i)) for i in range(21)]
    v = asyncio.run(cc.rv20(Db(closes), "XYZ", DAY))
    assert v is not None and 0.05 < v < 0.5
    assert asyncio.run(cc.rv20(Db(closes[:3]), "XYZ", DAY)) is None


# -- Q3: interaction-term shadow -----------------------------------------------------------------------------------------


def test_pure_helpers():
    assert ish.signed_residual(-0.02, 3.0) == -3.0 and ish.signed_residual(0.02, 3.0) == 3.0
    assert ish.signed_residual(0.0, 3.0) is None and ish.signed_residual(None, 3.0) is None
    rows = [(DAY - timedelta(days=i), 100.0 + i, 100.0 + i) for i in range(6, 0, -1)]
    on, multi = ish.overnight_and_multiday(rows)
    assert on is not None and multi is not None
    assert ish.overnight_and_multiday(rows[-1:]) == (None, None)
    assert ish.forward_return([1.0] * 4, 1.0) is None
    assert ish.forward_return([1, 1, 1, 1, math.e], 1.0) == pytest.approx(1.0)
    assert ish.rank_ic([1, 2, 3, 4, 5, 6, 7, 8], [2, 4, 6, 8, 10, 12, 14, 16]) == pytest.approx(1.0)
    assert ish.rank_ic([1, 2, 3], [1, 2, 3]) is None                          # too few names
    assert ish.rank_ic([1.0] * 10, list(range(10))) is None                    # a constant is not a signal


def test_terms_keep_missing_as_none():
    t = ish.term_row(residual_z=-2.0, has_catalyst=False, net_gex=None, in_blackout=None, overnight=None, multiday=None,
                     filing_change=None, insider_npr=None)
    assert t["liquidity_dislocation"] == pytest.approx(2.0) and t["catalyst_drift"] is None
    assert t["insider_contrarian"] is None and t["supply_chain_lag"] is None


def test_grade_is_within_side():
    terms = {f"T{i}": {"liquidity_dislocation": float(i), "catalyst_drift": None, "insider_contrarian": None,
                       "supply_chain_lag": None} for i in range(20)}
    fwd = {f"T{i}": 0.01 * i for i in range(20)}
    sides = {f"T{i}": 1 if i < 10 else -1 for i in range(20)}
    g = ish.grade(terms, fwd, sides)["liquidity_dislocation"]
    assert g["n"] == 20 and g["n_long"] == 10 and g["ic_long"] == pytest.approx(1.0) and g["ic"] == pytest.approx(1.0)
    assert ish.grade(terms, fwd, sides)["catalyst_drift"]["ic"] is None
    assert ish.grade(terms, fwd, {})["liquidity_dislocation"]["ic"] is None          # unknown side is not graded


def test_a_term_that_only_tracks_the_side_scores_nothing():
    import random

    rng = random.Random(7)
    names = [f"T{i}" for i in range(80)]
    sides = {t: 1 if i < 40 else -1 for i, t in enumerate(names)}
    # raw forward returns follow the side (longs rose, shorts fell) and the term IS the side, with a little jitter
    fwd = {t: 0.02 * sides[t] + rng.gauss(0, 0.01) for t in names}
    terms = {t: {"liquidity_dislocation": sides[t] + rng.gauss(0, 0.001), "catalyst_drift": None,
                 "insider_contrarian": None, "supply_chain_lag": None} for t in names}
    pooled = ish.rank_ic([terms[t]["liquidity_dislocation"] for t in names], [fwd[t] for t in names])
    assert pooled > 0.6                                             # the old pooled grade would have called this skill
    g = ish.grade(terms, fwd, sides)["liquidity_dislocation"]
    assert abs(g["ic"]) < 0.3 and abs(g["ic_long"]) < 0.4 and abs(g["ic_short"]) < 0.4


class FakeRedis:
    def __init__(self, book):
        self.raw = self
        self.book = book

    async def get(self, key):
        return json.dumps(self.book).encode()


class FakeDb:
    def __init__(self, names, fail=()):
        self.names = names
        self.rows = {}                       # (day, kind) -> payload
        self.fail = set(fail)
        self.executed = []

    async def query_one(self, sql, *args):
        if "max(day)" in sql:
            return {"d": DAY}
        if "count(*)" in sql:
            return {"n": 1 if (args[0], args[1]) in self.rows else 0}
        if "shock_catch_up" in sql:
            return {"payload": {"signals": [{"ticker": self.names[0], "gap": 0.025}]}}
        return None

    async def query(self, sql, *args):
        for key in self.fail:
            if key in sql:
                raise RuntimeError("boom")
        names = args[0]
        if "FROM correlations" in sql:
            return [{"ticker": names[0], "rule_id": "DIVERGENCE_UNEXPLAINED", "ret": -0.03, "z": 3.0}]
        if "option_chain_daily" in sql:
            return [{"ticker": names[0], "net_gex": 1e6}]
        if "earnings_estimates" in sql:
            return [{"ticker": names[0], "report_date": DAY + timedelta(days=20)}]
        if "stock_features_daily" in sql:
            return [{"ticker": names[0], "feature": "ins_npr_182", "value": 0.8}]
        if "book_shadow_ledger t" in sql:
            return [{"day": d, "payload": p} for (d, k), p in self.rows.items() if k == "interaction_terms"
                    and (d, "interaction_ic") not in self.rows]
        if "FROM daily_bars" in sql and "day >" in sql and "<= $2::date + 21" in sql:
            sig = args[1]
            return [{"ticker": t, "day": sig + timedelta(days=i), "close": 100.0 + i * (k + 1) * 0.1}
                    for k, t in enumerate(names) for i in range(1, 8)]
        if "FROM daily_bars" in sql:
            sig = args[1]
            out = []
            for k, t in enumerate(names):
                for i in range(6, -1, -1):
                    out.append({"ticker": t, "day": sig - timedelta(days=i), "open": 100.0, "close": 100.0 + 0.1 * (6 - i)})
            return out
        return []

    async def execute(self, sql, day, kind, payload):
        self.rows[(day, kind)] = payload
        self.executed.append(kind)


def _book(n=12):
    longs = [f"L{i}" for i in range(n // 2)]
    shorts = [f"S{i}" for i in range(n // 2)]
    return {"long": longs, "short": shorts, "rebalanced_on": "2026-11-02"}, longs + shorts


def test_job_records_terms_once_and_emits_nothing():
    book, names = _book()
    db = FakeDb(sorted(names))
    job = InteractionShadow(db, FakeRedis(book))
    out = asyncio.run(job.run_once())
    assert out["recorded"] == 1 and out["day"] == DAY.isoformat()
    payload = db.rows[(DAY, "interaction_terms")]
    assert payload["emitted"] is False and payload["names"] == 12 and set(payload["terms"]) == set(names)
    assert payload["gex_known"] == 1                                          # eleven names had no gamma, and the row says so
    first = sorted(names)[0]
    assert payload["terms"][first]["liquidity_dislocation"] is not None
    assert payload["terms"][first]["supply_chain_lag"] == pytest.approx(1.0 * 0.025 / 0.05)
    other = sorted(names)[1]
    assert payload["terms"][other]["supply_chain_lag"] is None and payload["coverage"]["supply_chain_lag"] == 1
    assert asyncio.run(job.run_once())["recorded"] == 0                       # idempotent per day
    assert db.executed.count("interaction_terms") == 1


def test_a_term_uses_only_what_was_known_at_the_close_its_return_starts_from():
    """24 Dec 2026: a row written the next day read divergences found after the close, which are made of the very move the term is graded on."""
    from services.agents import interaction_shadow as job_module

    seen = {}

    class Db(FakeDb):
        async def query(self, sql, *args):
            seen[sql] = args
            return await super().query(sql, *args)

    book, names = _book()
    db = Db(sorted(names))
    assert asyncio.run(InteractionShadow(db, FakeRedis(book)).run_once())["recorded"] == 1
    cut = seen[job_module._DIVERGENCE_SQL][1]
    assert cut == job_module.session_close(DAY) and (cut.hour, cut.minute) == (16, 0) and cut.utcoffset() is not None
    assert "detected_at <= $2::timestamptz" in job_module._DIVERGENCE_SQL and "NOW()" not in job_module._DIVERGENCE_SQL
    assert seen[job_module._EARNINGS_SQL][1] == DAY and "snap_day <= $2" in job_module._EARNINGS_SQL
    assert db.rows[(DAY, "interaction_terms")]["known_by"] == "session_close"
    assert job_module.session_close(date(2026, 11, 27)).hour == 13                 # the half day after Thanksgiving


def test_a_failed_read_records_nothing_and_the_next_pass_succeeds():
    book, names = _book()
    db = FakeDb(sorted(names), fail=("option_chain_daily",))
    job = InteractionShadow(db, FakeRedis(book))
    out = asyncio.run(job.run_once())
    assert out["recorded"] == 0 and "gex" in out["why"] and (DAY, "interaction_terms") not in db.rows
    db.fail.clear()                                                  # the source is back on the next hourly pass
    assert asyncio.run(job.run_once())["recorded"] == 1 and (DAY, "interaction_terms") in db.rows


def test_grading_without_a_market_window_is_skipped_not_unadjusted():
    book, names = _book()
    db = FakeDb(sorted(names))
    job = InteractionShadow(db, FakeRedis(book))
    real = db.query

    async def no_spy(sql, *args):
        rows = await real(sql, *args)
        return [r for r in rows if r.get("ticker") != "SPY"]

    db.query = no_spy
    asyncio.run(job.run_once())
    assert (DAY, "interaction_ic") not in db.rows


def test_no_book_records_nothing():
    out = asyncio.run(InteractionShadow(FakeDb([]), FakeRedis({})).run_once())
    assert out["recorded"] == 0


def test_grading_waits_for_the_forward_window_then_writes_once():
    book, names = _book()
    db = FakeDb(sorted(names))
    job = InteractionShadow(db, FakeRedis(book))
    asyncio.run(job.run_once())                             # records the day's terms
    out = asyncio.run(job.run_once())                       # the fake already holds the forward sessions, so the next pass grades
    assert out["graded"] == 1 and (DAY, "interaction_ic") in db.rows
    assert db.rows[(DAY, "interaction_ic")]["forward_sessions"] == ish.FORWARD_SESSIONS
    assert db.rows[(DAY, "interaction_ic")]["adjusted_for_market"] is True and db.rows[(DAY, "interaction_ic")]["within_side"] is True
    assert asyncio.run(job.grade_due(DAY)) == 0


# -- Q4: hierarchical shadow ------------------------------------------------------------------------------------------------


def test_parent_of_family():
    assert rs.parent_of_family("earnings_reaction_up_small") == ("earnings", "earnings_reaction_up")
    assert rs.parent_of_family("earnings_reaction_up_large") == ("earnings", "earnings_reaction_up")
    assert rs.parent_of_family("zone_escalation") == ("zone", "zone_escalation")


def _cell(fam, hz, hit, units, val):
    return {"family": fam, "horizon": hz, "hit_rate": hit, "units": units, "validation_mean": val}


def test_shrinkage_comparison_is_read_only_and_reports_both_rankings():
    cells = []
    for i, fam in enumerate(["a_x_small", "a_x_large", "b_y_small", "b_y_large", "c_z_small", "c_z_large", "d_w_small",
                             "d_w_large", "e_v_small", "e_v_large"]):
        cells.append(_cell(fam, "1d", 0.5 + 0.03 * i, 40 + i, 0.001 * i))
    rep = rs.shrinkage_comparison(cells)
    assert rep["cells"] == 10 and rep["ic_flat"] is not None and rep["ic_hierarchical"] is not None
    assert rs.shrunk_hit_rate(0.6, 40) == pytest.approx((24 + 5) / 50)             # the live function is untouched
    assert rs.shrinkage_comparison([_cell("a_b", "1d", None, 5, 0.1)])["cells"] == 0


def test_signal_engine_records_the_comparison_without_touching_live_evidence():
    from services.agents import signal_engine as se

    class Raw:
        def __init__(self):
            self.set_calls = []

        async def set(self, key, value, ex=None):
            self.set_calls.append((key, json.loads(value), ex))

    class R:
        raw = Raw()

    eng = se.SignalEngine.__new__(se.SignalEngine)
    eng.redis = R()
    eng._cells = {(f"f{i}_x_{'small' if i % 2 else 'large'}", "1d"): _cell(f"f{i}_x_{'small' if i % 2 else 'large'}", "1d", 0.5 + 0.02 * i, 30 + i, 0.001 * i)
                  for i in range(10)}
    asyncio.run(eng._shrinkage_shadow())
    key, body, ex = R.raw.set_calls[0]
    assert key == se.HIER_SHADOW_KEY and body["cells"] == 10 and ex == 14 * 86400


# -- R1: a refused Cboe pass is counted and does not close the day -------------------------------------------------------


def test_day_is_done_needs_half_the_names_or_the_attempt_cap():
    sys.path.insert(0, str(ROOT / "services" / "collector-tradfi"))
    import cboe_chains as cc

    assert cc.day_is_done(339, 678, 1) is True and cc.day_is_done(338, 678, 1) is False
    assert cc.day_is_done(0, 678, 1) is False and cc.day_is_done(0, 678, cc.MAX_ATTEMPTS) is True
    assert cc.day_is_done(0, 0, 1) is False


def test_a_503_pass_is_counted_and_writes_nothing(monkeypatch):
    sys.path.insert(0, str(ROOT / "services" / "collector-tradfi"))
    import cboe_chains as cc
    from shared.utils import quiet_failures as qf

    class Resp:
        status = 503

        async def __aenter__(self):
            return self

        async def __aexit__(self, *a):
            return False

    class Session:
        def get(self, *a, **k):
            return Resp()

    class Raw:
        async def smembers(self, key):
            return [b"AAA", b"BBB", b"CCC"]

        async def zrevrange(self, *a):
            return []

    async def fake_db():
        class Db:
            async def execute(self, *a):
                raise AssertionError("nothing should be written")

        return Db()

    monkeypatch.setattr(cc, "get_timescale", fake_db)
    monkeypatch.setattr(cc, "REQUEST_GAP_SEC", 0)
    before = qf._COUNTS.get("collector.tradfi.cboe_chains.http", 0)
    written, total = asyncio.run(cc.run_once(Session(), Raw(), DAY))
    assert (written, total) == (0, 3)
    assert qf._COUNTS.get("collector.tradfi.cboe_chains.http", 0) == before + 3
    assert cc.day_is_done(written, total, 1) is False


def test_a_source_that_refuses_every_name_stops_the_pass_early(monkeypatch):
    """25 Nov 2026: Cloudflare answered 403 to every chain request; three full passes sent about 2,000 refused requests."""
    sys.path.insert(0, str(ROOT / "services" / "collector-tradfi"))
    import cboe_chains as cc

    asked = []

    class Resp:
        status = 403

        async def __aenter__(self):
            return self

        async def __aexit__(self, *a):
            return False

    class Session:
        def get(self, url, **k):
            asked.append(url)
            return Resp()

    class Raw:
        async def smembers(self, key):
            return [f"N{i}".encode() for i in range(200)]

        async def zrevrange(self, *a):
            return []

    async def fake_db():
        return object()

    monkeypatch.setattr(cc, "get_timescale", fake_db)
    monkeypatch.setattr(cc, "REQUEST_GAP_SEC", 0)
    with pytest.raises(cc.SourceRefused) as stop:
        asyncio.run(cc.run_once(Session(), Raw(), DAY))
    assert len(asked) == cc.REFUSAL_STREAK and (stop.value.written, stop.value.total) == (0, 200)
