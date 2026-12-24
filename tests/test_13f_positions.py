"""Form 13F positions: summed per institution, measured per stock, stored newest quarters only, and turned into days to sell."""
from __future__ import annotations

import asyncio
import csv
import importlib.util
import io
import sys
import zipfile
from datetime import date, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Dict, List

import numpy as np
import pytest

from services.agents import price_features_job as pj
from shared.utils import crowding_drawdown as cd
from shared.utils import sec_holdings as sh
from shared.utils import structural_flows as flows

ROOT = Path(__file__).resolve().parents[1]


def _loader() -> Any:
    spec = importlib.util.spec_from_file_location("tradfi_sec_holdings", ROOT / "services/collector-tradfi/sec_holdings.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def _row(acc: str, cusip: str, shares: Any) -> Dict[str, str]:
    return {"ACCESSION_NUMBER": acc, "CUSIP": cusip, "SSHPRNAMT": str(shares), "PUTCALL": "", "SSHPRNAMTTYPE": "SH"}


def test_concentration_is_measured_over_every_holder() -> None:
    filings = {f"a{k}": str(k) for k in range(1, 12)}
    rows = [_row("a1", "C1", 30), _row("a1", "C1", 20)] + [_row(f"a{k}", "C1", 5) for k in range(2, 12)] + [_row("a3", "C2", 7), _row("a3", "C2", "nan")]
    q = sh.aggregate_13f(rows, filings, {"C1": "AAA", "C2": "BBB"})
    got = {t: rest for t, *rest in q.stocks()}
    assert got["AAA"][:2] == [11, 100.0]                          # one institution's two lines are one holding
    assert got["AAA"][2] == pytest.approx(0.70) and got["AAA"][3] == pytest.approx(2500 + 10 * 25)
    assert got["BBB"] == [1, 7.0, 1.0, 10_000.0]
    stored = [p for batch in q.positions(4) for p in batch]
    assert len(stored) == 12 and ("AAA", 1, 50.0) in stored and ("BBB", 3, 7.0) in stored


def test_a_quarter_with_no_matched_stock_is_empty() -> None:
    q = sh.aggregate_13f([_row("a1", "ZZ", 5)], {"a1": "1"}, {"C1": "AAA"})
    assert list(q.stocks()) == [] and list(q.positions(10)) == [] and q.filers == ["1"]


def test_every_shape_of_file_name_gives_its_quarter() -> None:
    assert sh.f13_period("x/2016q1_form13f.zip") == date(2015, 12, 31)
    assert sh.f13_period("x/2023q4_form13f.zip") == date(2023, 9, 30)
    assert sh.f13_period("x/01jan2024-29feb2024_form13f.zip") == date(2023, 12, 31)
    assert sh.f13_period("x/01mar2024-31may2024_form13f.zip") == date(2024, 3, 31)


def _zip(period: date) -> bytes:
    filed, reported = (period + timedelta(days=40)).strftime("%d-%b-%Y").upper(), period.strftime("%d-%b-%Y").upper()
    tables = {
        "SUBMISSION.tsv": [{"ACCESSION_NUMBER": f"a{k}", "CIK": f"000000{k}", "FILING_DATE": filed, "SUBMISSIONTYPE": "13F-HR",
                            "PERIODOFREPORT": reported} for k in (1, 2)],
        "COVERPAGE.tsv": [{"ACCESSION_NUMBER": f"a{k}", "AMENDMENTTYPE": "", "FILINGMANAGER_NAME": f"Fund {k}"} for k in (1, 2)],
        "INFOTABLE.tsv": [_row("a1", "C1", 60), _row("a2", "C1", 40)],
    }
    out = io.BytesIO()
    with zipfile.ZipFile(out, "w") as z:
        for name, rows in tables.items():
            text = io.StringIO()
            w = csv.DictWriter(text, list(rows[0]), delimiter="\t", lineterminator="\n")
            w.writeheader()
            w.writerows(rows)
            z.writestr(name, text.getvalue())
    return out.getvalue()


class _Response:
    def __init__(self, body: bytes) -> None:
        self.body = body
        self.content = self

    async def __aenter__(self) -> "_Response":
        return self

    async def __aexit__(self, *_: Any) -> bool:
        return False

    def raise_for_status(self) -> None:
        return None

    async def text(self, errors: str = "") -> str:
        return self.body.decode()

    async def iter_chunked(self, _size: int) -> Any:
        yield self.body


class _Db:
    def __init__(self) -> None:
        self.calls: List[tuple] = []

    async def query(self, sql: str, *_: Any) -> List[Dict[str, Any]]:
        return [{"cusip": "C1", "ticker": "AAA"}] if "cusip_tickers" in sql else []

    async def execute(self, sql: str, *args: Any) -> None:
        self.calls.append((sql, args))

    async def execute_many(self, sql: str, rows: List[tuple]) -> None:
        self.calls.append((sql, list(rows)))


def test_the_loader_keeps_positions_for_the_newest_quarters_and_totals_for_all(monkeypatch: pytest.MonkeyPatch) -> None:
    mod = _loader()
    names = ["2015q4", "2016q1", "2023q1", "2023q2", "2023q3", "2023q4"]
    page = "".join(f'<a href="/files/{n}_form13f.zip">x</a>' for n in names).encode()

    def get(url: str) -> _Response:
        return _Response(_zip(sh.f13_period(url)) if url.endswith(".zip") else page)

    async def no_wait() -> None:
        return None

    monkeypatch.setattr(mod, "sec_slot", no_wait)
    monkeypatch.setattr(mod, "_in_session", lambda: False)
    db = _Db()
    assert asyncio.run(mod.load_13f(SimpleNamespace(get=get), db)) == 5             # the quarter before F13_FIRST_PERIOD is not read
    totals = [r for sql, rows in db.calls if sql == mod._13F_SQL for r in rows]
    assert {r[0] for r in totals} == {sh.f13_period(f"{n}_form13f.zip") for n in names[1:]}
    assert totals[0][1:5] == ("AAA", 2, 100.0, 2) and totals[0][6] == 1.0 and totals[0][7] == pytest.approx(5200.0)
    held = [r for sql, rows in db.calls if sql == mod._13F_POSITION_SQL for r in rows]
    newest = sorted({r[0] for r in totals}, reverse=True)[:sh.F13_POSITION_QUARTERS]
    assert {r[0] for r in held} == set(newest) and (newest[0], "AAA", 1, 60.0) in held
    assert {args[0] for sql, args in db.calls if sql == mod._13F_PRUNE_SQL} == {newest[-1]}
    # A quarter is marked done only after everything it holds is stored.
    done = next(k for k, (sql, _) in enumerate(db.calls) if sql == mod._DONE_SQL)
    assert [sql for sql, _ in db.calls[:done]] == [mod._13F_FILER_SQL, mod._13F_POSITION_SQL, mod._13F_PRUNE_SQL, mod._13F_SQL]


def test_days_to_sell_survives_a_split() -> None:
    period, public = date(2026, 6, 30), date(2026, 8, 19)
    rows = [(period, "AAA", 100, 5e6, 8000, public)]
    assert flows.ownership_levels(rows, {"AAA": [(date(2026, 7, 20), 1e7)]}) == [("AAA", public, 0.5)]
    assert flows.ownership_levels(rows, {"AAA": []}) == []

    written: List[tuple] = []

    class Db:
        async def query(self, sql: str, *_: Any) -> List[Dict[str, Any]]:
            return [dict(zip(("period", "ticker", "holders", "shares", "filers", "public_day"), r)) for r in rows]

        async def execute_many(self, _sql: str, batch: List[tuple]) -> None:
            written.extend(batch)

    dates = [public + timedelta(days=k) for k in range(30)]
    # Bars are split-adjusted: after a later 10-for-1 the price is a tenth and the volume ten times, and the market value is the same.
    for price, volume in ((100.0, 1e5), (10.0, 1e6)):
        written.clear()
        full = np.ones((30, 1))
        u = pj.Universe(dates, ["AAA"], {"close": full * price, "volume": full * volume}, full * 1e9, full > 0, [29], {"AAA": [(date(2026, 7, 20), 1e7)]})
        asyncio.run(pj.PriceFeaturesJob(Db())._thirteen_f(u))
        assert [(r[2], r[3]) for r in written] == [("inst_days_adv_13f", 50.0)]     # half of $1bn, at $10m a day


def _names(rng: np.random.Generator, extra: float) -> Dict[str, cd.Name]:
    """Thin names are more crowded and fall further; `extra` is what crowding itself adds."""
    out = {}
    for k in range(900):
        volume, swing = float(rng.lognormal(17, 1)), float(rng.uniform(0.01, 0.05))
        days = 1e9 / volume * float(rng.lognormal(0, 1))
        out[f"T{k}"] = cd.Name(days, volume, swing, min(0.0, -4 * swing - extra * (days > 60) + float(rng.normal(0, 0.03))))
    return out


def test_the_trial_finds_crowding_and_not_just_thin_trading() -> None:
    rng = np.random.default_rng(7)
    days = [date(2017, 1, 3) + timedelta(days=91 * k) for k in range(36)]
    none = cd.judge([(d, cd.crowded_gap(_names(rng, 0.0))) for d in days])
    real = cd.judge([(d, cd.crowded_gap(_names(rng, 0.08))) for d in days])
    assert not none["passes"] and abs(none["mean_bps"]) < 60
    assert real["passes"] and real["mean_bps"] < -100
    assert cd.crowded_gap(dict(list(_names(rng, 0.0).items())[:200])) is None
    assert cd.judge([(days[0], -0.05)])["passes"] is False
    assert cd.worst_drawdown(100.0, [104.0, 91.0, 99.0]) == pytest.approx(-0.09) and cd.worst_drawdown(100.0, []) is None
    assert cd.worst_drawdown(100.0, [101.0]) == 0.0


def test_a_large_quarter_is_packed_in_parts_with_the_same_totals(monkeypatch) -> None:
    """On 24 Dec 2026 the collector restarted during this load. The parts keep a growing array from being copied whole."""
    rows = [_row(f"a{f}", f"C{c}", f * 10 + c) for f in range(1, 8) for c in range(1, 6)] * 2
    filings, tickers = {f"a{f}": str(f) for f in range(1, 8)}, {f"C{c}": f"T{c}" for c in range(1, 6)}
    whole = list(sh.aggregate_13f(rows, filings, tickers).positions(1000))
    monkeypatch.setattr(sh, "_F13_PART", 3)
    assert list(sh.aggregate_13f(rows, filings, tickers).positions(1000)) == whole
    assert len(whole[0]) == 35 and ("T5", 7, 150.0) in whole[0]
