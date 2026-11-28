"""26 Nov 2026: the weekly portfolio lab (hours long) ran before the scores were published, so no scores appeared and the trader stayed halted while it ran. The night's report
and scores are now written first; the lab runs after, and its failure never loses them.

These tests run run_once and record the order of its steps (27 Nov 2026; they replace assertions on the source text)."""
import asyncio

import pytest

from services.agents import factor_engine as fe
from shared.utils.auto_trade import MIN_SCORES_TO_REBUILD
from shared.utils.signal_store import FACTOR_REPORT_KEY, FACTOR_SCORES_KEY


def _engine(monkeypatch, n_scores: int, lab_fails: bool = False):
    calls: list = []
    seen: dict = {}

    class Raw:
        async def get(self, key):
            return None

        async def set(self, key, value, ex=None, nx=False):
            calls.append(f"set {key}")
            return True

    class Db:
        async def execute(self, *a, **k):
            calls.append("archive")

        async def query(self, *a, **k):
            return []

    eng = fe.FactorEngine(Db(), Raw())

    def step(name, value=None):
        async def run(*a, **k):
            calls.append(name)
            return value
        return run

    async def lab(panel, model_name, horizon_models=None):
        calls.append("lab")
        seen.update(monthly=model_name, other=horizon_models)
        if lab_fails:
            raise RuntimeError("lab ran out of memory")

    monkeypatch.setattr(eng, "_panel", step("panel", object()))
    monkeypatch.setattr(eng, "_incumbents", step("incumbents", {}))
    monkeypatch.setattr(eng, "_equity_regime", step("gauge"))
    monkeypatch.setattr(eng, "_return_clusters", step("themes"))
    monkeypatch.setattr(eng, "_keep_and_grade", step("keep"))
    monkeypatch.setattr(eng, "_portfolio_lab", lab)
    result = {"as_of": "2026-11-25", "universe": 9000, "tradable": 4000, "trading_days": 900, "primary_horizon": "monthly",
              "scores": {f"T{i}": 0.1 for i in range(n_scores)},
              "horizons": {h: {"chosen": f"{h}_model", "models": [], "scores": {"A": 0.5}} for h in ("monthly", "weekly", "daily")}}
    monkeypatch.setattr(fe.fm, "run_panel", lambda *a, **k: result)
    monkeypatch.setattr(fe.fm, "tradable_subset", lambda p: p)
    return eng, calls, seen


def test_the_report_and_scores_are_published_before_the_lab_runs(monkeypatch):
    eng, calls, seen = _engine(monkeypatch, MIN_SCORES_TO_REBUILD + 5)
    asyncio.run(eng.run_once())
    lab = calls.index("lab")
    assert calls.index(f"set {FACTOR_REPORT_KEY}") < lab
    assert calls.index(f"set {FACTOR_SCORES_KEY}") < lab
    assert calls.index("keep") < lab
    assert calls.index("gauge") < calls.index(f"set {FACTOR_REPORT_KEY}")      # the portfolio's next decision is sized by tonight's gauge
    assert calls.count("lab") == 1
    # The lab's models were read before the horizons were stripped of their scores.
    assert seen == {"monthly": "monthly_model", "other": {"weekly": "weekly_model", "daily": "daily_model"}}


@pytest.mark.parametrize("n_scores", [MIN_SCORES_TO_REBUILD + 5, 94])
def test_a_failing_lab_loses_nothing(monkeypatch, n_scores):
    eng, calls, _ = _engine(monkeypatch, n_scores, lab_fails=True)
    out = asyncio.run(eng.run_once())                                          # does not raise
    published = f"set {FACTOR_SCORES_KEY}" in calls
    assert published is (n_scores >= MIN_SCORES_TO_REBUILD)
    assert calls[-1] == "lab"
    assert bool(out.get("scores_withheld")) is not published
