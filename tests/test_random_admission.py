"""The random draw T4 compares the ranking against (owner, 27 Nov 2026): off unless RANDOM_ADMIT_SHARE is set, blind to score, inside the same limits."""
import asyncio
import random

from shared.utils import inference_budget as ib


class _Raw:
    def __init__(self):
        self.keys = {}

    async def set(self, key, val, ex=None, nx=False):
        if nx and key in self.keys:
            return None
        self.keys[key] = val
        return True


def _budget(monkeypatch, share, seed=1):
    if share is None:
        monkeypatch.delenv(ib.RANDOM_SHARE_ENV, raising=False)
    else:
        monkeypatch.setenv(ib.RANDOM_SHARE_ENV, share)
    budget = ib.InferenceBudget(None, "m")
    budget._rng = random.Random(seed)
    return budget


def test_off_by_default_and_for_unusable_settings(monkeypatch):
    for value in (None, "", "0", "nonsense", "-0.1", "0.9"):
        budget = _budget(monkeypatch, value)
        assert ib.random_admit_share() == 0.0, value
        assert asyncio.run(budget.random_pick(0.5)) is None
        budget.mark_admitted()
        assert budget._random_next is None


def test_about_the_set_share_of_admissions_is_random(monkeypatch):
    budget = _budget(monkeypatch, "0.15", seed=7)
    random_admissions = total = 0

    async def run():
        nonlocal random_admissions, total
        while total < 4000:
            picked = await budget.random_pick(0.9)
            if picked is False:
                continue
            total += 1
            random_admissions += picked is True
            budget.mark_admitted()

    asyncio.run(run())
    assert 0.13 < random_admissions / total < 0.17


def test_the_draw_does_not_look_at_the_score(monkeypatch):
    def draws(score):
        budget = _budget(monkeypatch, "0.15", seed=3)
        budget._random_next = True
        return [asyncio.run(budget.random_pick(score)) for _ in range(200)]

    low, high, none = draws(0.01), draws(0.99), draws(None)
    assert low == high == none and 0.15 < sum(low) / 200 < 0.35


def test_a_random_claim_skips_the_ranking_but_not_the_slot(monkeypatch):
    async def never(*a, **k):
        return False

    budget = ib.InferenceBudget(_Raw(), "m", cooldown_sec=60)
    monkeypatch.setattr(budget, "_passes_admission_bar", never)
    assert asyncio.run(budget.try_acquire(score=0.01)) is False
    assert asyncio.run(budget.try_acquire(score=0.01, skip_bar=True)) is True
    assert asyncio.run(budget.try_acquire(score=0.99, skip_bar=True)) is False and budget.last_refusal == "slot_busy"


def test_the_way_past_the_bar_is_named_so_safety_rules_are_not_counted_as_ranking(monkeypatch):
    budget = ib.InferenceBudget(None, "m")
    asyncio.run(budget._passes_admission_bar(None))
    assert budget.last_pass == "unscored"
    asyncio.run(budget._passes_admission_bar(0.5))
    assert budget.last_pass == "short_history"

    async def window(value):
        return [i / 100 for i in range(100)]

    monkeypatch.setattr(budget, "_record_and_read_scores", window)
    assert asyncio.run(budget._passes_admission_bar(0.99, hosted=True)) and budget.last_pass == "above_bar"
    budget._last_hosted_pass -= ib.MAX_HOLDBACK_SEC + 1
    assert asyncio.run(budget._passes_admission_bar(0.0, hosted=True)) and budget.last_pass == "holdback"
