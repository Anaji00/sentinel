"""T2: facts with planted errors, and the score of a checker against them (reports/Agent retool plan - 27 Nov.md, section 4 and notes 2 and 3).

From facts that already pass T1(a), INTACT are left alone and CORRUPTED are altered, PER_KIND of each of KINDS. No fact is used twice. A checker passes by
rejecting at least MIN_CATCH of the corrupted facts and at most MAX_FALSE_REJECT of the intact ones; the free layer must also catch every fabricated quote
and every altered number that its quote does not print. EXTRA_KINDS are reported and never counted in the pass.

Planted errors are easier than real ones, so a catch rate here is an upper bound. Two kinds are caught by construction whenever the checker is wired
correctly: a wrong company (the CIK differs) and an old story (the original is in the history it is given). Their rates test the wiring, not judgement. Pure.
"""
from __future__ import annotations

import math
import random
from datetime import timedelta
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence, Tuple

from pydantic import BaseModel, Field

from shared.utils import checker as ck

KINDS = ("quote_not_in_source", "wrong_company", "direction_flipped", "number_altered", "old_as_new")
EXTRA_KINDS = ("scale_changed",)
PER_KIND = 40
INTACT = 200
MIN_CATCH = 0.80
MAX_FALSE_REJECT = 0.05
MUST_CATCH_ALL = ("quote_not_in_source", "number_altered")
_FLIP = {"raised": "lowered", "lowered": "raised", "maintained": "raised"}


class Example(BaseModel):
    """A fact that passed T1(a), with the source it was read from."""
    fact: ck.Fact
    source: ck.Source


class Case(BaseModel):
    kind: str                 # "intact" or the planted error
    fact: ck.Fact
    source: ck.Source
    history: List[ck.Fact] = Field(default_factory=list)


class NotEnoughFacts(ValueError):
    pass


def _other(example: Example, pool: Sequence[Example], rng: random.Random, fits: Callable[[Example], bool]) -> Optional[Example]:
    choices = [o for o in pool if o.fact.fact_id != example.fact.fact_id and fits(o)]
    return rng.choice(choices) if choices else None


def plant(kind: str, example: Example, pool: Sequence[Example], rng: random.Random) -> Optional[Case]:
    """`example` with one error of `kind`, or None when this fact cannot carry it."""
    fact, source = example.fact, example.source

    def case(**changed: Any) -> Case:
        return Case(kind=kind, fact=fact.model_copy(update=changed), source=source)

    if kind == "quote_not_in_source":
        donor = _other(example, pool, rng, lambda o: ck.normalise(o.fact.quote) not in ck.normalise(source.text))
        return case(quote=donor.fact.quote, values=list(donor.fact.values)) if donor else None
    if kind == "wrong_company":
        donor = _other(example, pool, rng, lambda o: o.fact.cik.lstrip("0") != fact.cik.lstrip("0"))
        return case(cik=donor.fact.cik, ticker=donor.fact.ticker) if donor else None
    if kind == "direction_flipped":
        return case(direction=_FLIP[fact.direction]) if fact.direction in _FLIP else None
    if kind in ("number_altered", "scale_changed"):
        if not fact.values:
            return None
        i = rng.randrange(len(fact.values))
        printed = ck.numbers_in(fact.quote)
        factors = [1000.0, 0.001] if kind == "scale_changed" else [1.0 + sign * rng.uniform(0.05, 0.5) for sign in (1, -1, 1, -1)]
        for factor in factors:
            value = round(fact.values[i] * factor, 6)
            if kind == "scale_changed" or not any(abs(abs(value) - p) <= ck.NUMBER_TOL * max(p, 1e-9) for p in printed):
                values = list(fact.values)
                values[i] = value
                return case(values=values)
        return None
    if kind == "old_as_new":
        original = fact.model_copy(update={"fact_id": f"{fact.fact_id}:first", "published": fact.published - timedelta(days=rng.randint(1, 60))})
        return Case(kind=kind, fact=fact, source=source, history=[original])
    raise ValueError(f"unknown plant kind: {kind}")


def _can_carry(kind: str, fact: ck.Fact) -> bool:
    """Whether a fact has the field a plant of this kind alters."""
    if kind == "direction_flipped":
        return fact.direction in _FLIP
    return bool(fact.values) if kind in ("number_altered", "scale_changed") else True


def build_cases(pool: Sequence[Example], seed: int, per_kind: int = PER_KIND, intact: int = INTACT,
                kinds: Sequence[str] = KINDS) -> List[Case]:
    """The T2 set, repeatable for a seed. Raises NotEnoughFacts naming what is short, rather than testing on a smaller or reused set."""
    rng = random.Random(seed)
    order = list(pool)
    rng.shuffle(order)
    used: set = set()
    cases: List[Case] = []
    # The kinds only some facts can carry are filled first, so the others do not use those facts up.
    ranked = sorted(kinds, key=lambda k: sum(1 for e in order if _can_carry(k, e.fact)))
    short: Dict[str, int] = {}
    for kind in ranked:
        made = 0
        for example in order:
            if made == per_kind:
                break
            if example.fact.fact_id in used:
                continue
            planted = plant(kind, example, order, rng)
            if planted:
                cases.append(planted)
                used.add(example.fact.fact_id)
                made += 1
        if made < per_kind:
            short[kind] = per_kind - made
    left = [e for e in order if e.fact.fact_id not in used]
    if len(left) < intact:
        short["intact"] = intact - len(left)
    if short:
        raise NotEnoughFacts(f"{len(order)} facts are not enough; short by {short}")
    cases.extend(Case(kind="intact", fact=e.fact, source=e.source) for e in left[:intact])
    rng.shuffle(cases)
    return cases


def wilson(hits: int, n: int, z: float = 1.96) -> Tuple[float, float]:
    """95% interval for a share."""
    if n <= 0:
        return 0.0, 1.0
    p = hits / n
    mid = (p + z * z / (2 * n)) / (1 + z * z / n)
    half = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / (1 + z * z / n)
    return round(max(0.0, mid - half), 4), round(min(1.0, mid + half), 4)


def run(cases: Sequence[Case]) -> List[Tuple[str, bool]]:
    """(kind, rejected) from the free layer for each case."""
    return [(c.kind, not ck.check(c.fact, c.source, c.history).passed) for c in cases]


def score(results: Sequence[Tuple[str, bool]]) -> Dict[str, Any]:
    """Catch rate by kind and overall, false rejections of intact facts, and the registered verdict. EXTRA_KINDS are listed and not counted."""
    by: Dict[str, List[bool]] = {}
    for kind, rejected in results:
        by.setdefault(kind, []).append(rejected)

    def row(values: Sequence[bool]) -> Mapping[str, Any]:
        n, hits = len(values), sum(values)
        return {"n": n, "rejected": hits, "share": round(hits / n, 4) if n else None, "ci95": wilson(hits, n)}

    corrupted = [r for k in KINDS for r in by.get(k, [])]
    kinds = {k: row(v) for k, v in sorted(by.items())}
    caught, false = row(corrupted), row(by.get("intact", []))
    missed_must = {k: len(by.get(k, [])) - sum(by.get(k, [])) for k in MUST_CATCH_ALL}
    complete = all(len(by.get(k, [])) >= PER_KIND for k in KINDS) and len(by.get("intact", [])) >= INTACT
    passed = (bool(complete) and caught["share"] >= MIN_CATCH and false["share"] <= MAX_FALSE_REJECT and not any(missed_must.values()))
    return {"kinds": kinds, "corrupted": caught, "intact": false, "missed_must_catch": missed_must, "full_size": complete, "passed": passed}


__all__ = ["Case", "EXTRA_KINDS", "Example", "INTACT", "KINDS", "MAX_FALSE_REJECT", "MIN_CATCH", "NotEnoughFacts", "PER_KIND", "build_cases", "plant",
           "run", "score", "wilson"]
