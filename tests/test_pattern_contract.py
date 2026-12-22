"""The rules every pattern keeps, whoever adds it."""
import re
from pathlib import Path

from shared.patterns import discover
from shared.patterns.base import Pattern, Query

ROOT = Path(__file__).resolve().parents[1]
_DIRECTION = re.compile(r"\b(will (rise|fall)|bullish|bearish|buy|sell short|upside|downside)\b", re.I)


def _of(**kw):
    base = dict(id="x", version=1, title="X", claim="context", daily_cap=5, detect=lambda inputs: [])
    return Pattern(**{**base, **kw})


def test_every_module_in_the_package_loads_and_keeps_the_contract():
    found, wrong = discover()
    assert not wrong, wrong
    assert len({p.id for p in found}) == len(found)
    assert len({p.title for p in found}) == len(found), "two patterns would share a graded record"


def test_a_direction_claim_without_a_registered_test_is_refused():
    assert _of(claim="direction").problems()
    for p in discover()[0]:
        if p.claim == "direction":
            assert (ROOT / p.registration).is_file(), f"{p.id}: registration {p.registration} is not there"


def test_titles_promise_no_direction():
    assert not [p.id for p in discover()[0] if p.claim != "direction" and _DIRECTION.search(p.title)]


def test_an_unbounded_query_and_an_uncapped_pattern_are_refused():
    assert _of(queries=(Query("a", "SELECT 1 FROM events", 5),)).problems()
    assert _of(daily_cap=0).problems() and _of(daily_cap=500).problems()
    assert not _of(queries=(Query("a", "SELECT 1 FROM events WHERE occurred_at > $1", 5),)).problems()


def test_no_pattern_calls_a_model():
    for path in (ROOT / "shared/patterns").glob("*.py"):
        text = path.read_text(encoding="utf-8")
        assert not re.search(r"ollama|get_llm|llm_client|openai|anthropic", text, re.I) or path.name == "base.py", path.name


def test_patterns_with_checks_or_size_claims_have_judges_and_safe_date_casts():
    import inspect

    for p in discover()[0]:
        mod_src = inspect.getsource(p.detect)
        has_check = "Check(" in mod_src
        if p.claim == "size" or has_check:
            assert p.judge is not None, f"{p.id}: claim={p.claim!r} or Check() requires judge"
        if p.judge is not None:
            judge_src = inspect.getsource(p.judge)
            if any(tok in judge_src for tok in ("size_verdict", "size_after", "inputs.closes")):
                assert p.needs_closes is True, f"{p.id}: judge reads closes but needs_closes is False"
        for q in p.queries:
            assert "$1::date" not in q.sql, f"{p.id}.{q.name}: use ($1::timestamptz)::date instead of $1::date"
