"""The model configuration has to agree with itself.

Three separate places state how many models this deployment runs and which
ones, and all three had drifted apart:

  * docker-compose.yml argued at length for one resident model and set the
    value to 2, so the thread-barrier collapse it describes stayed possible
    for as long as it was documented as fixed.
  * services/agents/main.py said the compose file gave agents-heavy
    qwen2.5:3b. It gave it qwen2.5:1.5b.
  * OllamaClient's fallback ladder chose from every pulled tag, so a single
    failure could reach llama3:latest or qwen2.5:7b -- 4.7 GB images against
    a 4.5 GB container limit, unloadable, and therefore a guaranteed 600 s
    timeout producing nothing.

None of that is visible at runtime: an agent whose inference times out looks
like an agent doing nothing, which is what an idle agent also looks like.
These tests read the configuration rather than the comments.
"""
import pathlib
import sys

import pytest
import yaml

from tests.ollama_copy import private_ollama

ROOT = pathlib.Path(__file__).resolve().parents[1]


@pytest.fixture(autouse=True)
def _allowlist_is_the_shipped_one(monkeypatch):
    """These tests judge the default this repo ships, not a local override.

    OLLAMA_ALLOWED_MODELS is read once, at import, into a module-level
    frozenset. Whichever test imports shared.utils.ollama first therefore fixes
    it for the whole process -- and a module that calls load_dotenv() on import
    (importing the api_gateway app does) can win that race. Run after one of
    those, these guards read the operator's .env: on 23 Dec 2026 that made the
    "no model too large for the container" assertion fail with qwen2.5:7b, the
    exact tag this file's docstring is about, while the same tests passed alone.
    A guard that reports the local machine is not a guard.

    The defaults are read from a private copy of the module, never by reloading the
    shared one: a reload makes a second set of its exception classes, and every module
    that imported the first set stops catching them. Two retry tests in
    test_pr4_llm_and_pipelines failed that way in any run that shared a process.
    """
    # The whole family, not just the name that bit: OLLAMA_MODEL and
    # OLLAMA_FALLBACK_MODEL are read at import from these two and are asserted
    # on here as well.
    for name in ("OLLAMA_ALLOWED_MODELS", "AGENT_MODEL", "OLLAMA_FALLBACK_MODEL"):
        monkeypatch.delenv(name, raising=False)
    import shared.utils

    private = private_ollama()
    monkeypatch.setitem(sys.modules, "shared.utils.ollama", private)
    monkeypatch.setattr(shared.utils, "ollama", private, raising=False)


@pytest.fixture(scope="module")
def compose():
    return yaml.safe_load((ROOT / "docker-compose.yml").read_text(encoding="utf-8"))


def _env(service: dict) -> dict:
    out = {}
    for item in service.get("environment") or []:
        k, _, v = str(item).partition("=")
        out[k] = v
    return out


def test_ollama_restarts_like_everything_that_depends_on_it(compose):
    """It exited 255 and stayed down while both agent tiers stayed up."""
    ollama = compose["services"]["ollama"]
    assert ollama.get("restart") == "always", (
        "ollama has no restart policy, so with LOCAL_LLM=1 the agents would "
        "restart into a backend that is gone."
    )


def test_nothing_waits_for_the_local_model(compose):
    """Retired by the owner on 31 Dec 2026. A service that still depended on it could not start, or would start it again."""
    services = compose["services"]
    waiting = [n for n, s in services.items() if "ollama" in (s.get("depends_on") or {})]
    assert not waiting, f"{waiting} would not start without ollama"
    assert services["ollama"]["profiles"] == ["local-llm"]


def test_one_model_slot_because_two_runners_do_not_fit_six_cores(compose):
    slots = int(_env(compose["services"]["ollama"])["OLLAMA_MAX_LOADED_MODELS"])
    cpus = float(compose["services"]["ollama"]["deploy"]["resources"]["limits"]["cpus"])
    # Two resident runners fit only when OLLAMA_MODEL_THREADS gives each a share
    # of the quota rather than all of it (28 Oct 2026: 7B judgments, 3B extraction).
    from shared.utils.ollama import model_threads

    example = (ROOT / ".env.example").read_text(encoding="utf-8")
    raw = next((ln.partition("=")[2] for ln in example.splitlines() if ln.startswith("OLLAMA_MODEL_THREADS=")), "")
    split = model_threads(raw)
    if slots == 2 and len(split) == 2:
        assert sum(split.values()) <= cpus, f"thread split {split} oversubscribes a {cpus}-core quota"
        return
    assert slots == 1, (
        f"{slots} model slots against a {cpus}-core quota. Each resident model is "
        "a runner started with NumThreads matching the quota, so two of them "
        "oversubscribe the cores and llama.cpp's busy-wait barrier collapses "
        "rather than degrades."
    )


def test_both_agent_tiers_name_the_same_model(compose):
    """One slot only works if nothing asks for a second model."""
    fast, heavy = (_env(compose["services"][n]) for n in ("agents-fast", "agents-heavy"))
    names = {
        "agents-fast.AGENT_MODEL": fast["AGENT_MODEL"],
        "agents-fast.OLLAMA_FALLBACK_MODEL": fast["OLLAMA_FALLBACK_MODEL"],
        "agents-heavy.AGENT_MODEL": heavy["AGENT_MODEL"],
        "agents-heavy.OLLAMA_FALLBACK_MODEL": heavy["OLLAMA_FALLBACK_MODEL"],
    }
    assert len(set(names.values())) == 1, (
        f"the tiers name more than one model: {names}. With one slot, any "
        "request for a second evicts the first and pays the reload."
    )


def test_every_configured_model_is_one_the_client_will_load(compose):
    from shared.utils.ollama import OLLAMA_ALLOWED_MODELS

    configured = set()
    for name in ("agents-fast", "agents-heavy"):
        env = _env(compose["services"][name])
        configured.update(v for k, v in env.items() if k.endswith("MODEL"))
    unlistable = configured - set(OLLAMA_ALLOWED_MODELS)
    assert not unlistable, (
        f"{sorted(unlistable)} is configured but not in OLLAMA_ALLOWED_MODELS, so "
        "the fallback ladder would refuse to route back to it."
    )


def test_the_allowlist_excludes_models_too_large_for_the_container(compose):
    """4.7 GB of weights will not load under a 4.5 GB limit, ever."""
    from shared.utils.ollama import OLLAMA_ALLOWED_MODELS

    too_big = {"llama3:latest", "qwen2.5:7b"}
    assert not (too_big & set(OLLAMA_ALLOWED_MODELS)), (
        f"{sorted(too_big & set(OLLAMA_ALLOWED_MODELS))} exceeds the ollama "
        "container's memory limit. Reaching one costs a full client timeout and "
        "returns nothing."
    )


def test_fallback_selection_honours_the_allowlist():
    """The filter, not the comment, is what keeps an unloadable model out.

    The allowlist narrowed to one entry when the fleet moved to qwen3:0.6b, and
    the reason is the point of this test. `_get_fallback_model` picks any pulled
    model the list admits that is not the one that just failed -- and under
    OLLAMA_MAX_LOADED_MODELS=1, loading it EVICTS the resident model and pays a
    reload. Observed: qwen3:0.6b configured on every agent, one Ollama
    connection error fired the discovery path, and gemma3:1b ended up resident
    with UNTIL=Forever while the whole fleet was asking for qwen3.

    With one entry the discovery finds nothing and the caller retries the
    primary, which the client already logs as the correct outcome: "No secondary
    fallback model pulled in local Ollama. Retrying on 'qwen3:0.6b'".
    """
    from shared.utils.ollama import DEFAULT_MODEL_NAME, _permitted

    pulled = ["llama3:latest", "qwen2.5:7b", "qwen2.5:3b", "gemma:2b",
              "qwen2.5:1.5b", "qwen3:0.6b"]
    # Exactly the fleet model (qwen2.5:3b since 8 October), whatever else is pulled.
    assert _permitted(pulled) == [DEFAULT_MODEL_NAME]

    # The original guard, unchanged: a model this host cannot serve must never
    # be reachable however the list is edited.
    assert "llama3:latest" not in _permitted(pulled)
    assert "qwen2.5:7b" not in _permitted(pulled)


def test_a_cross_family_fallback_cannot_be_selected():
    """One resident model means a second family is an eviction, not a fallback."""
    from shared.utils.ollama import OLLAMA_ALLOWED_MODELS

    assert len(OLLAMA_ALLOWED_MODELS) == 1, (
        "widen this only alongside OLLAMA_MAX_LOADED_MODELS, or a single "
        "connection error will evict the model the fleet is configured for"
    )


def test_an_empty_allowlist_means_no_opinion_not_no_models(monkeypatch):
    """Clearing the env must not stop every inference."""
    monkeypatch.setenv("OLLAMA_ALLOWED_MODELS", "")
    assert private_ollama()._permitted(["anything:latest"]) == ["anything:latest"]


def test_the_default_model_is_one_that_fits():
    from shared.utils.ollama import DEFAULT_MODEL, OLLAMA_ALLOWED_MODELS, OLLAMA_MODEL

    assert OLLAMA_MODEL in OLLAMA_ALLOWED_MODELS, (
        f"OLLAMA_MODEL={OLLAMA_MODEL} is not loadable here. It defaulted to "
        "qwen2.5:7b, which cannot fit the container, so any caller falling "
        "through to the default timed out instead of answering."
    )
    assert DEFAULT_MODEL in OLLAMA_ALLOWED_MODELS


def test_reasoning_is_pinned_like_the_agent_tiers(compose):
    """It read the allowlist from .env, so a second model there could evict the resident one (23 Dec 2026)."""
    env = _env(compose["services"]["reasoning"])
    assert env["OLLAMA_ALLOWED_MODELS"] == env["OLLAMA_FALLBACK_MODEL"] == "qwen2.5:3b"


def test_a_requested_model_outside_the_allowlist_is_served_by_a_permitted_one():
    import asyncio

    from shared.utils.ollama import OllamaClient

    class _Tags:
        status = 200

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_):
            return False

        async def json(self):
            return {"models": [{"name": "qwen2.5:7b"}, {"name": "qwen2.5:3b"}]}

    class _Session:
        def get(self, *_, **__):
            return _Tags()

    client = OllamaClient.__new__(OllamaClient)
    client._session = _Session()
    assert asyncio.run(client._resolve_model("qwen2.5:7b")) == "qwen2.5:3b"


def test_the_template_keeps_the_score_switches_compose_turned_on(compose):
    """A 0 in the template is not blank, so a fresh copy brought the old scoring back over compose's default of 1."""
    example = (ROOT / ".env.example").read_text(encoding="utf-8")
    text = (ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    for flag in ("CANDLE_SCORE_V2", "EARNINGS_SURPRISE_HISTORY", "HOSTED_GATE_FIX"):
        assert f"${{{flag}:-1}}" in text and f"\n{flag}=1\n" in example, flag
