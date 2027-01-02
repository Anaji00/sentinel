"""Which agents run, and which of them may call the model.

One CPU-bound Ollama serves the whole swarm at roughly twenty-five completions
an hour. Measured on 5 October, seven agents and the reasoning service shared
it and each completion waited eight to sixteen minutes, so the stock-tier
agents -- the ones this deployment exists for -- queued behind a game-theory
simulation nobody read and a rule writer whose rules fired untested.

Two lists, each overridable from the environment with a comma-separated value
(an empty string means "none"):

  AGENTS_DISABLED      not launched at all; their only output was the model's.
  LLM_DISABLED_AGENTS  launched, but every model call answers "no verdict" at
                       once and the agent's deterministic path does the work.

The stock tier keeps running: stock_correlation_agent with its model, and
quant_trading_engine without its model-written advisory since 29 Oct 2026 (its
record is below).
"""
from __future__ import annotations

import os
from typing import FrozenSet, Tuple

# Cut entirely.
#   adversarial_wargamer:  persona simulations published only to telemetry
#                          storage; nothing in trading, alerting or the UI reads them.
#   knowledge_graph_engine: model-extracted entities and triples from news; the
#                          enrichment tier already maps headlines to tickers,
#                          sectors and zones deterministically.
# rule_synthesizer was cut here (its syn_1 fired 28 tier-3 alerts on 5 October,
# live with no grade) and runs again since 30 Oct 2026: its rules are on
# probation (shared/utils/rule_probation.py), capped at WATCH and graded on
# prices before they carry any tier, at most RULE_SYNTH_DAILY_CAP a day.
#   analyst_agent (the local model) and consensus_engine, 24 Dec 2026: the
#                          first was replaced by its hosted trial on 20 Nov, the
#                          second has no proven agent to combine. Records kept.
DEFAULT_AGENTS_DISABLED = frozenset({
    "adversarial_wargamer",
    "analyst_agent",
    "consensus_engine",
    "knowledge_graph_engine",
})

# Run without the model.
#   macro_intelligence_engine: rates and vol-surface briefs are computed from
#                              measurements (shared.utils.deterministic_briefs);
#                              the hourly narrative review is dropped.
#   radar_agent:               escalation is a threshold on z-score and flow;
#                              the model was asked to judge exactly those numbers.
#   quant_trading_engine:      the model-written trading advisory (its only model
#                              call). Graded on prices it never earned: 280 calls,
#                              Brier 0.283 against a coin flip's 0.25, hit 49%,
#                              -26 bp a call net of SPY (29 Oct 2026); and on 28 Oct
#                              it lost every slot to the reasoning tier anyway. Peer
#                              discovery and insider clustering are deterministic
#                              and keep running. Re-enable through the environment
#                              if hosted inference makes a trial free.
DEFAULT_LLM_DISABLED = frozenset({
    "macro_intelligence_engine",
    "radar_agent",
    "quant_trading_engine",
})


def _names(env: str, default: FrozenSet[str]) -> FrozenSet[str]:
    raw = os.getenv(env)
    if raw is None:
        return default
    return frozenset(n.strip() for n in raw.split(",") if n.strip())


# The hosted models the agents run on (owner's choice, 13 Dec 2026: Groq and Gemini, to use the free quota). In order of
# preference; an agent moves along it when a model is cooling or full. gpt-oss-120b is left to the scenario and rule writers,
# which already spend most of its daily tokens.
DEFAULT_AGENT_POOL = ("groq/openai/gpt-oss-20b", "gemini/gemini-3.5-flash-lite", "groq/qwen/qwen3.8-27b",
                      "gemini/gemini-3.1-flash-lite")


def agent_pool() -> Tuple[str, ...]:
    """AGENT_HOSTED_POOL, else the default; empty (agents keep their configured model) unless hosted calls are on."""
    if os.getenv("LLM_HOSTED_MODE", "off").strip().lower() != "on":
        return ()
    raw = os.getenv("AGENT_HOSTED_POOL")
    return DEFAULT_AGENT_POOL if raw is None else tuple(n.strip() for n in raw.split(",") if n.strip())


# News briefs under BRIEFS_BEST_FIRST: the two models with the largest free allowance, and only while less than half of it is used.
BRIEF_MODELS = ("gemini/gemini-3.5-flash-lite", "gemini/gemini-3.1-flash-lite")
BRIEF_RESERVE = 0.5
_BRIEFS_PER_HOUR = 4


def briefs_per_hour() -> int:
    """BRIEFS_PER_HOUR, between 1 and 20."""
    raw = os.getenv("BRIEFS_PER_HOUR", "").strip()
    return min(20, max(1, int(raw))) if raw.isdigit() else _BRIEFS_PER_HOUR


def local_model_on() -> bool:
    """False when LOCAL_LLM is 0: no call may reach Ollama, and one that no hosted model can take fails at once.

    Retired by the owner on 31 Dec 2026: it had answered 6 of about 6,400 calls in 17 days, at two to six minutes each, and loading a
    model took up to 6 GB of a host that was short of memory."""
    return os.getenv("LOCAL_LLM", "1").strip().lower() not in ("0", "off", "false", "no")


def agent_disabled(name: str) -> bool:
    return name in _names("AGENTS_DISABLED", DEFAULT_AGENTS_DISABLED)


def llm_disabled_for(name: str) -> bool:
    return name in _names("LLM_DISABLED_AGENTS", DEFAULT_LLM_DISABLED)


__all__ = [
    "BRIEF_MODELS", "BRIEF_RESERVE", "briefs_per_hour", "DEFAULT_AGENTS_DISABLED", "DEFAULT_AGENT_POOL", "agent_pool", "DEFAULT_LLM_DISABLED", "agent_disabled", "llm_disabled_for",
    "local_model_on",
]
