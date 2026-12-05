"""What shared context a model call carried, so calls with and without it can be compared later (owner, 4 December 2026: "Yes, tag it").

The stock agent's prompt includes other agents' bulletins and shared memories (SentinelAgent.get_cross_agent_context). That is kept. The tag records, for each
of its model calls, whether there was any, from which agents and how much. It is an observation, not a controlled test: context is present for some stocks and
not others for reasons that may matter by themselves. Pure.

Tags are kept in one Redis hash with no expiry (field: prediction id), which the server never evicts (volatile-lru evicts only keys that expire). Answers are
also counted by direction, neutral ones included, which are never recorded as calls.
"""
from __future__ import annotations

import re
from typing import Any, Dict

TAGS_KEY = "sentinel:agents:context_tags"            # hash: prediction_id -> JSON tag
ANSWERS_KEY = "sentinel:agents:context_answers"      # hash: "<with|without>:<direction>" -> count
SECTION_MARK = "- Cross-Agent Memory:"               # how a pair's prompt section opens its shared context
_ITEM = re.compile(r"(?m)^- \[([A-Za-z0-9_.]+)(?:->[^\]]*)?\]")


def describe(context: str, agent: str, others_with_context: int = 0) -> Dict[str, Any]:
    """The tag for one call. `peers` are the other agents quoted; `own_only` means the only context was the agent's own earlier conclusions; `others_with_context`
    counts other pairs in the same batched prompt that carried context, which this call's model also saw."""
    text = context or ""
    peers = sorted({name for name in _ITEM.findall(text) if name != agent})
    return {"seen": bool(text.strip()), "chars": len(text), "peers": peers,
            "own_only": bool(text.strip()) and "Your Own Recent Conclusions" in text and not peers,
            "consensus_line": "Swarm Consensus:" in text, "others_with_context": int(others_with_context)}


def group_of(tag: Dict[str, Any]) -> str:
    """'peers' when another agent's text was in this call's own section, else 'no_peers'."""
    return "peers" if tag.get("peers") else "no_peers"


__all__ = ["ANSWERS_KEY", "SECTION_MARK", "TAGS_KEY", "describe", "group_of"]
