"""Reasoning changes built on 24 Dec 2026 and left off until the owner approves each one. Set a variable to 1 to turn it on.

Read when used, so a container recreate is enough. The three that change the writer's prompt affect both prompt comparisons
(reports/Pack-fed writer and claims pre-registration - 30 Nov.md, reports/Stock facts in scenario prompts pre-registration - 23 Dec.md):
scripts/grade_stock_section.py leaves out scenarios written with any of them, so that comparison stops growing while one is on."""
import os
from typing import List

QUOTA_RANK = "SCENARIO_QUOTA_RANK"              # with no hosted room, alerts wait, the best goes first, and one lost to the quota is tried again once
CITE_EVIDENCE = "SCENARIO_CITE_EVIDENCE"        # evidence lines are numbered and each hypothesis names the ones it rests on
MATCH_RECORD = "SCENARIO_MATCH_RECORD"          # the prompt says how many separate events the alert rests on, their order, and how usual the match is
MARKET_FIRST = "SCENARIO_MARKET_FIRST"          # the prompt gives the prediction-market prices on the alert's subjects and asks the writer to start from them
UNITS_GATE = "SCENARIO_UNITS_GATE"              # a figure in the wrong unit, size or direction caps the scenario's confidence
PAYOFF_LATER_DATA = "ADVISORY_PAYOFF_LATER_DATA"  # sizing: a backtest's payoff ratio counts only when the strategy also held on later data

ALL = (QUOTA_RANK, CITE_EVIDENCE, MATCH_RECORD, MARKET_FIRST, UNITS_GATE, PAYOFF_LATER_DATA)
PROMPT = (CITE_EVIDENCE, MATCH_RECORD, MARKET_FIRST)


def on(name: str) -> bool:
    return os.getenv(name, "0").strip() == "1"


def in_prompt() -> List[str]:
    """The switches that change the writer's prompt and are on now."""
    return [name for name in PROMPT if on(name)]


__all__ = ["ALL", "CITE_EVIDENCE", "MARKET_FIRST", "MATCH_RECORD", "PAYOFF_LATER_DATA", "PROMPT", "QUOTA_RANK", "UNITS_GATE", "in_prompt", "on"]
