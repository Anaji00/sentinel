"""Reasoning changes built since 24 Dec 2026 and left off until the owner approves each one. Set a variable to 1 to turn it on.

Read when used, so a container recreate is enough. Those in PROMPT change the writer's prompt and affect both prompt comparisons
(reports/Pack-fed writer and claims pre-registration - 30 Nov.md, reports/Stock facts in scenario prompts pre-registration - 23 Dec.md):
scripts/grade_stock_section.py counts only scenarios written with exactly the ones named in stock_section_trial.PROMPT_NOW, so turning one on or off
stops that comparison until the list there is changed."""
import os
from typing import List

QUOTA_RANK = "SCENARIO_QUOTA_RANK"              # with no hosted room, alerts wait, the best goes first, and one lost to the quota is tried again once
CITE_EVIDENCE = "SCENARIO_CITE_EVIDENCE"        # evidence lines are numbered and each hypothesis names the ones it rests on
MATCH_RECORD = "SCENARIO_MATCH_RECORD"          # the prompt says how many separate events the alert rests on, their order, and how usual the match is
MARKET_FIRST = "SCENARIO_MARKET_FIRST"          # the prompt gives the prediction-market prices on the alert's subjects and asks the writer to start from them
UNITS_GATE = "SCENARIO_UNITS_GATE"              # a figure in the wrong unit, size or direction caps the scenario's confidence
PAYOFF_LATER_DATA = "ADVISORY_PAYOFF_LATER_DATA"  # sizing: a backtest's payoff ratio counts only when the strategy also held on later data
# 31 Dec 2026.
FAIR_EVIDENCE = "SCENARIO_FAIR_EVIDENCE"        # a scenario built from several alerts is given events of each one, not the first alert's ten
SIGNED_SIGNALS = "SCENARIO_SIGNED_SIGNALS"      # the prompt says how to write a fall: "below" with a negative number
CLAIM_DIRECTION = "SCENARIO_CLAIM_DIRECTION"    # predictions are read with their direction (scenario_claims version 3); restarts their registered reading
BOARD_NEEDS_ALERT = "SCENARIO_BOARD_NEEDS_ALERT"  # the subject board needs one alert above Watch, as every other source does
TRADE_SIZE = "SCENARIO_TRADE_SIZE"              # the prompt says a block is one trade, and what the stock usually trades in a day
NO_EXPIRED_BETS = "SCENARIO_NO_EXPIRED_BETS"    # a prediction market past its deadline leads no scenario and is left out of the evidence
BUYER_SELLER = "SCENARIO_BUYER_SELLER"            # the prompt says what a buyer's and a seller's trade mean; a text that turns one round is capped
ODDS_LAST = "SCENARIO_ODDS_LAST"                # the writer gives each probability after its reasoning, and is shown no example split
TITLE_LAST = "SCENARIO_TITLE_LAST"              # the writer gives the title after its hypotheses, and states the most probable one
FROM_BREAKING = "SCENARIO_FROM_BREAKING"        # a confirmed breaking story that two outlets tie to one large listed company gets a scenario. No prompt changes

ALL = (QUOTA_RANK, CITE_EVIDENCE, MATCH_RECORD, MARKET_FIRST, UNITS_GATE, PAYOFF_LATER_DATA, FAIR_EVIDENCE, SIGNED_SIGNALS, CLAIM_DIRECTION, BOARD_NEEDS_ALERT, TRADE_SIZE,
       NO_EXPIRED_BETS, BUYER_SELLER, ODDS_LAST, FROM_BREAKING, TITLE_LAST)
PROMPT = (CITE_EVIDENCE, MATCH_RECORD, MARKET_FIRST, FAIR_EVIDENCE, SIGNED_SIGNALS, TRADE_SIZE, NO_EXPIRED_BETS, BUYER_SELLER, ODDS_LAST, TITLE_LAST)


def on(name: str) -> bool:
    return os.getenv(name, "0").strip() == "1"


def in_prompt() -> List[str]:
    """The switches that change the writer's prompt and are on now."""
    return [name for name in PROMPT if on(name)]


__all__ = ["ALL", "BOARD_NEEDS_ALERT", "CITE_EVIDENCE", "CLAIM_DIRECTION", "FAIR_EVIDENCE", "FROM_BREAKING", "MARKET_FIRST", "MATCH_RECORD", "NO_EXPIRED_BETS", "ODDS_LAST", "PAYOFF_LATER_DATA", "PROMPT", "QUOTA_RANK", "SIGNED_SIGNALS",
           "BUYER_SELLER", "TITLE_LAST", "TRADE_SIZE", "UNITS_GATE", "in_prompt", "on"]
