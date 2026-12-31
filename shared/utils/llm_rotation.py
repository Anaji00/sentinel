"""What a call does when its model fails: try the others, and wait once for one of them, instead of being given up (owner, 31 Dec 2026:
"make retries on llms available as a last resort, lets rotate through the models").

Per caller, because an answer's worth fades at different speeds and some series are tied to one model:

  rotate     after its own model and the chain LLM_FALLBACKS gives it, the call tries the rest of the agents' pool
  wait_sec   when every step refused, how long it may wait for the first to reopen, for one more round. The wait is the provider's own
             reset time or the next minute; a day's allowance that is spent is never waited for (hosted_llm.wait_for_any)
  graded     its answers are graded or compared over time, so a changed mix of models or of answered calls restarts that record. Off until
             LLM_LAST_RESORT_GRADED=1

A caller that is not named behaves as before. Left out on purpose, because their record belongs to one model: llm_news_job (headline
scores), analyst_shadow, adversarial_wargamer_v2_hosted, ripple_job and fuller_answer. Left out because nothing is lost when they are
refused (the next pass asks again, or the alert goes out without the extra text): development_watch, subject_investigator, theme_watch,
scenario_research and the alert reader, which has a backup of its own and an alert that cannot wait.
LLM_LAST_RESORT=0 turns all of it off."""
from __future__ import annotations

import os
from typing import Dict, NamedTuple

LAST_RESORT, GRADED = "LLM_LAST_RESORT", "LLM_LAST_RESORT_GRADED"
FIRST_ROUND_SENDS, LAST_ROUND_SENDS = 4, 2      # requests one call may really send: Groq gives this account 100 a day per model


class Plan(NamedTuple):
    rotate: bool = False
    wait_sec: float = 0.0
    graded: bool = False


NONE = Plan()
_FILING = Plan(wait_sec=300)                     # a filing reads the same in five minutes; its route already lists every model
_LIVE_AGENT = Plan(rotate=True, wait_sec=45, graded=True)      # longer than the 30 s pause after a provider's 503

PLANS: Dict[str, Plan] = {
    "filing_extractor": _FILING,
    "customer_links_job": _FILING,
    "comment_letter_job": _FILING,
    "edgar_fundamentals_job": _FILING,
    "activist_13d_job": Plan(rotate=True, wait_sec=300),
    "extract_audit_job": Plan(wait_sec=600),     # weekly, and always the same judge
    "researcher": Plan(wait_sec=600),            # weekly
    "stock_thesis": Plan(wait_sec=30),           # a person is waiting for it
    "knowledge_graph_engine": Plan(rotate=True, wait_sec=45),
    "scenario_generator": Plan(wait_sec=120, graded=True),     # only the models LLM_FALLBACKS names may write one
    "stock_correlation_agent": _LIVE_AGENT,
    "analyst_agent": _LIVE_AGENT,
    "adversarial_wargamer": _LIVE_AGENT,
    "macro_intelligence_engine": _LIVE_AGENT,
    "quant_trading_engine": _LIVE_AGENT,
    "rule_synthesizer": _LIVE_AGENT,
}


def plan_for(site: str) -> Plan:
    """The plan of the caller as the usage meter names it: an agent's name, or "file.py:function"."""
    plan = PLANS.get(site.partition(".py")[0], NONE)
    if os.getenv(LAST_RESORT, "1").strip() == "0" or (plan.graded and os.getenv(GRADED, "").strip() != "1"):
        return NONE
    return plan


__all__ = ["FIRST_ROUND_SENDS", "GRADED", "LAST_RESORT", "LAST_ROUND_SENDS", "NONE", "PLANS", "Plan", "plan_for"]
