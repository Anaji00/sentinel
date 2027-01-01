"""Whether the stock facts in the scenario prompt help (reports/Stock facts in scenario prompts pre-registration - 23 Dec.md).

One scenario in HOLD_OUT_ONE_IN that would have had the section is written without it, chosen by its correlation id, so the comparison
costs no extra model call. The arm is stored in scenarios.initial_state. Pure: scripts/grade_stock_section.py does the reading.
"""
from __future__ import annotations

import hashlib
import math
import os
import random
from typing import Any, Dict, List, Mapping, Sequence, Tuple

from shared.utils import reasoning_switches as rs
from shared.utils.scenario_claims import within_noise
from shared.utils.trial_register import LOG_CHECK_2

MODE_ENV = "SCENARIO_STOCK_FACTS"            # trial (the default), on (never held out) or off
SHOWN, HELD_OUT, NO_ROOM = "shown", "held_out", "no_room"
VERSION = 1
HOLD_OUT_ONE_IN = 3
MIN_HELD_OUT = 40                            # held-out scenarios with a comparable price claim before the one reading
MIN_DROP = 0.10
MAX_CHECKABLE_LOSS = 0.05
RESAMPLES = 4000
# Restarted by the switches of 31 Dec 2026. Only scenarios written since then with exactly these prompt switches count, both arms alike; until then a
# scenario written with any switch was left out, and with these on for good the count could never have grown. The pack-fed pairs follow the same two
# conditions (reports/Pack-fed writer and claims pre-registration - 30 Nov.md). A switch turned on or off later is a new prompt: change both.
COUNTS_FROM = LOG_CHECK_2.at
PROMPT_NOW = (rs.FAIR_EVIDENCE, rs.SIGNED_SIGNALS, rs.TRADE_SIZE, rs.NO_EXPIRED_BETS, rs.BUYER_SELLER, rs.ODDS_LAST, rs.TITLE_LAST)


def mode() -> str:
    value = os.getenv(MODE_ENV, "").strip().lower()
    return value if value in ("on", "off") else "trial"


def arm(correlation_id: Any) -> str:
    """The same answer for the same alert, so a second draft of one scenario stays in its arm."""
    if mode() == "on":
        return SHOWN
    digest = hashlib.sha256(f"stock_facts:{correlation_id}".encode()).hexdigest()
    return HELD_OUT if int(digest, 16) % HOLD_OUT_ONE_IN == 0 else SHOWN


def _share(pairs: Sequence[Tuple[int, int]]) -> float:
    total = sum(n for _, n in pairs)
    return sum(k for k, _ in pairs) / total if total else math.nan


def grade(scenarios: Sequence[Mapping[str, Any]]) -> Dict[str, Any]:
    """`scenarios`: {arm, claims, usual}, where usual is {ticker: usual daily move}. No figure is returned before MIN_HELD_OUT."""
    noise: Dict[str, List[Tuple[int, int]]] = {SHOWN: [], HELD_OUT: []}
    checkable: Dict[str, List[Tuple[int, int]]] = {SHOWN: [], HELD_OUT: []}
    for s in scenarios:
        if s["arm"] not in noise:
            continue
        small, compared = within_noise(s["claims"], s["usual"])
        if compared:
            noise[s["arm"]].append((small, compared))
        if s["claims"]:
            checkable[s["arm"]].append((sum(1 for c in s["claims"] if c.get("kind")), len(s["claims"])))
    counts = {a: len(v) for a, v in noise.items()}
    if counts[HELD_OUT] < MIN_HELD_OUT or counts[SHOWN] < MIN_HELD_OUT:
        return {"ready": False, "counts": counts, "needed": MIN_HELD_OUT}
    rng = random.Random(23122026)
    drops = sorted(_share(rng.choices(noise[HELD_OUT], k=counts[HELD_OUT])) - _share(rng.choices(noise[SHOWN], k=counts[SHOWN]))
                   for _ in range(RESAMPLES))
    drop = _share(noise[HELD_OUT]) - _share(noise[SHOWN])
    loss = _share(checkable[HELD_OUT]) - _share(checkable[SHOWN])
    low, high = drops[int(0.05 * RESAMPLES)], drops[int(0.95 * RESAMPLES) - 1]
    return {"ready": True, "counts": counts, "within_noise": {a: _share(v) for a, v in noise.items()}, "drop": drop,
            "drop_90": (low, high), "checkable_loss": loss,
            "passed": drop >= MIN_DROP and low > 0 and loss <= MAX_CHECKABLE_LOSS}


__all__ = ["COUNTS_FROM", "HELD_OUT", "HOLD_OUT_ONE_IN", "MIN_HELD_OUT", "MODE_ENV", "NO_ROOM", "PROMPT_NOW", "SHOWN", "VERSION", "arm", "grade", "mode"]
