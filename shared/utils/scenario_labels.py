"""
shared/utils/scenario_labels.py

Whether anything may learn from the scenario tracker's "confirmed" and "denied" (24 Dec 2026).

Those two labels record that a scenario's words were found in later headlines, or that time ran out. Run on test events, the tracker
confirmed a call for a rise above 5% on a 3% fall, confirmed "no guidance cut" on the cut itself, and counted one event again on every
sweep. They fed the rules' records, the published confidence of an alert, the news sources' reliability, the discovery thresholds, the
examples and base rate shown to the scenario writer, follow-up scenarios and the signal attribution page.

From FROZEN_ON none of those reads them. A rule's record held both these verdicts and people's, so it is now judged on people's alone
(shared/utils/rule_feedback.py); a rule retired earlier stays retired until the owner reinstates it. The labels are still written, and every earlier one is kept as it was. Nothing takes their place
yet: the claims settled on daily bars (scenario_verdicts) are registered as a record until they are read at 100 hypotheses.
"""
from __future__ import annotations

import os

FROZEN_ON = "2026-12-24"
SWITCH = "SCENARIO_LABELS_TEACH"
WHY = f"scenario labels are keyword matches and have taught nothing since {FROZEN_ON}"
# Written into each history entry. 2: a signal counts once, a measured one is left to the settled claims, and confirming needs the leading
# hypothesis's own watch signal. Labels from before carry no number and are not compared with these.
MATCH_RULE = 2


def teach() -> bool:
    """False unless the owner sets SCENARIO_LABELS_TEACH=1, which brings every use listed above back at once."""
    return os.getenv(SWITCH, "0").strip() == "1"


__all__ = ["FROZEN_ON", "MATCH_RULE", "SWITCH", "WHY", "teach"]
