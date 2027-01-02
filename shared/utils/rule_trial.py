"""
shared/utils/rule_trial.py

One judgement for each correlation rule a model wrote (RULES_JUDGED_ONCE, 31 Dec 2026).

Until now such a rule was read every day from its tenth alert day, and "no difference" removed it: on that little data, that mostly means
"not enough yet", and a rule read every day has many chances to pass by luck. With the switch on, a rule is read once, on its first
JUDGE_DAYS alert days, against the same bars as every other rule (producer_grades.move_flagging_families). Those count each alert as separate
evidence, and alerts on one day share that day's market, so to pass a rule must also clear both bars with each day counted once (owner, 31 Dec
2026). Until then its results are left out of the grades. Afterwards its one result stays.

An alert day is a session that opened next after one of the rule's stock alerts, with the prices five sessions on known.

Before its judgement a rule leaves for one reason here, firing on too few days (too many is services/agents/rule_agent.py _retire_floods). The
line comes from the forty places. On 31 Dec 2026, of 39 stored rules about 11 had raised nothing in two weeks and 11 never more than two alerts
in a day, so take 22 as rare (an estimate: how many days each fired was not counted). Held to the end (105 sessions, about 150 days), with the others judged after about 80, places
would free up at one every three days. Leaving after ten sessions (14 days), it is about one a day, which is all that may be added:
40 / (0.56 x 14 + 0.44 x 80) = 0.93. The checks are loose: a rule firing on half of all sessions is removed by mistake 1% of the time at the
first and 2% at the second.

A rule set off by ships, aircraft or anything else that names no stock cannot be judged on prices, and has no alert day to count. It keeps the
thirty days it had before this switch.

Pure: rules, alert times and grades in, decisions out. The reads and writes are in services/agents/rule_trial_job.py.
"""
from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from typing import Any, Collection, Dict, List, Mapping, Optional, Sequence, Set, Tuple

from shared.models.correlation_rules import trigger_event_types
from shared.models.events import event_domain
from shared.utils import producer_grades as pg
from shared.utils.paper_ledger import entry_session
from shared.utils.rule_scorecard import PRICED_DOMAINS

JUDGE_DAYS = 40
# The grades read nothing on fewer alerts than this (producer_grades), so a judgement waits for them too.
JUDGE_ALERTS = pg.RETIRE_MIN_N
# (sessions on trial, fewest alert days by then).
RARE_CHECKS = ((10, 2), (20, 6))
# A rule not judged by now fires on under 40% of sessions. The last five are only there for prices to arrive.
LIFE_SESSIONS = 105
ADDS_A_DAY = 1
TERM_DAYS = 30                      # rule_agent.PROBATION_DAYS, to tell when a rule stored without added_at was written

ON_TRIAL, PASSED, FAILED, TOO_RARE, QUIET, NO_STOCK = "on_trial", "passed", "failed", "too_rare", "quiet", "no_stock"
VERDICT_TABLES = tuple(f"{t}_{k}d" for k in (1, 5) for t in ("correlations", "correlation_families", "family_lift"))
_OTHER_TABLES = tuple(f"{t}_{k}d" for k in (1, 5) for t in ("correlation_families_by_day", "by_day_flips", "family_follow"))
_WEIGHTS = ("family_weights_1d", "family_weights_5d")


@dataclass(frozen=True)
class Alert:
    ticker: str
    at: datetime
    moves: Tuple[Optional[float], Optional[float]]      # over one and five sessions, None until known
    comparable: bool                                    # the stock has headline days to set it against


@dataclass(frozen=True)
class Standing:
    state: str                       # ON_TRIAL, TOO_RARE, or "due" when it can be judged
    sessions: int
    days: int
    judged_on: Tuple[Alert, ...] = ()


def on_trial_rules(rules: Mapping[str, Mapping[str, Any]]) -> Dict[str, Mapping[str, Any]]:
    return {rid: r for rid, r in rules.items() if rid.startswith(pg.SYNTH_PREFIX) and r.get("probation")}


def born(rule: Mapping[str, Any]) -> datetime:
    """When the rule was added. One stored before the switch says only when its thirty days end."""
    added = rule.get("added_at")
    at = datetime.fromtimestamp(int(added or rule.get("expires_at") or 0), timezone.utc)
    return at if added else at - timedelta(days=TERM_DAYS)


def names_no_stock(rule: Mapping[str, Any], alerts: Collection[Any], fired: bool = False) -> bool:
    """An alert is about what set it off, so a rule set off only by ships or aircraft names no stock, unless an alert of its already did.
    Nor does one that has `fired` and never on a stock: a market anomaly can be crude oil or a coin."""
    return not alerts and (fired or not any(event_domain(t) in PRICED_DOMAINS for t in trigger_event_types(rule)))


def live_sessions(days: Sequence[date], alert_times: Collection[datetime]) -> Set[int]:
    """Sessions before which any rule raised a stock alert. A day this machine was off is not held against a rule."""
    return {i for i in (entry_session(days, at) for at in alert_times) if i is not None}


def standing(added: datetime, alerts: Sequence[Alert], days: Sequence[date], live: Set[int]) -> Standing:
    """Where a rule on trial is. Read from its own first sessions, so the answer does not depend on which day it is asked."""
    first = entry_session(days, added)
    if first is None:
        return Standing(ON_TRIAL, 0, 0)
    by_session: Dict[int, List[Alert]] = defaultdict(list)
    for a in alerts:
        i = entry_session(days, a.at) if a.at >= added else None
        if i is not None:
            by_session[i].append(a)
    sessions = sorted(i for i in live | set(by_session) if i >= first)
    known = [i for i in sorted(by_session) if any(a.moves[1] is not None for a in by_session[i])]
    picked: List[Alert] = []
    for n, i in enumerate(known, 1):
        picked += [a for a in by_session[i] if a.moves[1] is not None]
        if n >= JUDGE_DAYS and sum(a.comparable for a in picked) >= JUDGE_ALERTS:
            return Standing("due", len(sessions), n, tuple(picked))
    for by, least in RARE_CHECKS:
        if len(sessions) >= by and sum(i in by_session for i in sessions[:by]) < least:
            return Standing(TOO_RARE, len(sessions), len(known))
    return Standing(TOO_RARE if len(sessions) >= LIFE_SESSIONS else ON_TRIAL, len(sessions), len(known))


def _holds_by_day(rule_id: str, rows: Sequence[Tuple[str, str, str, Optional[float]]]) -> Tuple[bool, Optional[Dict[str, Any]]]:
    """(whether the rule moves more than 1.0 with each day counted once, its row). `rows`: (rule, stock, day, ratio) of every rule that day."""
    row = next((r for r in pg.clustered_ratio_table(rows) if r["group"] == rule_id), None)
    return row is not None and row["verdict"] == "moves more", row


def verdict(rule_id: str, alerts: Sequence[Alert], others: Mapping[int, Sequence[Tuple[str, str, str, Optional[float]]]],
            headline_days: Mapping[int, Sequence[Tuple[str, Optional[float]]]]) -> Tuple[str, Dict[str, Any]]:
    """(passed or failed, the rows it was decided on). The rule stands among the day's other rules, `others` by horizon as (rule, stock, day,
    ratio), so the correction for many tests is the one every rule gets. As in the grades, each bar may be cleared at either horizon."""
    rows: Dict[str, Any] = {}
    more_by_day, beats_by_day = False, False
    for n, k in enumerate((1, 5)):
        dated = [(pg.rule_family(g), t, d, r) for g, t, d, r in others[k] if g != rule_id]
        dated += [(rule_id, a.ticker, a.at.date().isoformat(), a.moves[n]) for a in alerts]
        fam = [(g, t, r) for g, t, _, r in dated]
        # A ratio that is not known is skipped by both tables.
        usual = {r["group"]: r for r in pg.ratio_table([(g, r) for g, _, r in fam])}          # type: ignore[misc]
        lift = {r["group"]: r for r in pg.paired_lift_table(fam, headline_days[k])}           # type: ignore[arg-type]
        rows[f"correlations_{k}d"] = rows[f"correlation_families_{k}d"] = usual[rule_id]
        if rule_id in lift:
            rows[f"family_lift_{k}d"] = lift[rule_id]
        # Against the stock's own headline days: the gap to their average, moved to 1.0, which is where the by-day table tests.
        usual_day: Dict[str, List[float]] = defaultdict(list)
        for t, r in headline_days[k]:
            if r is not None:
                usual_day[t].append(r)
        gap = [(g, t, d, None if r is None else 1.0 + r - sum(usual_day[t]) / len(usual_day[t])) for g, t, d, r in dated if len(usual_day.get(t, ())) >= 3]
        more, rows[f"by_day_{k}d"] = _holds_by_day(rule_id, dated)
        beats, rows[f"by_day_lift_{k}d"] = _holds_by_day(rule_id, gap)
        more_by_day, beats_by_day = more_by_day or more, beats_by_day or beats
    if rule_id not in pg.move_flagging_families(as_grades(rule_id, rows, JUDGE_DAYS)):
        return FAILED, rows
    if more_by_day and beats_by_day:
        return PASSED, rows
    # Everything that reads the grades reads these rows, so the ones it passed on say what it came to.
    for t in ("family_lift_1d", "family_lift_5d"):
        if t in rows:
            rows[t] = {**rows[t], "verdict": "no better than a headline", "per_alert_verdict": rows[t]["verdict"]}
    return FAILED, rows


def as_grades(rule_id: str, rows: Mapping[str, Any], days: int) -> Dict[str, Any]:
    return {**{t: [rows[t]] for t in VERDICT_TABLES if t in rows}, "family_days": {rule_id: days}}


def kept_verdicts(rules: Mapping[str, Mapping[str, Any]], before: Optional[Mapping[str, Any]], shipped: Collection[str]) -> Dict[str, Tuple[str, Dict[str, Any], int]]:
    """{rule id: (passed or failed, rows, days)} the daily reading had reached when the switch went on. Such a rule has been read, so it is
    not read again. Grades were by name then: a name two rules share says nothing about either, and those are judged afresh."""
    if not before or "rule_trials" in before:
        return {}
    grades = dict(before)
    flagging, retired = pg.move_flagging_families(grades), pg.uninformative_rules(grades)
    names = [pg.rule_family(str(r.get("rule_name") or "")) for r in rules.values()] + sorted({pg.rule_family(g) for g in shipped})
    out: Dict[str, Tuple[str, Dict[str, Any], int]] = {}
    for rid, rule in on_trial_rules(rules).items():
        name = pg.rule_family(str(rule.get("rule_name") or ""))
        group = rid if rid in (grades.get("family_days") or {}) else name        # the id, where GRADE_SYNTH_RULES_BY_ID was on
        if group == name and names.count(name) != 1:
            continue
        got = PASSED if group in flagging else FAILED if pg.is_uninformative(group, retired) else None
        if got:
            rows = {t: {**row, "group": rid} for t in VERDICT_TABLES for row in grades.get(t) or [] if pg.rule_family(str(row.get("group"))) == group}
            out[rid] = (got, rows, int((grades.get("family_days") or {}).get(group) or 0))
    return out


def hold(grades: Mapping[str, Any], decided: Mapping[str, Mapping[str, Any]]) -> Dict[str, Any]:
    """The day's grades, with each judged rule's one result and nothing about the rest. `decided`: {rule id: {state, rows, days}}. A judged
    rule that has not alerted in the grades' window gets no row, as before."""
    out = dict(grades)
    active = {str(g) for g in grades.get("family_days") or {}}
    shown = {rid: d for rid, d in decided.items() if d["state"] in (PASSED, FAILED) and rid in active}

    def ours(group: object) -> bool:
        return str(group).startswith(pg.SYNTH_PREFIX)

    for t in VERDICT_TABLES:
        out[t] = [r for r in grades.get(t) or [] if not ours(r["group"])] + [d["rows"][t] for d in shown.values() if t in d["rows"]]
    for t in _OTHER_TABLES:
        out[t] = [r for r in grades.get(t) or [] if not ours(r["group"]) or r["group"] in shown]
    for t in _WEIGHTS:
        out[t] = {g: w for g, w in (grades.get(t) or {}).items() if not ours(g) or g in shown}
    out["family_days"] = {**{g: n for g, n in (grades.get("family_days") or {}).items() if not ours(g)},
                          **{rid: d["days"] for rid, d in shown.items()}}
    return out


__all__ = ["ADDS_A_DAY", "Alert", "FAILED", "JUDGE_ALERTS", "JUDGE_DAYS", "LIFE_SESSIONS", "NO_STOCK", "ON_TRIAL", "PASSED", "QUIET", "RARE_CHECKS", "Standing",
           "TERM_DAYS", "TOO_RARE", "VERDICT_TABLES", "as_grades", "born", "hold", "kept_verdicts", "live_sessions", "names_no_stock", "on_trial_rules", "standing", "verdict"]
