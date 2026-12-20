"""
shared/utils/escalation.py

Several independent findings on one subject in a day (18 Dec 2026, reports/Four signal proposals pre-registration - 18 Dec.md, E).

SVB's -60% day produced five WATCH alerts from different rules, and nothing said that they had landed on one name. When the third
distinct rule family is published for a subject inside 24 hours, one more alert is published that lists them. At most one a subject
each 24 hours. It declares ELEVATED and is ungraded, so the probation cap publishes it at WATCH until the price grader flags it.

Pure: records in, decisions out. The correlator keeps the records in Redis.
"""
from __future__ import annotations

from typing import Dict, Iterable, List, Optional, Sequence, Tuple

from shared.utils.producer_grades import rule_family

WINDOW_SEC = 24 * 3600
MIN_FAMILIES = 3
RECORDS_KEY = "sentinel:escalation:{subject}"       # sorted set: "<family>|<correlation id>" scored by epoch
SENT_KEY = "sentinel:escalation:sent:{subject}"     # set NX for WINDOW_SEC once an escalation is published
RULE_ID = "rule_trial_escalation"
# One name for every escalation, so the grader judges them as one family.
RULE_NAME = "Trial: Escalation, Three or More Independent Findings"
DECLARED_TIER = "ELEVATED"
SEP = "|"


def family_of(rule_name: str) -> str:
    """The family an alert counts under: its rule name without the subject a cascade rule appends."""
    return rule_family(str(rule_name or "")).strip()


def counts(rule_id: str, rule_name: str) -> bool:
    """Whether an alert counts towards escalation. The escalation itself does not."""
    return bool(family_of(rule_name)) and rule_id != RULE_ID and family_of(rule_name) != RULE_NAME


def member(rule_name: str, correlation_id: str) -> str:
    return f"{family_of(rule_name)}{SEP}{correlation_id}"


def parse(raw: object) -> Optional[Tuple[str, str]]:
    """(family, correlation id) from a stored member, or None for anything unreadable."""
    text = raw.decode() if isinstance(raw, bytes) else str(raw or "")
    family, sep, cid = text.rpartition(SEP)
    return (family, cid) if sep and family and cid else None


def families(records: Iterable[Tuple[str, str, float]], now: float) -> List[Tuple[str, str]]:
    """Distinct families inside the window ending at `now`, each with its earliest alert, in the order they arrived.

    `records` are (family, correlation id, epoch)."""
    first: Dict[str, Tuple[float, str]] = {}
    for fam, cid, at in records:
        if not fam or at <= now - WINDOW_SEC or at > now:
            continue
        if fam not in first or at < first[fam][0]:
            first[fam] = (at, cid)
    return [(fam, cid) for fam, (_, cid) in sorted(first.items(), key=lambda kv: kv[1][0])]


def escalates(records: Iterable[Tuple[str, str, float]], now: float) -> bool:
    return len(families(records, now)) >= MIN_FAMILIES


def headline(subject_name: str, fams: Sequence[str]) -> str:
    return f"{RULE_NAME}: {subject_name} ({len(fams)} findings in 24h: {'; '.join(fams)})"


def offline(alerts: Iterable[Tuple[str, str, str, float]]) -> List[Tuple[str, float, List[str]]]:
    """The escalations a stream of alerts would raise, with the same rules as the live path.

    `alerts` are (subject, rule id, rule name, epoch) in any order. Returns (subject, epoch, families) for each escalation. Used by
    the replays and by the count on stored alerts."""
    by_subject: Dict[str, List[Tuple[str, str, float]]] = {}
    sent: Dict[str, float] = {}
    out: List[Tuple[str, float, List[str]]] = []
    for i, (subject, rid, name, at) in enumerate(sorted(alerts, key=lambda a: a[3])):
        subj = str(subject or "").strip().upper()
        if not subj or not counts(rid, name):
            continue
        records = by_subject.setdefault(subj, [])
        records.append((family_of(name), str(i), float(at)))
        if subj in sent and at - sent[subj] < WINDOW_SEC:
            continue
        fams = families(records, float(at))
        if len(fams) >= MIN_FAMILIES:
            sent[subj] = float(at)
            out.append((subj, float(at), [f for f, _ in fams]))
    return out


__all__ = ["DECLARED_TIER", "MIN_FAMILIES", "RECORDS_KEY", "RULE_ID", "RULE_NAME", "SENT_KEY", "WINDOW_SEC", "counts",
           "escalates", "families", "family_of", "headline", "member", "offline", "parse"]
