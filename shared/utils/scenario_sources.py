"""Scenario subjects no single alert supplies (13 Dec 2026). Pure: no I/O.

Sources beside the alert-by-alert path, all built only from stored alerts:

- convergence: three or more different alert families on one subject within a day;
- scout: a model reads the day's alerts and names connections between subjects,
  accepted only when every alert it cites exists;
- peers: stocks that move together and were all flagged for leaving their groups;
- ahead: a stock with alerts behind it that reports by the next session;
- followup: the measured peers of a confirmed scenario that have alerts of their own;
- supply: the suppliers and customers of a flagged company that have alerts of their own;
- breaking: a confirmed breaking story about a large listed company (SCENARIO_FROM_BREAKING).

None writes an alert row: the scenario attaches to the strongest existing
alert, so trading, case files and alert grading see nothing new.
"""
from __future__ import annotations

import logging
from collections import defaultdict
from datetime import datetime, timezone
from typing import Any, Dict, Iterable, List, Optional, Set, Tuple

from pydantic import BaseModel, Field, field_validator

from shared.models import AlertTier, CorrelationCluster
from shared.utils import breaking_news as bn
from shared.utils.producer_grades import graded_name, is_uninformative, rule_family
from shared.utils.quiet_failures import swallowed
from shared.utils.untrusted_text import sanitize_untrusted

logger = logging.getLogger("reasoning.scenario_sources")

CONVERGENCE_RULE_ID = "SCENARIO_CONVERGENCE"
SCOUT_RULE_ID = "SCENARIO_SCOUT"
PEERS_RULE_ID = "SCENARIO_PEERS"
AHEAD_RULE_ID = "SCENARIO_AHEAD"
FOLLOWUP_RULE_ID = "SCENARIO_FOLLOWUP"
SUPPLY_RULE_ID = "SCENARIO_SUPPLY"
BOARD_RULE_ID = "SCENARIO_BOARD"
BREAKING_RULE_ID = "SCENARIO_BREAKING"
# Sources whose scenarios are about more than one subject.
SEVERAL_SUBJECTS = frozenset({SCOUT_RULE_ID, PEERS_RULE_ID, FOLLOWUP_RULE_ID, SUPPLY_RULE_ID})
# Stocks measured moving against their peers (services/agents/divergence_watch.py). Until 13 Dec 2026 this was the
# map-link alert, which measured no move.
PEER_FAMILIES = frozenset(rule_family(n) for n in ("Stock Moving Against Its Peers on News",
                                                   "Stock Moving Against Its Peers, No News",
                                                   "Early Flag: Stock Against Its Peers Outside Regular Hours"))
MIN_PEER_GROUP = 3
MAX_PEER_GROUP = 6
MIN_AHEAD_FAMILIES = 2
MIN_FAMILIES = 3
# Stored tiers: 1 WATCH, 2 ALERT, 3 ELEVATED and up.
MIN_ANCHOR_TIER = 2
MAX_EVENTS = 10
MAX_ALERT_LINES = 8
SCOUT_MAX_ALERTS = 60
SCOUT_MAX_PROMPT_CHARS = 9000
SCOUT_MAX_PROPOSALS = 3
_TIERS = [AlertTier.WATCH, AlertTier.ALERT, AlertTier.ELEVATED, AlertTier.INTELLIGENCE, AlertTier.CRITICAL]


class AlertRow(BaseModel):
    """One stored alert, as much of it as choosing a subject needs."""

    correlation_id: str
    rule_id: str = ""
    rule_name: str
    tier: int
    detected_at: datetime
    subject: str
    headline: str = ""
    domain: str = ""
    trigger_event_id: str = ""
    supporting_event_ids: List[str] = Field(default_factory=list)
    # A scenario already hangs on this alert: it can be quoted, not attached to again.
    has_scenario: bool = False

    @property
    def family(self) -> str:
        return rule_family(self.rule_name)


class ScoutProposal(BaseModel):
    title: str = Field(min_length=8, max_length=200)
    mechanism: str = Field(min_length=20, max_length=600)
    alert_refs: List[str] = Field(min_length=2, max_length=8)
    tickers: List[str] = Field(default_factory=list, max_length=4)

    @field_validator("tickers")
    @classmethod
    def _symbols(cls, v: List[str]) -> List[str]:
        return [s for s in (str(t).strip().upper() for t in v) if 0 < len(s) <= 10 and s.replace(".", "").replace("-", "").isalnum()]


class ScoutOutput(BaseModel):
    proposals: List[ScoutProposal] = Field(default_factory=list, max_length=6)

    @field_validator("proposals", mode="before")
    @classmethod
    def _one_at_a_time(cls, v: Any) -> Any:
        """One badly formed proposal is dropped on its own, not with the others."""
        if not isinstance(v, list):
            return v
        kept: List[ScoutProposal] = []
        for item in v:
            try:
                kept.append(ScoutProposal.model_validate(item))
            except ValueError as exc:
                swallowed("reasoning.scout_proposal", exc, logger)
        return kept[:6]


def usable(rows: Iterable[AlertRow], retired: Set[str]) -> List[AlertRow]:
    """Alerts that may count: a subject, not a pattern record restating other alerts, and not a rule graded as noise."""
    return [r for r in rows if r.subject and not r.rule_id.startswith("PATTERN_") and not is_uninformative(graded_name(r.rule_id, r.rule_name), retired)]


def _strongest(rows: List[AlertRow]) -> AlertRow:
    return max(rows, key=lambda r: (r.tier, len(r.supporting_event_ids), r.detected_at))


def convergence_candidates(rows: Iterable[AlertRow], retired: Set[str], covered: Set[str]) -> List[Tuple[str, List[AlertRow]]]:
    """(subject, its alerts) with enough different families behind it, widest first. `covered` subjects already have a scenario."""
    by_subject: Dict[str, List[AlertRow]] = defaultdict(list)
    for r in usable(rows, retired):
        by_subject[r.subject.upper()].append(r)
    out = []
    for subject, alerts in by_subject.items():
        families = {r.family for r in alerts}
        if subject in covered or len(families) < MIN_FAMILIES or max(r.tier for r in alerts) < MIN_ANCHOR_TIER:
            continue
        out.append((subject, alerts))
    out.sort(key=lambda it: (len({r.family for r in it[1]}), max(r.tier for r in it[1]), len(it[1]), it[0]), reverse=True)
    return out


def shared_events(alerts: Iterable[AlertRow], already: str = "", limit: int = MAX_EVENTS) -> List[str]:
    """Events of every alert in turn, each one's trigger first, without the one `already` sent. Taken alert by alert, a first one with fifty events left none for the rest: the
    scenario "Tesla prediction market surge ... sector rally" (31 Dec 2026) was given ten Tesla events and none of RBRK, S or OKTA."""
    queues = [list(dict.fromkeys(e for e in [r.trigger_event_id, *r.supporting_event_ids] if e and e != already)) for r in alerts]
    out: List[str] = []
    for turn in range(max(map(len, queues), default=0)):
        for queue in queues:
            if turn < len(queue) and queue[turn] not in out:
                out.append(queue[turn])
                if len(out) >= limit:
                    return out
    return out


def merged_cluster(rule_id: str, rule_name: str, alerts: List[AlertRow], subjects: List[str], headline: str,
                   premise: str = "", fair: bool = False) -> Optional[CorrelationCluster]:
    """The generator's input for several stored alerts at once, anchored on the strongest one's row that has no
    scenario yet; None when every one has. The anchor's subject leads, so the scenario and its alert agree."""
    open_alerts = [r for r in alerts if not r.has_scenario]
    if not open_alerts:
        return None
    anchor = _strongest(open_alerts)
    spelling = {r.subject.upper(): r.subject for r in alerts}
    subjects = sorted((spelling.get(s.upper(), s) for s in subjects), key=lambda s: s.upper() != anchor.subject.upper())
    picked: Dict[Tuple[str, str], AlertRow] = {}
    for r in sorted(alerts, key=lambda r: (r.tier, r.detected_at), reverse=True):
        picked.setdefault((r.subject.upper(), r.family), r)
    lines = list(picked.values())[:MAX_ALERT_LINES]
    quoted = [f"- {r.subject}: {r.family}: {sanitize_untrusted(r.headline or r.rule_name, max_chars=140)}" for r in lines]
    events: List[str] = []
    for r in lines:
        for e in r.supporting_event_ids:
            if e and e not in events:
                events.append(e)
    description = (f"{premise}\n" if premise else "") + "Separate alerts, not yet shown to be one story:\n" + "\n".join(quoted)
    return CorrelationCluster(
        correlation_id=anchor.correlation_id,
        rule_id=rule_id,
        rule_name=rule_name,
        alert_tier=_TIERS[max(MIN_ANCHOR_TIER, min(anchor.tier, len(_TIERS))) - 1],
        primary_domain=anchor.domain or None,
        confidence_score=0.5,
        summary_headline=sanitize_untrusted(headline, max_chars=160),
        supporting_headlines=[sanitize_untrusted(r.headline, max_chars=160) for r in lines if r.headline][:5],
        metrics_summary={"alert_families": len({r.family for r in alerts}), "alerts": len(alerts),
                         "domain_count": len({r.domain for r in alerts if r.domain})},
        trigger_event_id=anchor.trigger_event_id or anchor.correlation_id,
        supporting_event_ids=shared_events(lines, anchor.trigger_event_id) if fair else events[:MAX_EVENTS],
        entity_ids=subjects,
        entity_names=subjects,
        description=description,
        tags=[rule_id.lower()],
    )


def scout_prompt(rows: Iterable[AlertRow], retired: Set[str]) -> Tuple[str, Dict[str, AlertRow]]:
    """The day's alerts as numbered lines (one per subject and family, strongest first) and what each number stands for."""
    latest: Dict[Tuple[str, str], AlertRow] = {}
    # Watch alerts are read too: a rule that only reaches Watch never prompted a connection (13 Dec 2026).
    for r in sorted(usable(rows, retired), key=lambda r: (r.tier, r.detected_at), reverse=True):
        latest.setdefault((r.subject.upper(), r.family), r)
    # Round-robin over families, so one busy family cannot fill the page.
    queues: Dict[str, List[AlertRow]] = defaultdict(list)
    for r in latest.values():
        queues[r.family].append(r)
    refs: Dict[str, AlertRow] = {}
    lines: List[str] = []
    size = 0
    while queues and len(refs) < SCOUT_MAX_ALERTS:
        for family in list(queues):
            r = queues[family].pop(0)
            if not queues[family]:
                del queues[family]
            ref = f"A{len(refs) + 1}"
            line = f"{ref} | {sanitize_untrusted(r.subject, max_chars=30)} | {family[:40]} | {sanitize_untrusted(r.headline, max_chars=110)}"
            if len(refs) >= SCOUT_MAX_ALERTS or size + len(line) > SCOUT_MAX_PROMPT_CHARS:
                return "\n".join(lines), refs
            refs[ref] = r
            lines.append(line)
            size += len(line) + 1
    return "\n".join(lines), refs


def accept_proposals(output: Optional[Any], refs: Dict[str, AlertRow], covered: Set[str]) -> List[Tuple[ScoutProposal, List[AlertRow], List[str]]]:
    """(proposal, its alerts, its subjects) for proposals that cite real alerts on at least two subjects, none already used."""
    out: List[Tuple[ScoutProposal, List[AlertRow], List[str]]] = []
    used: Set[str] = set()
    for p in getattr(output, "proposals", None) or []:
        cited = [refs[a] for a in dict.fromkeys(str(x).strip().upper() for x in p.alert_refs) if a in refs]
        subjects = list(dict.fromkeys(r.subject.upper() for r in sorted(cited, key=lambda r: r.tier, reverse=True)))
        # Watch alerts may support a connection; one alert above Watch has to carry it.
        if len(subjects) < 2 or set(subjects) <= (covered | used) or max(r.tier for r in cited) < MIN_ANCHOR_TIER:
            continue
        used.update(subjects)
        # The model's own tickers are not subjects: the caller adds the known ones after the instrument check.
        out.append((p, cited, subjects[:8]))
        if len(out) >= SCOUT_MAX_PROPOSALS:
            break
    return out


def _by_subject(rows: Iterable[AlertRow], retired: Set[str]) -> Dict[str, List[AlertRow]]:
    out: Dict[str, List[AlertRow]] = defaultdict(list)
    for r in usable(rows, retired):
        out[r.subject.upper()].append(r)
    return out


def _neighbours(pairs: Iterable[Tuple[str, str]]) -> Dict[str, Set[str]]:
    out: Dict[str, Set[str]] = defaultdict(set)
    for a, b in pairs:
        a, b = a.upper(), b.upper()
        if a != b:
            out[a].add(b)
            out[b].add(a)
    return out


def peer_groups(rows: Iterable[AlertRow], retired: Set[str], covered: Set[str],
                pairs: Iterable[Tuple[str, str]]) -> List[Tuple[List[str], List[AlertRow]]]:
    """(subjects, their strongest alert each) for stocks flagged for leaving their groups that move with one another.
    A group is one stock and its flagged peers, largest first; no stock is in two."""
    by_subject = {s: [r for r in v if r.family in PEER_FAMILIES] for s, v in _by_subject(rows, retired).items()}
    flagged = {s for s, v in by_subject.items() if v and s not in covered}
    near = _neighbours(pairs)
    hubs = sorted(flagged, key=lambda s: (-len(near.get(s, set()) & flagged), s))
    taken: Set[str] = set()
    out: List[Tuple[List[str], List[AlertRow]]] = []
    for hub in hubs:
        if hub in taken:
            continue
        others = sorted((near.get(hub, set()) & flagged) - taken,
                        key=lambda s: (_strongest(by_subject[s]).tier, s), reverse=True)
        group = [hub] + others[: MAX_PEER_GROUP - 1]
        if len(group) < MIN_PEER_GROUP:
            continue
        alerts = [_strongest(by_subject[s]) for s in group]
        if max(r.tier for r in alerts) < MIN_ANCHOR_TIER:
            continue
        taken.update(group)
        out.append((group, alerts))
    return out


def ahead_candidates(rows: Iterable[AlertRow], retired: Set[str], covered: Set[str],
                     reporting: Dict[str, str]) -> List[Tuple[str, str, List[AlertRow]]]:
    """(subject, report day, its alerts) for stocks reporting by the next session with more than one kind of alert."""
    out = []
    for subject, alerts in _by_subject(rows, retired).items():
        if subject not in reporting or subject in covered or len({r.family for r in alerts}) < MIN_AHEAD_FAMILIES \
                or max(r.tier for r in alerts) < MIN_ANCHOR_TIER:
            continue
        out.append((subject, reporting[subject], alerts))
    out.sort(key=lambda it: (len({r.family for r in it[2]}), max(r.tier for r in it[2]), it[0]), reverse=True)
    return out


def followups(rows: Iterable[AlertRow], retired: Set[str], covered: Set[str], confirmed: Iterable[Tuple[str, str]],
              pairs: Iterable[Tuple[str, str]]) -> List[Tuple[str, str, List[str], List[AlertRow]]]:
    """(confirmed subject, its headline, peers, their alerts): where a story that held might go next. Peers already
    written about are left out, and a peer with no alert of its own is not guessed at."""
    by_subject = _by_subject(rows, retired)
    near = _neighbours(pairs)
    out = []
    for source, headline in confirmed:
        peers = sorted(p for p in near.get(source.upper(), set()) if p in by_subject and p not in covered
                       and max(r.tier for r in by_subject[p]) >= MIN_ANCHOR_TIER)[:MAX_PEER_GROUP]
        if peers:
            out.append((source, headline, peers, [r for p in peers for r in by_subject[p]]))
    return out


def board_candidates(board: Iterable[Dict[str, Any]], rows: Iterable[AlertRow], retired: Set[str],
                     covered: Set[str], min_tier: int = 1) -> List[Tuple[str, List[str], List[AlertRow]]]:
    """(subject, its unusual kinds, its alerts) for each stock or fund on the subject board that has an alert of its own and no
    scenario yet, in the board's order (15 Dec 2026). A board entry without an alert has no row to attach a scenario to."""
    by_subject = _by_subject(rows, retired)
    out = []
    for entry in board:
        kind, _, name = str(entry.get("subject") or "").partition(":")
        name = name.upper()
        if kind not in ("stock", "market") or not name or name in covered or name not in by_subject:
            continue
        if max(r.tier for r in by_subject[name]) < min_tier:
            continue
        kinds = [str(r.get("kind")) for r in entry.get("readings") or [] if r.get("kind")]
        out.append((name, kinds, by_subject[name]))
    return out


def flagged(rows: Iterable[AlertRow], retired: Set[str]) -> List[Tuple[str, str]]:
    """(subject, its strongest alert's headline) for every subject flagged above Watch, strongest first."""
    best = [_strongest(v) for v in _by_subject(rows, retired).values()]
    return [(r.subject, r.headline or r.rule_name) for r in sorted(best, key=lambda r: (r.tier, r.detected_at), reverse=True)
            if r.tier >= MIN_ANCHOR_TIER]



# Older than this the market has had the news, and a restart must not write about yesterday.
BREAKING_FRESH_SEC = 6 * 3600.0
# One outlet tying a story to a company is often the feed's mistake: of 13 confirmed stories tagged with a company, 25 December 2026 to 1 January
# 2027, four had one such outlet, and three of those were wrong (Hezbollah protests were filed under LMT).
BREAKING_MIN_OUTLETS = 2


def breaking_companies(story: bn.Story) -> List[str]:
    """The companies enough of the story's outlets tie it to, the most widely tied first."""
    named = {c: sum(c in bn.companies(h, frozenset(story.companies)) for h in story.outlets.values()) for c in story.companies}
    return sorted((c for c, n in named.items() if n >= BREAKING_MIN_OUTLETS), key=lambda c: (-named[c], c))[:bn.MAX_COMPANIES]


def breaking_cluster(story: bn.Story, correlation_id: str, now: float) -> Optional[CorrelationCluster]:
    """The generator's input for one stored breaking story; None for one that is not confirmed, no longer fresh, or about no listed company."""
    if story.early or story.confirmed_at is None or now - story.confirmed_at > BREAKING_FRESH_SEC:
        return None
    companies = breaking_companies(story)
    if not companies:
        return None
    told = sorted(story.outlets.values(), key=lambda h: h.at)
    names = ", ".join(companies)
    lines = [f"- {h.source}: {sanitize_untrusted(h.title, max_chars=140)}" for h in told[:MAX_ALERT_LINES]]
    moves = [story.move_lines[c] for c in companies if c in story.move_lines]
    first = datetime.fromtimestamp(story.first.at, tz=timezone.utc)
    return CorrelationCluster(
        correlation_id=correlation_id,
        rule_id=BREAKING_RULE_ID,
        rule_name=f"Breaking News ({names})",
        alert_tier=AlertTier.ALERT,
        primary_domain="news",
        confidence_score=0.5,
        summary_headline=sanitize_untrusted(story.title, max_chars=160),
        supporting_headlines=[sanitize_untrusted(h.title, max_chars=160) for h in told[:5]],
        metrics_summary={"distinct_sources": len(told)},
        trigger_event_id=story.first.id,
        supporting_event_ids=[h.id for h in told if h.id != story.first.id][:MAX_EVENTS],
        primary_entity_id=companies[0],
        primary_entity_name=companies[0],
        entity_ids=companies,
        entity_names=companies,
        description="\n".join([
            f"Breaking news, carried by {len(told)} independent outlets since {first:%d %b %H:%M} UTC. Say what it changes for {names}, if anything, "
            "and what would show within days that it does not matter. The number of outlets is not evidence of its effect.", *lines, *moves]),
        tags=[BREAKING_RULE_ID.lower()],
    )


__all__ = ["AHEAD_RULE_ID", "AlertRow", "BOARD_RULE_ID", "BREAKING_RULE_ID", "CONVERGENCE_RULE_ID", "FOLLOWUP_RULE_ID", "PEERS_RULE_ID", "SCOUT_RULE_ID",
           "SEVERAL_SUBJECTS", "SUPPLY_RULE_ID", "flagged",
           "ScoutOutput", "ScoutProposal", "accept_proposals", "ahead_candidates", "board_candidates", "convergence_candidates", "followups",
           "merged_cluster", "peer_groups", "scout_prompt", "shared_events", "usable"]
