"""
shared/utils/lobbying.py

Federal lobbying by surveillance vendors (Senate Lobbying Disclosure Act
filings, lda.gov). Pure; the civic collector fetches.

Amounts follow the LDA: a lobbying firm reports the income it received from the
client; a company lobbying in-house reports its own expenses. Each filing is a
quarter (Q1-Q4) or a registration/amendment (no amount). Only the client's own
filings are counted -- money spent on its behalf by trade groups is not.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime
from typing import Any, Dict, List, Mapping, Optional, Sequence, Set, Tuple

LDA_API = "https://lda.gov/api/v1"

# Client name searches (LDA's client_name is a contains match) and the vendor
# each counts toward. Broad conglomerates (Amazon for Ring, Motorola's radio
# business) are named narrowly or left out.
LOBBY_CLIENTS: Tuple[Tuple[str, str], ...] = (
    ("Flock Group", "Flock Safety"), ("Flock Safety", "Flock Safety"),
    ("Axon Enterprise", "Axon"), ("Motorola Solutions", "Motorola Solutions"),
    ("Palantir", "Palantir"), ("SoundThinking", "SoundThinking"), ("ShotSpotter", "SoundThinking"),
    ("Clearview AI", "Clearview AI"), ("Rekor", "Rekor"), ("Cellebrite", "Cellebrite"),
    ("Skydio", "Skydio"), ("Dataminr", "Dataminr"), ("Babel Street", "Babel Street"),
    ("LexisNexis Risk", "LexisNexis Risk"), ("Fusus", "Fusus"),
)


def _money(x: Any) -> Optional[float]:
    try:
        return float(x) if x not in (None, "") else None
    except (TypeError, ValueError):
        return None


def parse_filings(body: Mapping[str, Any], vendor: str) -> List[Dict[str, Any]]:
    """LDA filings -> one row each: who lobbied, for how much, on what, whom."""
    out: List[Dict[str, Any]] = []
    for f in body.get("results") or []:
        uid = f.get("filing_uuid")
        if not uid:
            continue
        acts = f.get("lobbying_activities") or []
        issues = sorted({a.get("general_issue_code_display") for a in acts if a.get("general_issue_code_display")})
        entities = sorted({g.get("name") for a in acts for g in (a.get("government_entities") or []) if g.get("name")})
        desc = " | ".join(a.get("description").strip() for a in acts if (a.get("description") or "").strip())[:1500]
        income, expenses = _money(f.get("income")), _money(f.get("expenses"))
        posted = f.get("dt_posted")
        try:
            posted_d: Optional[date] = datetime.fromisoformat(str(posted)).date() if posted else None
        except ValueError:
            posted_d = None
        out.append({
            "filing_uuid": uid, "vendor": vendor, "client_name": (f.get("client") or {}).get("name"),
            "registrant": (f.get("registrant") or {}).get("name"), "year": f.get("filing_year"),
            "period": f.get("filing_period_display"), "filing_type": f.get("filing_type"),
            "amount": income if income is not None else expenses,
            "in_house": income is None and expenses is not None,
            "issues": issues, "entities": entities, "description": desc or None,
            "url": f.get("filing_document_url"), "posted": posted_d,
        })
    return out


def matches_vendor(client_name: Optional[str], query: str) -> bool:
    """LDA's contains match also returns unrelated clients ('Flock Group' could
    match a 'Flock Group Holdings' elsewhere); keep the query's own words."""
    return bool(client_name) and query.lower() in (client_name or "").lower()


# ── Phase 5: Quarterly Lobbying Spend-Spike & New-Issue Shock Detection ──────

_QUARTER_MAP = {
    "Q1": 1, "Q2": 2, "Q3": 3, "Q4": 4,
    "1ST QUARTER": 1, "2ND QUARTER": 2, "3RD QUARTER": 3, "4TH QUARTER": 4,
    "FIRST_QUARTER": 1, "SECOND_QUARTER": 2, "THIRD_QUARTER": 3, "FOURTH_QUARTER": 4,
}


def _parse_quarter(filing_type: Any, period: Any) -> Optional[int]:
    ft = str(filing_type or "").strip().upper()
    if ft in _QUARTER_MAP:
        return _QUARTER_MAP[ft]
    for prefix in ("Q1", "Q2", "Q3", "Q4"):
        if ft.startswith(prefix):
            return int(prefix[1])
    per = str(period or "").strip().upper()
    for label, q in _QUARTER_MAP.items():
        if label in per:
            return q
    return None


@dataclass(frozen=True)
class QuarterlyLobbying:
    entity: str
    parent_ticker: Optional[str]
    year: int
    quarter: int
    total_spend_usd: float
    filing_count: int
    issues: Tuple[str, ...]
    government_entities: Tuple[str, ...]


@dataclass(frozen=True)
class LobbyingShock:
    entity: str
    parent_ticker: Optional[str]
    year: int
    quarter: int
    current_spend_usd: float
    trailing_4q_avg_usd: float
    spike_ratio: float
    is_spend_spike: bool
    new_issues: Tuple[str, ...]
    government_entities: Tuple[str, ...]
    shock_score: float


def _latest_reports(filings: Sequence[Mapping[str, Any]]) -> List[Tuple[Mapping[str, Any], Any]]:
    """(filing, period), one for each client, filer and period: an amendment restates the whole report, so the later one replaces it.

    The period is the quarter as 1 to 4, or the period's own words for the half-year reports filed before 2008. None when it has none."""
    latest: Dict[Tuple[Any, ...], Tuple[Tuple[bool, str], Mapping[str, Any], Any]] = {}
    out: List[Tuple[Mapping[str, Any], Any]] = []
    for f in filings:
        year, period = f.get("year"), _parse_quarter(f.get("filing_type"), f.get("period")) or str(f.get("period") or "").strip().upper() or None
        client, registrant = _client(f), str(f.get("registrant") or "").strip().lower()
        # A registration carries topics and no amount; it replaces no report.
        if not year or not period or not client or not registrant or _money(f.get("amount")) is None:
            out.append((f, period))
            continue
        key = (client, registrant, bool(f.get("in_house")), int(year), period)
        # Amendments are typed 1A to 4A (1@ to 4@ for a closing report), and say so in words where the type is spelled out.
        kind = str(f.get("filing_type") or "").upper()
        rank = (str(f.get("posted") or ""), "AMEND" in kind or kind[1:2] in ("A", "@"))
        if key not in latest or rank >= latest[key][0]:
            latest[key] = (rank, f, period)
    return out + [(f, period) for _, f, period in latest.values()]


def _client(f: Mapping[str, Any]) -> str:
    return str(f.get("client_name") or f.get("vendor") or "").strip().lower()


def _own_reports(current: Sequence[Tuple[Mapping[str, Any], Any]]) -> Set[Tuple[str, int, Any]]:
    """(client, year, period) a company reported for itself."""
    return {(_client(f), int(f["year"]), period) for f, period in current if f.get("year") and f.get("in_house") and _money(f.get("amount"))}


def counted_reports(filings: Sequence[Mapping[str, Any]]) -> List[Dict[str, Any]]:
    """The filings whose amounts may be added up: a replaced report is left out, and a firm's report that the client's own report
    already includes stays with an amount of 0."""
    current = _latest_reports(filings or [])
    own = _own_reports(current)
    return [{**f, "amount": 0.0} if f.get("year") and not f.get("in_house") and (_client(f), int(f["year"]), period) in own else dict(f)
            for f, period in current]


def aggregate_quarterly_lobbying(
    filings: Sequence[Mapping[str, Any]],
    resolver: Any = None,
) -> List[QuarterlyLobbying]:
    """Aggregate LDA filings by (resolved parent ticker or entity, year, quarter).

    A company that reports for itself includes what it paid outside firms, so a client's own report stands in for the firms' reports."""
    buckets: Dict[Tuple[str, int, int], Dict[str, Any]] = {}
    current = [(f, q) for f, q in _latest_reports(filings or []) if f.get("year") and isinstance(q, int) and _client(f)]
    own_report = _own_reports(current)
    for f, q in current:
        year = f["year"]
        raw_client = str(f.get("client_name") or f.get("vendor") or "").strip()
        parent_ticker: Optional[str] = None
        if resolver is not None:
            hit = resolver.resolve_to_parent(raw_client, allow_ticker=False)
            if hit and hit.parent_ticker:
                parent_ticker = hit.parent_ticker
        entity_key = parent_ticker or str(f.get("vendor") or raw_client).strip()
        b = buckets.setdefault((entity_key, int(year), q), {
            "entity": entity_key,
            "parent_ticker": parent_ticker,
            "spend": 0.0,
            "count": 0,
            "issues": set(),
            "entities": set(),
        })
        amt = _money(f.get("amount"))
        counted_already = not f.get("in_house") and (raw_client.lower(), int(year), q) in own_report
        if amt is not None and amt > 0 and not counted_already:
            b["spend"] += amt
        b["count"] += 1
        for iss in f.get("issues") or []:
            if iss:
                b["issues"].add(str(iss).strip())
        for ent in f.get("entities") or []:
            if ent:
                b["entities"].add(str(ent).strip())

    out = [
        QuarterlyLobbying(
            entity=b["entity"],
            parent_ticker=b["parent_ticker"],
            year=y,
            quarter=q,
            total_spend_usd=round(b["spend"], 2),
            filing_count=b["count"],
            issues=tuple(sorted(b["issues"])),
            government_entities=tuple(sorted(b["entities"])),
        )
        for (_, y, q), b in sorted(buckets.items(), key=lambda kv: (kv[0][0], kv[0][1], kv[0][2]))
    ]
    return out


def detect_lobbying_shocks(
    quarterly: Sequence[QuarterlyLobbying],
    *,
    spike_multiple: float = 2.0,
    min_spend_usd: float = 50_000.0,
    include_quiet: bool = False,
) -> List[LobbyingShock]:
    """Flag quarterly lobbying spend jumps (> 2x trailing 4Q avg) and newly added issue codes. `include_quiet` also returns the quarters
    with neither, so that a stored shock an amendment took back can be corrected."""
    by_entity: Dict[str, List[QuarterlyLobbying]] = {}
    for row in quarterly:
        by_entity.setdefault(row.entity, []).append(row)

    shocks: List[LobbyingShock] = []
    for entity, rows in by_entity.items():
        ordered = sorted(rows, key=lambda r: (r.year, r.quarter))
        for i, cur in enumerate(ordered):
            if i == 0:
                continue
            trailing = ordered[max(0, i - 4):i]
            avg_spend = sum(r.total_spend_usd for r in trailing) / len(trailing)
            prev_issues: Set[str] = {iss for r in trailing for iss in r.issues}
            new_issues = tuple(sorted(set(cur.issues) - prev_issues))

            if avg_spend > 0:
                ratio = cur.total_spend_usd / avg_spend
            else:
                ratio = float("inf") if cur.total_spend_usd >= min_spend_usd else 0.0

            is_spike = cur.total_spend_usd >= min_spend_usd and ratio > spike_multiple
            if not is_spike and not new_issues and not include_quiet:
                continue

            bounded_ratio = round(min(ratio, 99.0), 3) if ratio != float("inf") else 99.0
            score = 0.0
            if is_spike:
                score += min(0.75, 0.45 + 0.10 * min(bounded_ratio - spike_multiple, 3.0))
            if new_issues:
                score += min(0.35, 0.15 * len(new_issues))
            shocks.append(LobbyingShock(
                entity=entity,
                parent_ticker=cur.parent_ticker,
                year=cur.year,
                quarter=cur.quarter,
                current_spend_usd=cur.total_spend_usd,
                trailing_4q_avg_usd=round(avg_spend, 2),
                spike_ratio=bounded_ratio,
                is_spend_spike=is_spike,
                new_issues=new_issues,
                government_entities=cur.government_entities,
                shock_score=round(min(1.0, score), 3),
            ))
    return shocks


def build_lobbying_graph_proposals(shocks: Sequence[LobbyingShock]) -> List[Dict[str, Any]]:
    """Build Neo4j Topics.ONTOLOGY_PROPOSALS linking lobbying companies to targeted agencies."""
    from shared.models.ontology import VALID_PREDICATES
    from shared.utils.edge_proposals import refusal_reason

    proposals: List[Dict[str, Any]] = []
    for s in shocks:
        src = s.parent_ticker or s.entity
        for agency in s.government_entities[:10]:
            if "LOBBIED" not in VALID_PREDICATES or refusal_reason("LOBBIED", src, agency, "lda_gov") is not None:
                continue
            proposals.append({
                "entity_id": src,
                "action": "LINK_ENTITY",
                "source": "lda_gov",
                "data": {
                    "source_label": "Company",
                    "target_id": agency,
                    "target_label": "GovernmentAgency",
                    "relation_type": "LOBBIED",
                    "confidence": s.shock_score,
                    "weight": s.shock_score,
                    "properties": {
                        "source": "lda_gov",
                        "year": s.year,
                        "quarter": s.quarter,
                        "spend_usd": s.current_spend_usd,
                        "spike_ratio": s.spike_ratio,
                        "new_issues": ",".join(s.new_issues)[:200],
                    },
                },
            })
    return proposals


__all__ = [
    "LDA_API",
    "LOBBY_CLIENTS",
    "LobbyingShock",
    "QuarterlyLobbying",
    "aggregate_quarterly_lobbying",
    "build_lobbying_graph_proposals",
    "counted_reports",
    "detect_lobbying_shocks",
    "matches_vendor",
    "parse_filings",
]
