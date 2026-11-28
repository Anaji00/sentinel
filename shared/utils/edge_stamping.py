"""Turning edge-survival verdicts into stamps on existing graph edges. Pure; the script does the reading and writing.

An edge id is "method:SOURCE:TARGET" (`EdgeSurvivalTracker.edge_id`). Only the two relation types whose edges carry survival tests are stamped,
and a stamp only ever adds two properties to an edge that already exists: nothing is created, removed or re-weighted.
"""
from __future__ import annotations

import json
from typing import Any, Dict, List, Mapping, Optional

RELATION_OF = {"pearson": "STATISTICALLY_CORRELATED_WITH", "granger": "GRANGER_CAUSES"}

STAMP_CYPHER = """
UNWIND $rows AS row
MATCH (a {name: row.source})-[r:%s]->(b {name: row.target})
SET r.replicated = row.replicated, r.last_survival_check = row.checked_at
RETURN count(r) AS stamped
"""


def stamp_row(edge_id: str, blob: Any) -> Optional[Dict[str, Any]]:
    """{relation, source, target, replicated, checked_at} for one stored verdict; None when the id or the verdict cannot be read, or the
    method has no relation to stamp (so an unreadable verdict is skipped, never read as a failure)."""
    parts = str(edge_id).split(":", 2)
    if len(parts) != 3 or parts[0] not in RELATION_OF or not parts[1] or not parts[2]:
        return None
    try:
        v = json.loads(blob.decode() if isinstance(blob, bytes) else blob) if not isinstance(blob, Mapping) else blob
        survived, at = v["survived"], float(v["at"])
    except (KeyError, TypeError, ValueError, AttributeError):
        return None
    if not isinstance(survived, bool):
        return None
    return {"relation": RELATION_OF[parts[0]], "source": parts[1], "target": parts[2], "replicated": survived, "checked_at": int(at * 1000)}


def by_relation(rows: List[Dict[str, Any]]) -> Dict[str, List[Dict[str, Any]]]:
    out: Dict[str, List[Dict[str, Any]]] = {}
    for r in rows:
        out.setdefault(r["relation"], []).append(r)
    return out


__all__ = ["RELATION_OF", "STAMP_CYPHER", "by_relation", "stamp_row"]
