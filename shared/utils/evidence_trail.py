"""
shared/utils/evidence_trail.py

Which stored event, measurement or headline each statement of a scenario stands on (24 Dec 2026). A scenario carried a list of the
events behind it and prose beside them, and a reader had to work out which figure came from where.

The writer's own prompt is read back as separate evidence lines. Each sentence is then matched to the lines that state its figures, in
the same unit and direction and to the precision written, and the names it uses. A match shows where a figure came from, not that the conclusion
drawn from it is right. A sentence that says what would happen may hold a figure of its own; it is marked as a projection.

Record only: nothing here changes a scenario's text, confidence or whether it is published.

Pure: texts in, a dictionary out.
"""
from __future__ import annotations

import re
from typing import Any, Dict, List, Mapping, Optional, Sequence

from shared.utils import fact_check

VERSION = 2                     # 2 from 24 Dec 2026: a figure no longer matches one written with the opposite sign
MAX_STATEMENTS = 30
MAX_ITEMS_PER_STATEMENT = 3
TEXT_CHARS = 300
TRACED, NAMED, PROJECTED, UNSUPPORTED, GENERAL = "traced", "named", "projected", "unsupported", "general"

_HEADER = re.compile(r"^=== (.+?) ===$")
# Section heading -> what its lines are, most direct evidence first; the order breaks ties between lines that match equally well.
_KINDS = (("RAW SIGNAL DATA", "event"), ("WHAT THE ALERT ITSELF MEASURED", "measurement"), ("SUBJECT", "alert"), ("ANOMALY CLUSTER", "alert"),
          ("RECENT NEWS", "headline"), ("STOCK FACTS", "stock_fact"), ("FACTS THE PLATFORM HOLDS", "stock_fact"), ("INSTRUMENTS EXPOSED", "instrument"),
          ("ENTITY GRAPH", "link"), ("A DEVELOPMENT POSED", "request"), ("DEVELOPMENTS", "background"), ("HISTORICAL PRECEDENTS", "background"),
          ("AGENT", "agent"))
_RANK = {kind: i for i, kind in enumerate(dict.fromkeys(k for _, k in _KINDS))}
_ALERT_LINES = ("Description:", "Tags:", "Alert Tier:")           # the rest of that section is about the detector
_SENTENCE = re.compile(r"(?<![A-Z]\.)(?<=[.!?])\s+(?=[A-Z0-9\"'(])")
_FORWARD = re.compile(r"\b(would|could|may|might|will|likely|expect(?:ed|s)?|if|should)\b", re.I)
_SPAN = re.compile(r"[\s-]*(?:hours?|days?|weeks?|months?|sessions?|minutes?|hrs?|[hd])\b", re.I)      # "within 72 hours" is a horizon
_PROPER = re.compile(r"\b[A-Z][A-Za-z&'’]*[a-z](?:\s+(?:of\s+|the\s+)?[A-Z][A-Za-z&'’]*[a-z])+\b")
_OPENERS = frozenset({"the", "this", "that", "these", "those", "a", "an", "if", "when", "while", "since", "because", "such", "both", "no",
                      "given", "with", "despite", "however", "although", "after", "before", "in", "on", "as", "its", "their", "any", "recent"})


def items_of(prompt: str, event_ids: Mapping[str, str]) -> List[Dict[str, Any]]:
    """The evidence lines the writer was shown. `event_ids` maps an event's table row, as written into the prompt, to its id."""
    out: List[Dict[str, Any]] = []
    kind: Optional[str] = None
    heading, in_note = "", False
    for raw in (prompt or "").splitlines():
        line = raw.strip()
        if found := _HEADER.match(line):
            heading = found[1]
            if heading == "TASK":
                break
            kind = next((k for start, k in _KINDS if heading.startswith(start)), "background")
            in_note = False
            continue
        if line.startswith("Task:"):
            break
        if in_note or line.startswith("("):              # the prompt's own remarks to the writer
            in_note = not line.endswith(")")
            continue
        if kind is None or len(line) < 4 or line.startswith(("<<<", "The lines below were ingested", "| Timestamp", "| ---", "...[", "[RECENT")):
            continue
        if heading == "ANOMALY CLUSTER" and not line.startswith(_ALERT_LINES):
            continue
        out.append({"id": f"e{len(out) + 1}", "kind": kind, "text": line.removeprefix("- ").removeprefix("• "), "event_id": event_ids.get(line)})
    return out


def sentences(text: Any) -> List[str]:
    return [s.strip() for s in _SENTENCE.split(str(text or "").strip()) if s.strip()]


def _names_in(sentence: str, known: Sequence[str]) -> List[str]:
    """Names the sentence uses: the cluster's own, then any other written like one ("Strait of Hormuz")."""
    found = [n for n in known if _says(sentence, n)]
    for match in _PROPER.finditer(sentence):
        words = match[0].split()
        while words and words[0].lower() in _OPENERS:
            words.pop(0)
        name = " ".join(words)
        if len(words) >= 2 and not any(name.lower() in f.lower() or f.lower() in name.lower() for f in found):
            found.append(name)
    return found


def _says(text: str, name: str) -> bool:
    # A short ticker must be written as one: "it" is not IT.
    return bool(re.search(rf"(?<![A-Za-z0-9]){re.escape(name)}(?![A-Za-z0-9])", text, 0 if len(name) <= 5 else re.I))


def _statement(sentence: str, items: Sequence[Mapping[str, Any]], given: Sequence[Sequence[fact_check.Figure]], known: Sequence[str]) -> Dict[str, Any]:
    covers: Dict[int, set] = {}
    missing: List[str] = []
    figures = names = 0
    projected = False
    for text, where in fact_check.trace_figures(sentence, given):
        if where:
            figures += 1
            for i in where:
                covers.setdefault(i, set()).add(text)
        elif re.search(rf"(?<![\d.]){re.escape(text)}{_SPAN.pattern}", sentence, re.I):
            continue
        elif _FORWARD.search(sentence):
            projected = True
        else:
            missing.append(text)
    for name in _names_in(sentence, known):
        where = [i for i, item in enumerate(items) if _says(item["text"], name)]
        names += bool(where)
        for i in where:
            covers.setdefault(i, set()).add(name)
        if not where:
            missing.append(name)
    chosen: List[int] = []
    left = set().union(*covers.values()) if covers else set()
    while left and len(chosen) < MAX_ITEMS_PER_STATEMENT:
        best = min(covers, key=lambda i: (-len(covers[i] & left), _RANK.get(items[i]["kind"], 99), i))
        if not covers[best] & left:
            break
        chosen.append(best)
        left -= covers[best]
    status = (UNSUPPORTED if missing else PROJECTED if projected else TRACED if figures else NAMED if names else GENERAL)
    return {"text": sentence[:TEXT_CHARS], "status": status, "missing": missing, "items": [items[i]["id"] for i in chosen]}


def _shown(item: Mapping[str, Any]) -> str:
    """The line as a reader sees it: an event's table row becomes a sentence."""
    cells = [c.strip() for c in item["text"].strip("|").split("|")]
    if item["kind"] != "event" or len(cells) != 7:
        return item["text"][:TEXT_CHARS]
    when, kind, source, entity, _, detail, score = cells
    return f"{when.replace('T', ' ')} UTC, {kind.replace('_', ' ')} from {source}, {entity}: {detail} (anomaly score {score})"[:TEXT_CHARS]


def build(scenario: Any, prompt: str, event_ids: Mapping[str, str], names: Sequence[str]) -> Dict[str, Any]:
    """The trail of one scenario: its statements, the evidence lines they cite, and how many statements there are of each status."""
    items = items_of(prompt, event_ids)
    given = [fact_check.figures(fact_check.without_dates(i["text"])) for i in items]
    known = [n for n in dict.fromkeys(str(n).strip() for n in names) if len(n) >= 2]
    hypotheses = [h if isinstance(h, Mapping) else h.model_dump() for h in scenario.hypotheses or []]
    rationale = str(scenario.confidence_rationale or "").split("[Fact check:")[0]
    parts = [("headline", None, [str(scenario.headline or "")]), ("significance", None, sentences(scenario.significance)),
             *[("mechanism", n, sentences(h.get("mechanism"))) for n, h in enumerate(hypotheses)], ("rationale", None, sentences(rationale))]
    statements = [{"part": part, "hypothesis": n, **_statement(s, items, given, known)} for part, n, found in parts for s in found if s][:MAX_STATEMENTS]
    cited = {i for s in statements for i in s["items"]}
    counts: Dict[str, int] = {}
    for s in statements:
        counts[s["status"]] = counts.get(s["status"], 0) + 1
    return {"version": VERSION, "statements": statements, "counts": counts, "evidence_lines": len(items),
            "items": {i["id"]: {"kind": i["kind"], "text": _shown(i), "event_id": i["event_id"]} for i in items if i["id"] in cited}}


__all__ = ["VERSION", "build", "items_of", "sentences"]
