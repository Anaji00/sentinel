"""Read-only. Decides whether NEWS_COMPANY_TABLE may be switched on: 300 live headlines labelled by hand, today's readers against the table.

Pass mark, set 24 Dec 2026 before any live headline was read: the table is right in at least 95% of the companies it names, and finds a
larger share of the labelled ones than today's readers. No model call, no write to any store.

1. Draw (prints one line per headline, prefixed "ROW ", with both readers' answers):
     docker compose exec -T enrichment python - draw < scripts/company_label_sample.py > sample.txt
2. Make the sheet, which shows the headline and never an answer:
     python scripts/company_label_sample.py sheet sample.txt labels.csv
   Fill `tickers`: every US-listed company the headline names, separated by spaces, or "-" for none.
3. Score:
     python scripts/company_label_sample.py score sample.txt labels.csv
A quicker look first: `differ` in place of `draw` takes only headlines on which the two readers disagreed (kept in the stored rows since
the shadow comparison was deployed). Labelled and scored the same way, it says which reader is right more often there. It cannot pass the
mark, which is about all headlines.
Draw at least two days after the 24 Dec name fixes are deployed: today's answer is read from the stored rows.
"""
from __future__ import annotations

import asyncio
import csv
import json
import math
import random
import sys
from pathlib import Path
from typing import Any, Dict, Iterable, List, Mapping, Set, Tuple

if "__file__" in globals():
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.path.insert(0, "/app")

SEED = 20261224
WANTED = 300
DAYS = 2
MIN_PRECISION = 0.95
STOCK_TAG = "subject:stock:"
# Two share classes of one company are one answer.
SAME = {"GOOG": "GOOGL", "FOXA": "FOX", "NWSA": "NWS", "BRK.A": "BRK.B", "BRK-A": "BRK.B", "BRK-B": "BRK.B"}
_SQL = """
    SELECT DISTINCT ON (headline) event_id, source, headline, primary_entity_id AS pid, primary_entity_type AS kind, tags
    FROM events
    WHERE type = 'headline' AND occurred_at > NOW() - ($1 || ' days')::interval AND length(headline) > 20
    ORDER BY headline, occurred_at
"""

_DIFFER_SQL = """
    SELECT DISTINCT ON (headline) event_id, source, headline, source_details->'story'->'company_check' AS said
    FROM events
    WHERE type = 'headline' AND occurred_at > NOW() - ($1 || ' days')::interval AND source_details->'story'->'company_check' ? 'table'
    ORDER BY headline, occurred_at
"""


def tickers(values: Iterable[str]) -> Set[str]:
    clean = {str(v).strip().upper() for v in values}
    return {SAME.get(v, v) for v in clean if v and v != "-"}


def todays_answer(row: Mapping[str, Any]) -> Set[str]:
    """The companies the stored row says the headline is about: its subject, if a company, and its stock tags."""
    found = [str(t)[len(STOCK_TAG):] for t in row.get("tags") or [] if str(t).startswith(STOCK_TAG)]
    return tickers(found + ([row["pid"]] if row.get("kind") == "company" and row.get("pid") else []))


def lower_bound(right: int, total: int) -> float:
    """The 95% Wilson lower bound of a share, so a small sample is seen as one."""
    if not total:
        return 0.0
    z, p = 1.96, right / total
    return (p + z * z / (2 * total) - z * math.sqrt(p * (1 - p) / total + z * z / (4 * total * total))) / (1 + z * z / total)


def score(answers: Mapping[str, Set[str]], labels: Mapping[str, Set[str]]) -> Dict[str, float]:
    """Precision and recall over company mentions, on the labelled headlines only."""
    named = right = wanted = 0
    for event_id, truth in labels.items():
        said = answers.get(event_id, set())
        named, right, wanted = named + len(said), right + len(said & truth), wanted + len(truth)
    return {"named": named, "right": right, "labelled": wanted, "precision": right / named if named else 0.0,
            "precision_at_least": lower_bound(right, named), "recall": right / wanted if wanted else 0.0}


def passes(old: Mapping[str, float], new: Mapping[str, float]) -> bool:
    return new["named"] > 0 and new["precision"] >= MIN_PRECISION and new["recall"] > old["recall"]


def read_rows(path: str) -> List[Dict[str, Any]]:
    # utf-8-sig, and utf-16 for a file PowerShell redirected.
    raw = Path(path).read_bytes()
    text = raw.decode("utf-16" if raw[:2] in (b"\xff\xfe", b"\xfe\xff") else "utf-8-sig")
    return [json.loads(line[4:]) for line in text.splitlines() if line.startswith("ROW ")]


def write_sheet(rows: List[Dict[str, Any]], path: str) -> None:
    if Path(path).exists():
        raise SystemExit(f"{path} exists already: it may hold labels. Name another file.")
    with open(path, "w", newline="", encoding="utf-8-sig") as f:
        out = csv.writer(f)
        out.writerow(["event_id", "headline", "tickers"])
        out.writerows([r["event_id"], r["headline"], ""] for r in rows)


def read_labels(path: str) -> Tuple[Dict[str, Set[str]], int]:
    """({event id: tickers}, headlines left blank). A blank cell is not "none": it was not labelled."""
    with open(path, newline="", encoding="utf-8-sig") as f:
        rows = list(csv.DictReader(f))
    done = {r["event_id"]: tickers((r["tickers"] or "").replace(",", " ").split()) for r in rows if (r["tickers"] or "").strip()}
    return done, len(rows) - len(done)


async def draw() -> None:
    from services.enrichment.company_table_cache import read_table
    from shared.db import get_redis, get_timescale
    from shared.utils.company_table import companies_in

    table = await read_table(await get_redis())
    if table is None:
        raise SystemExit("The SEC name table is not in Redis; nothing to compare.")
    rows = await (await get_timescale()).query(_SQL, str(DAYS))
    random.Random(SEED).shuffle(rows)
    for r in rows[:WANTED]:
        print("ROW " + json.dumps({"event_id": str(r["event_id"]), "source": r["source"], "headline": r["headline"], "today": sorted(todays_answer(r)),
                                   "table": sorted(tickers(t for t, _ in companies_in(r["headline"], table)))}))
    print(f"{min(len(rows), WANTED)} of {len(rows)} headlines in {DAYS} days; {len(table.names)} names", file=sys.stderr)


async def differ() -> None:
    from shared.db import get_timescale
    rows = await (await get_timescale()).query(_DIFFER_SQL, str(DAYS))
    random.Random(SEED).shuffle(rows)
    for r in rows[:WANTED // 3]:
        said = json.loads(r["said"]) if isinstance(r["said"], str) else r["said"]
        print("ROW " + json.dumps({"event_id": str(r["event_id"]), "source": r["source"], "headline": r["headline"], "differ": True,
                                   "today": sorted(tickers(said["today"])), "table": sorted(tickers(said["table"]))}))
    print(f"{min(len(rows), WANTED // 3)} of {len(rows)} headlines the readers disagree on in {DAYS} days", file=sys.stderr)


def report(rows: List[Dict[str, Any]], labels: Mapping[str, Set[str]], blank: int) -> bool:
    results = {who: score({r["event_id"]: set(r[who]) for r in rows}, labels) for who in ("today", "table")}
    print(f"{len(labels)} headlines labelled, {blank} left blank")
    for who, s in results.items():
        print(f"{who:6} named {s['named']:4} right {s['right']:4}  precision {s['precision']:.1%} (at least {s['precision_at_least']:.1%})  "
              f"found {s['recall']:.1%} of {s['labelled']}")
    if any(r.get("differ") for r in rows):
        better = {who: sum(set(r[who]) == labels[r["event_id"]] for r in rows if r["event_id"] in labels) for who in ("today", "table")}
        print(f"exactly right where they disagree: today {better['today']}, table {better['table']}. This sample cannot pass the mark; use draw.")
        return False
    ok = passes(results["today"], results["table"]) and blank == 0
    print("PASS: NEWS_COMPANY_TABLE=1 may be set" if ok else "NOT PASSED: leave NEWS_COMPANY_TABLE=0" + (" (label every headline first)" if blank else ""))
    for r in rows:
        if r["event_id"] in labels and set(r["table"]) != labels[r["event_id"]]:
            print(f"  table {r['table']} label {sorted(labels[r['event_id']])} | {r['headline'][:110]}")
    return ok


if __name__ == "__main__":
    step = sys.argv[1] if len(sys.argv) > 1 else ""
    if step == "draw":
        asyncio.run(draw())
    elif step == "differ":
        asyncio.run(differ())
    elif step == "sheet" and len(sys.argv) == 4:
        write_sheet(read_rows(sys.argv[2]), sys.argv[3])
    elif step == "score" and len(sys.argv) == 4:
        report(read_rows(sys.argv[2]), *read_labels(sys.argv[3]))
    else:
        raise SystemExit(__doc__)
