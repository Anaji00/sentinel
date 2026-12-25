"""The hand checks of rules on trial (shared/utils/trial_register.py has what each check must confirm).

    docker exec -w /app sentinel-factor-model python scripts/trial_checks.py status
    docker exec -w /app sentinel-factor-model python scripts/trial_checks.py list [rule_id]
    docker exec -w /app sentinel-factor-model python scripts/trial_checks.py record <alert id> right|wrong <https link> "<what it showed>" <who>

`list` shows only the alerts in a trial's sample that nobody has checked. `record` writes one row and never changes one. An alert for which
no public report can be found is wrong: the mark asks for the report."""
from __future__ import annotations

import argparse
import asyncio
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Literal, Mapping, Optional, Tuple
from uuid import UUID

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from pydantic import BaseModel, Field, HttpUrl  # noqa: E402

from shared.utils import trial_progress as tp  # noqa: E402
from shared.utils.trial_reader import alerts_and_checks, read_trials  # noqa: E402
from shared.utils.trial_register import BY_RULE, TRIALS, Trial  # noqa: E402

_WORDS_SQL = """
    SELECT correlation_id::text AS correlation_id, summary_headline, supporting_headlines, description FROM correlations
    WHERE correlation_id = ANY($1::uuid[])
"""
_RECORD_SQL = """
    INSERT INTO trial_checks (correlation_id, rule_id, detected_at, primary_entity_id, code_version, code_settings, verdict, source_url, note, checked_by)
    VALUES ($1::uuid, $2, $3::timestamptz, $4, $5, $6, $7, $8, $9, $10) ON CONFLICT (correlation_id) DO NOTHING RETURNING correlation_id
"""


class Check(BaseModel):
    alert: UUID
    verdict: Literal["right", "wrong"]
    link: HttpUrl
    note: str = Field(min_length=3, max_length=500)
    who: str = Field(min_length=2, max_length=60)


async def pending(db: Any, rule_id: Optional[str] = None) -> List[Tuple[Trial, Mapping[str, Any]]]:
    """Every unchecked alert in the samples, in register order."""
    by_rule, checks = await alerts_and_checks(db)
    return [(t, row) for t in TRIALS if t.kind in ("link", "alarm") and not t.paused and rule_id in (None, t.rule_id)
            for row in tp.link_sample(t, tp.current_alerts(t, by_rule.get(t.rule_id, ()))[0]) if str(row["correlation_id"]) not in checks]


async def record(db: Any, check: Check) -> str:
    waiting = {str(row["correlation_id"]): (t, row) for t, row in await pending(db)}
    found = waiting.get(str(check.alert))
    if found is None:
        return "Not recorded: this alert is not in a trial's sample, or it has already been checked."
    trial, row = found
    wrote = await db.query(_RECORD_SQL, str(check.alert), trial.rule_id, tp.when(row["detected_at"]), row.get("primary_entity_id"),
                           row.get("code_version"), row.get("code_settings"), check.verdict, str(check.link), check.note, check.who)
    return f"Recorded: {trial.title}, {check.verdict}." if wrote else "Not recorded: someone checked it a moment ago."


def status_line(p: Mapping[str, Any]) -> str:
    parts = [f"{p['title']:<52}{p['status']:<11}{p['alerts']:>5} alerts, {p['sessions']:>2} sessions"]
    if p["sample"]:
        parts.append(f"{p['checked']} of {p['sample']} checked, {p['right']} right")
    elif p["kind"] == "alarm":
        parts.append(f"{p['checked']} checked, {p['wrong']} false")
    if p["why"]:
        parts.append(p["why"])
    if p["unrecorded_change"]:
        parts.append(f"CHANGED {p['counts_from'][:16]}: record the restart in trial_register.py")
    return "; ".join(parts)


async def main(args: argparse.Namespace) -> int:
    from shared.db import get_timescale

    db = await get_timescale()
    if args.command == "record":
        said = await record(db, Check(alert=args.alert, verdict=args.verdict, link=args.link, note=args.note, who=args.who))
        print(said)
        return 0 if said.startswith("Recorded") else 1
    if args.command == "status":
        for p in await read_trials(db, None, datetime.now(timezone.utc)):
            print(status_line(p))
        print("Price, timing and release readings are on the scorecard page; the daily grader makes them.")
        return 0
    rows = await pending(db, args.rule_id)
    words: Dict[str, Mapping[str, Any]] = {
        str(w["correlation_id"]): w for w in await db.query(_WORDS_SQL, [str(r["correlation_id"]) for _, r in rows]) or []}
    for trial, row in rows:
        w = words.get(str(row["correlation_id"]), {})
        print(f"\n{row['correlation_id']}  {str(row['detected_at'])[:16]}  {row.get('primary_entity_id') or '-'}  [{trial.rule_id}]")
        print(f"  right if: {trial.right_if}")
        print(f"  {w.get('summary_headline') or ''}")
        for line in (w.get("supporting_headlines") or [])[:4]:
            print(f"  - {line}")
    print(f"\n{len(rows)} to check.")
    return 0


def parse(argv: Optional[List[str]] = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Hand checks of rules on trial")
    sub = p.add_subparsers(dest="command", required=True)
    sub.add_parser("status")
    sub.add_parser("list").add_argument("rule_id", nargs="?", choices=sorted(BY_RULE))
    r = sub.add_parser("record")
    for name in ("alert", "verdict", "link", "note", "who"):
        r.add_argument(name)
    return p.parse_args(argv)


if __name__ == "__main__":
    sys.exit(asyncio.run(main(parse())))
