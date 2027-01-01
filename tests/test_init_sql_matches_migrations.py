"""init.sql and the migrations must ask for the same continuous-aggregate policies.

Enrichment runs init.sql on every start. Asking for a refresh policy with
`if_not_exists` is a skip only when the offsets match the live policy; different
offsets raise "refresh interval overlaps". Migration 0076 rebuilt the monthly
rollup with a one-month offset while init.sql still said 30 days, and the next
restart of enrichment (31 Oct 2026) crash-looped it for four days: 7,124 failed
starts, and almost no events written. Nothing failed until a restart happened.
"""
from __future__ import annotations

import re
from pathlib import Path
from typing import Dict, Iterable, List, Tuple

from shared.db.migrate import MIGRATIONS

ROOT = Path(__file__).resolve().parents[1]
_POLICY = re.compile(
    r"add_continuous_aggregate_policy\(\s*'(?P<view>\w+)',\s*"
    r"start_offset\s*=>\s*INTERVAL\s*'(?P<start>[^']+)',\s*"
    r"end_offset\s*=>\s*INTERVAL\s*'(?P<end>[^']+)'"
)


def _policies(text: str) -> Dict[str, Tuple[str, str]]:
    """Each view's policy offsets; a later statement replaces an earlier one, as a rebuild does."""
    return {m["view"]: (m["start"], m["end"]) for m in _POLICY.finditer(text)}


def test_the_parser_sees_the_policies() -> None:
    assert len(_policies((ROOT / "shared/db/init.sql").read_text(encoding="utf-8"))) >= 6


def test_init_sql_asks_for_the_policies_the_migrations_left_in_place() -> None:
    init = _policies((ROOT / "shared/db/init.sql").read_text(encoding="utf-8"))
    live = _policies((ROOT / "shared/db/migrate.py").read_text(encoding="utf-8"))
    differ = {v: (init[v], live[v]) for v in init if v in live and init[v] != live[v]}
    assert not differ, f"init.sql would crash enrichment on its next start: {differ}"


_DROPPED = re.compile(r"(?:DROP MATERIALIZED VIEW(?: IF EXISTS)?\s+|remove_continuous_aggregate_policy\(\s*')(?P<view>\w+)")


def _clashes(steps: Iterable[Tuple[str, str]]) -> List[str]:
    """The steps that ask for other offsets than the policy standing when they run, which TimescaleDB refuses."""
    standing: Dict[str, Tuple[str, str]] = {}
    found = []
    for name, sql in steps:
        sql = re.sub(r"--[^\n]*", "", sql)
        for m in sorted([*_POLICY.finditer(sql), *_DROPPED.finditer(sql)], key=lambda m: m.start()):
            if m.re is _DROPPED:
                standing.pop(m["view"], None)
            elif standing.setdefault(m["view"], (m["start"], m["end"])) != (m["start"], m["end"]):
                found.append(f"{name}: {m['view']} {m['start']}/{m['end']}, standing {'/'.join(standing[m['view']])}")
    return found


def test_a_new_database_meets_no_policy_it_cannot_ask_for() -> None:
    """init.sql makes a new database, then every migration runs over it. On 1 January 2027 that stopped at 0005."""
    steps = [("init.sql", (ROOT / "shared/db/init.sql").read_text(encoding="utf-8")), *((m["version"], m["sql"] or "") for m in MIGRATIONS)]
    assert sum(len(_POLICY.findall(sql)) for _, sql in steps) >= 18, "the policies are read"
    assert not _clashes(steps)


def test_the_edited_step_leaves_old_and_new_databases_alike() -> None:
    """0005 was edited after it had been applied. That is safe only while 0076 drops what it made and makes it anew."""
    later = next(m["sql"] for m in MIGRATIONS if m["version"].startswith("0076_"))
    dropped = later.index("DROP MATERIALIZED VIEW IF EXISTS tradfi_bars_1mth CASCADE")
    assert dropped < later.index("CREATE MATERIALIZED VIEW tradfi_bars_1mth ") < later.index("add_continuous_aggregate_policy('tradfi_bars_1mth'")


def test_the_check_sees_a_clash_and_a_rebuild() -> None:
    ask = "SELECT add_continuous_aggregate_policy('v', start_offset => INTERVAL '365 days', end_offset => INTERVAL '{}');"
    first = ("init.sql", ask.format("1 month"))
    assert _clashes([first, ("a", ask.format("30 days"))]) == ["a: v 365 days/30 days, standing 365 days/1 month"]
    assert not _clashes([first, ("a", "DROP MATERIALIZED VIEW IF EXISTS v CASCADE;" + ask.format("30 days"))])
