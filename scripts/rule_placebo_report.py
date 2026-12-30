"""How often each correlation rule matches its own time against a week or more earlier (table rule_placebo_daily). Read only.

    MSYS_NO_PATHCONV=1 docker exec -w /app sentinel-factor-model python scripts/rule_placebo_report.py [days]

Read it beside the price grades (scripts/dump_producer_grades.py): a rule that matches no more than chance has found a busy stock, not an
event; one that matches more than chance may still say nothing about the price."""
import asyncio
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from shared.db import get_timescale  # noqa: E402
from shared.utils import rule_placebo  # noqa: E402
from shared.utils.correlation_switches import series_of  # noqa: E402

_SQL = """
    SELECT rule_id, rule_name, triggers, matched, matched_placebo, matched_both, unread, settings, code_version FROM rule_placebo_daily
    WHERE day > CURRENT_DATE - $1::int ORDER BY day
"""


async def main(days: int) -> None:
    rows = await (await get_timescale()).query(_SQL, days) or []
    for settings in sorted({series_of(str(r["settings"])) for r in rows}):
        print(f"\nLast {days} days, switches on: {settings}")
        print(f"{'rule':<42}{'days':>5}{'checked':>9}{'matched':>9}{'earlier':>9}{'times':>7}{'p':>8}  verdict")
        for t in rule_placebo.summary(r for r in rows if series_of(str(r["settings"])) == settings):
            times = "-" if t["times_chance"] is None else f"{t['times_chance']:.2f}"
            print(f"{t['rule_id'][:41]:<42}{t['days']:>5}{t['triggers']:>9}{t['matched']:>9}{t['matched_placebo']:>9}{times:>7}{t['p']:>8.3f}"
                  f"  {t['verdict']}")
        versions = {}
        for r in rows:
            if series_of(str(r["settings"])) == settings:
                versions.setdefault(str(r["rule_id"]), set()).add(r["code_version"])
        mixed = sorted(rule for rule, seen in versions.items() if len(seen) > 1)
        if mixed:
            print(f"Counted under more than one version of the code or the rule: {', '.join(mixed)}")
    if not rows:
        print("No counts yet: the first day is counted after 02:00 UTC on the day after the deploy.")


if __name__ == "__main__":
    asyncio.run(main(int(sys.argv[1]) if len(sys.argv) > 1 else 14))
