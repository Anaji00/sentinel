"""Read-only. Agents' answers with figures that are not in what they were given, with the input text, for a check by hand
(reports/Agent call horizons and confidence pre-registration - 24 Dec.md, part 3).
Run: docker exec -i -w /app sentinel-api_gateway python - < scripts/flagged_figures.py"""
import asyncio
import json
import sys

sys.path.insert(0, "/app")
from shared.db import get_timescale  # noqa: E402

_SQL = """
    SELECT agent_name, occurred_at, figures_checked, figures_unsupported, output_payload, figure_inputs FROM agent_telemetry
    WHERE figure_inputs IS NOT NULL
    UNION ALL SELECT job, occurred_at, figures_checked, figures_unsupported, answer, figure_inputs FROM model_job_checks WHERE figure_inputs IS NOT NULL
    ORDER BY occurred_at DESC LIMIT 30
"""


async def main() -> None:
    db = await get_timescale()
    rows = await db.query(_SQL) or []
    print(f"{len(rows)} flagged answers with their input")
    for i, r in enumerate(rows, 1):
        print(f"\n===== {i}. {r['agent_name']} {str(r['occurred_at'])[:16]}: {len(r['figures_unsupported'])} of {r['figures_checked']} not in the input: "
              f"{', '.join(r['figures_unsupported'])}")
        print("ANSWER:", json.dumps(r["output_payload"], ensure_ascii=False)[:3000])
        print("INPUT:", r["figure_inputs"])


asyncio.run(main())
