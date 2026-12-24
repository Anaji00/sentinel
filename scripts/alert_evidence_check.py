"""Read-only: of the events cited by the last 200 stored alerts, how many still open on the alert card. The bar set before building was 95%.

    docker exec -i -w /app sentinel-factor-model python - < scripts/alert_evidence_check.py

Read from standard input, because the containers mount services and shared but not this folder.
"""
import asyncio

from shared.db import get_timescale

BAR = 0.95
_SQL = """
    WITH latest AS (
        SELECT correlation_id, rule_name, detected_at, array_remove(array_prepend(trigger_event_id, supporting_event_ids), NULL) AS cited
        FROM correlations ORDER BY detected_at DESC LIMIT 200
    ), ids AS (
        SELECT DISTINCT l.correlation_id, l.rule_name, l.detected_at, c.id FROM latest l CROSS JOIN LATERAL unnest(l.cited) AS c(id)
    )
    SELECT i.rule_name, count(*) AS cited, count(*) FILTER (WHERE EXISTS (
        SELECT 1 FROM events e WHERE e.event_id = i.id AND e.occurred_at BETWEEN i.detected_at - INTERVAL '45 days' AND i.detected_at + INTERVAL '1 day'
    )) AS opened FROM ids i GROUP BY 1 ORDER BY 2 DESC
"""


async def main() -> None:
    rows = await (await get_timescale()).query(_SQL) or []
    cited, opened = sum(r["cited"] for r in rows), sum(r["opened"] for r in rows)
    if not cited:
        print("No stored alert cites an event.")
        return
    print(f"{opened} of {cited} cited events open ({opened / cited:.1%}); the bar is {BAR:.0%}: {'met' if opened / cited >= BAR else 'NOT met'}")
    for r in rows:
        if r["opened"] < r["cited"]:
            print(f"  {r['rule_name']}: {r['opened']} of {r['cited']}")


if __name__ == "__main__":
    asyncio.run(main())
