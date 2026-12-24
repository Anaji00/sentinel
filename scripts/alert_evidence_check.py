"""Read-only: of the events cited by the last 200 stored alerts, how many still open on the alert card. The bar set before building was 95%.

    docker exec -i -w /app sentinel-factor-model python - < scripts/alert_evidence_check.py

Read from standard input, because the containers mount services and shared but not this folder. It asks the card's own rules which ids name an
event (24 Dec 2026): the first version also counted trigger ids that pattern and price alerts make up, which no stored event ever had.
"""
import asyncio
from collections import Counter

from shared.db import get_timescale
from shared.utils import alert_citations as cites

BAR = 0.95
_ALERTS_SQL = """
    SELECT rule_id, rule_name, detected_at, trigger_event_id, supporting_event_ids, supporting_headlines
    FROM correlations ORDER BY detected_at DESC LIMIT 200
"""
_EVENTS_SQL = "SELECT DISTINCT event_id::text AS id FROM events WHERE event_id = ANY($1::uuid[]) AND occurred_at BETWEEN $2::timestamptz AND $3::timestamptz"
_CITED_ALERTS_SQL = "SELECT correlation_id::text AS id FROM correlations WHERE correlation_id = ANY($1::uuid[]) AND detected_at BETWEEN $2::timestamptz AND $3::timestamptz"


async def main() -> None:
    db = await get_timescale()
    alerts = await db.query(_ALERTS_SQL) or []
    cited, opened, by_design = Counter(), Counter(), 0
    for a in alerts:
        ids = cites.cited_ids(a)
        if not ids:
            by_design += bool(cites.no_event(a))
            continue
        at = cites.moment(a["detected_at"])
        found = await db.query(_CITED_ALERTS_SQL if cites.cites_alerts(a) else _EVENTS_SQL, ids, at - cites.LOOKBACK, at + cites.LOOKAHEAD) or []
        cited[a["rule_name"]] += len(ids)
        opened[a["rule_name"]] += len(found)
    print(f"{by_design} of {len(alerts)} alerts cite no event because none set them off; their card says so.")
    total, good = sum(cited.values()), sum(opened.values())
    if not total:
        print("No other stored alert cites an event.")
        return
    print(f"{good} of {total} cited events open ({good / total:.1%}); the bar is {BAR:.0%}: {'met' if good / total >= BAR else 'NOT met'}")
    for name, n in cited.most_common():
        if opened[name] < n:
            print(f"  {name}: {opened[name]} of {n}")


if __name__ == "__main__":
    asyncio.run(main())
