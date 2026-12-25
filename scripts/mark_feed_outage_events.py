"""Mark the "ship went dark" events that a dead ship feed produced, and the alerts they triggered, so that nothing counts them.

AISStream stopped at 07:56 UTC on 23 December 2026 and the gap detector read the silence as ships vanishing: 152 events in the next
24 hours, which triggered 61 alerts. Nothing is deleted. Every changed row's old values go into void_feed_outage_23dec first, in the
same transaction, and --undo puts them back.

Run on the host with the app on the path (scripts/ is not mounted). Read-only unless --apply or --undo:
    docker exec -i -w /app sentinel-factor-model python - < scripts/mark_feed_outage_events.py
    docker exec -i -w /app sentinel-factor-model python - --apply --events 152 --alerts 61 < scripts/mark_feed_outage_events.py
    docker exec -i -w /app sentinel-factor-model python - --undo < scripts/mark_feed_outage_events.py
--apply refuses unless --events and --alerts equal what it finds. --hours N widens the window from 24.

What a mark is, chosen so that readers skip the row without a change to any of them:
- events and signal_event_archive: type vessel_dark becomes infrastructure_degraded, which is what happened and which no rule, baseline
  or signal study reads; score 0; tags only void_feed_outage; the headline says it is void.
- correlations: rule_id and rule_name get a void prefix, so the rule's own record, grades and trials do not see the alert; tier 1.
- correlation_rarity and rule_placebo_daily: the same rule_id prefix. Placebo rows are per rule and day, so the whole day is left out.
- subject_readings: the shipping readings of the affected days get a void kind; a day without readings is not history.
- oil_flow_daily: the false events are taken out of the two dark-ship counts.
- Redis: the false gaps are taken off each region's list of usual gaps, only where the list still holds exactly those values.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import sys
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from typing import Any, Mapping, Optional, Sequence

FEED_STOPPED = datetime(2026, 12, 23, 7, 56, tzinfo=timezone.utc)
SAVED = "void_feed_outage_23dec"
TAG = "void_feed_outage"
VOID = "void:"
VOID_NAME = "Void, ship feed outage: "
GAP_SAMPLES_KEY = "sentinel:maritime:gap_samples:{region}"          # services/enrichment/anomaly_scorer.py
REDIS_SAVED_KEY = "sentinel:maritime:gap_samples_void_23dec"
TIMEOUT = 300

# Rules that read vessel_dark, beside those whose alerts are marked: their placebo counts of these days hold the false events too.
SHIP_RULES = ["rule_maritime_chokepoint_evasion", "rule_physical_disruption_repricing", "rule_trial_dark_then_spoof",
              "rule_trial_asset_move_with_ships"]

FALSE_EVENTS = """
    SELECT event_id, occurred_at, collected_at, region, primary_entity_id, primary_entity_name, headline,
           (vessel_data->>'gap_hours')::float AS gap_hours, vessel_data->>'vessel_type' AS vessel_type
    FROM events WHERE type = 'vessel_dark' AND source = 'gap_detector' AND occurred_at >= $1 AND occurred_at < $2
    ORDER BY occurred_at, event_id
"""
FALSE_ALERTS = """
    SELECT correlation_id, rule_id, rule_name, alert_tier, detected_at, primary_entity_name FROM correlations
    WHERE trigger_event_id = ANY($1::uuid[]) AND coalesce(rule_id, '') NOT LIKE 'void:%' ORDER BY detected_at, correlation_id
"""
# Told, not changed: these rest on the false events in part, or were written from a marked alert.
ALSO_CITING = """
    SELECT rule_id, count(*) AS n FROM correlations
    WHERE supporting_event_ids && $1::uuid[] AND NOT (correlation_id = ANY($2::uuid[])) GROUP BY 1 ORDER BY 2 DESC
"""
SCENARIOS = "SELECT count(*) FROM scenarios WHERE correlation_id = ANY($1::uuid[])"

CREATE_SAVED = f"""
    CREATE TABLE IF NOT EXISTS {SAVED} (
        tbl TEXT NOT NULL, row_key TEXT NOT NULL, old JSONB NOT NULL, voided_at TIMESTAMPTZ NOT NULL DEFAULT now(), PRIMARY KEY (tbl, row_key))
"""

_EVENT_OLD = "jsonb_build_object('type', type, 'headline', headline, 'tags', to_jsonb(tags){})"
SAVE_EVENTS = f"""
    INSERT INTO {SAVED} (tbl, row_key, old)
    SELECT 'events', event_id::text, {_EVENT_OLD.format(", 'anomaly_score', anomaly_score")} FROM events
    WHERE event_id = ANY($1::uuid[]) AND occurred_at >= $2 AND occurred_at < $3
"""
MARK_EVENTS = """
    UPDATE events SET type = 'infrastructure_degraded', headline = 'VOID (the ship feed was down): ' || coalesce(headline, ''),
           tags = ARRAY[$4::text], anomaly_score = 0
    WHERE event_id = ANY($1::uuid[]) AND occurred_at >= $2 AND occurred_at < $3
"""
UNDO_EVENTS = f"""
    UPDATE events e SET type = s.old->>'type', headline = s.old->>'headline', anomaly_score = (s.old->>'anomaly_score')::float,
           tags = CASE WHEN jsonb_typeof(s.old->'tags') = 'array' THEN ARRAY(SELECT jsonb_array_elements_text(s.old->'tags')) END
    FROM {SAVED} s WHERE s.tbl = 'events' AND e.event_id = s.row_key::uuid AND e.occurred_at >= $1 AND e.occurred_at < $2
"""

SAVE_ARCHIVE = f"""
    INSERT INTO {SAVED} (tbl, row_key, old)
    SELECT DISTINCT ON (event_id) 'signal_event_archive', event_id, {_EVENT_OLD.format("")} FROM signal_event_archive
    WHERE event_id = ANY($1::text[]) AND type = 'vessel_dark' AND created_at >= $2 AND created_at < $3::timestamptz + INTERVAL '2 days'
"""
MARK_ARCHIVE = """
    UPDATE signal_event_archive SET type = 'infrastructure_degraded', tags = ARRAY[$4::text],
           headline = 'VOID (the ship feed was down): ' || coalesce(headline, '')
    WHERE event_id = ANY($1::text[]) AND type = 'vessel_dark' AND created_at >= $2 AND created_at < $3::timestamptz + INTERVAL '2 days'
"""
UNDO_ARCHIVE = f"""
    UPDATE signal_event_archive e SET type = s.old->>'type', headline = s.old->>'headline',
           tags = CASE WHEN jsonb_typeof(s.old->'tags') = 'array' THEN ARRAY(SELECT jsonb_array_elements_text(s.old->'tags')) END
    FROM {SAVED} s WHERE s.tbl = 'signal_event_archive' AND e.event_id = s.row_key
      AND e.created_at >= $1 AND e.created_at < $2::timestamptz + INTERVAL '2 days'
"""

SAVE_ALERTS = f"""
    INSERT INTO {SAVED} (tbl, row_key, old)
    SELECT 'correlations', correlation_id::text, jsonb_build_object('rule_id', rule_id, 'rule_name', rule_name, 'alert_tier', alert_tier,
           'status', status, 'summary_headline', summary_headline, 'tags', to_jsonb(tags))
    FROM correlations WHERE correlation_id = ANY($1::uuid[])
"""
MARK_ALERTS = """
    UPDATE correlations SET rule_id = $2::text || rule_id, rule_name = $3::text || coalesce(rule_name, ''), alert_tier = 1, status = 'void',
           summary_headline = 'VOID (the ship feed was down): ' || coalesce(summary_headline, ''), tags = ARRAY[$4::text]
    WHERE correlation_id = ANY($1::uuid[])
"""
UNDO_ALERTS = f"""
    UPDATE correlations c SET rule_id = s.old->>'rule_id', rule_name = s.old->>'rule_name', alert_tier = (s.old->>'alert_tier')::int,
           status = s.old->>'status', summary_headline = s.old->>'summary_headline',
           tags = CASE WHEN jsonb_typeof(s.old->'tags') = 'array' THEN ARRAY(SELECT jsonb_array_elements_text(s.old->'tags')) END
    FROM {SAVED} s WHERE s.tbl = 'correlations' AND c.correlation_id = s.row_key::uuid
"""

SAVE_RARITY = f"""
    INSERT INTO {SAVED} (tbl, row_key, old)
    SELECT 'correlation_rarity', correlation_id::text, jsonb_build_object('rule_id', rule_id, 'rule_name', rule_name)
    FROM correlation_rarity WHERE correlation_id = ANY($1::uuid[])
"""
MARK_RARITY = """
    UPDATE correlation_rarity SET rule_id = $2::text || rule_id, rule_name = $3::text || rule_name WHERE correlation_id = ANY($1::uuid[])
"""
UNDO_RARITY = f"""
    UPDATE correlation_rarity r SET rule_id = s.old->>'rule_id', rule_name = s.old->>'rule_name'
    FROM {SAVED} s WHERE s.tbl = 'correlation_rarity' AND r.correlation_id = s.row_key::uuid
"""

SAVE_PLACEBO = f"""
    INSERT INTO {SAVED} (tbl, row_key, old)
    SELECT 'rule_placebo_daily', day::text || '|' || rule_id, jsonb_build_object('day', day, 'rule_id', rule_id, 'rule_name', rule_name)
    FROM rule_placebo_daily WHERE day = ANY($1::date[]) AND rule_id = ANY($2::text[])
"""
MARK_PLACEBO = """
    UPDATE rule_placebo_daily SET rule_id = $3::text || rule_id, rule_name = $4::text || rule_name
    WHERE day = ANY($1::date[]) AND rule_id = ANY($2::text[])
"""
# The job counts yesterday again when its row is gone, so a day can hold both; the new count is the right one and stays.
UNDO_PLACEBO = f"""
    UPDATE rule_placebo_daily p SET rule_id = s.old->>'rule_id', rule_name = s.old->>'rule_name'
    FROM {SAVED} s WHERE s.tbl = 'rule_placebo_daily' AND p.day = (s.old->>'day')::date AND p.rule_id = '{VOID}' || (s.old->>'rule_id')
      AND NOT EXISTS (SELECT 1 FROM rule_placebo_daily q WHERE q.day = p.day AND q.rule_id = s.old->>'rule_id')
"""

SAVE_READINGS = f"""
    INSERT INTO {SAVED} (tbl, row_key, old)
    SELECT 'subject_readings', day::text || '|' || subject, jsonb_build_object('day', day, 'subject', subject)
    FROM subject_readings WHERE day = ANY($1::date[]) AND kind = 'shipping'
"""
MARK_READINGS = "UPDATE subject_readings SET kind = $2::text || kind WHERE day = ANY($1::date[]) AND kind = 'shipping'"
UNDO_READINGS = f"""
    UPDATE subject_readings r SET kind = 'shipping' FROM {SAVED} s
    WHERE s.tbl = 'subject_readings' AND r.day = (s.old->>'day')::date AND r.subject = s.old->>'subject' AND r.kind = '{VOID}shipping'
"""

SAVE_OIL = f"""
    INSERT INTO {SAVED} (tbl, row_key, old)
    SELECT 'oil_flow_daily', day::text || '|' || site || '|' || metric,
           jsonb_build_object('day', day, 'site', site, 'metric', metric, 'value', value, 'n', n)
    FROM oil_flow_daily WHERE day = $1::date AND site = $2 AND metric = $3
"""
MARK_OIL = """
    UPDATE oil_flow_daily SET value = greatest(0, value - $4::float), n = greatest(0, n - $5::int)
    WHERE day = $1::date AND site = $2 AND metric = $3
"""
UNDO_OIL = f"""
    UPDATE oil_flow_daily o SET value = (s.old->>'value')::float, n = (s.old->>'n')::int FROM {SAVED} s
    WHERE s.tbl = 'oil_flow_daily' AND o.day = (s.old->>'day')::date AND o.site = s.old->>'site' AND o.metric = s.old->>'metric'
"""
UNDO = (("events", UNDO_EVENTS, True), ("signal_event_archive", UNDO_ARCHIVE, True), ("correlations", UNDO_ALERTS, False),
        ("correlation_rarity", UNDO_RARITY, False), ("rule_placebo_daily", UNDO_PLACEBO, False),
        ("subject_readings", UNDO_READINGS, False), ("oil_flow_daily", UNDO_OIL, False))


def false_samples(stored: Sequence[float], gaps: Sequence[float]) -> Optional[int]:
    """How many of the newest stored gaps are the false ones, or None when they are not exactly those. `gaps` are rounded to a tenth."""
    head = list(stored[:len(gaps)])
    if len(head) < len(gaps):
        return None
    return len(gaps) if all(abs(a - b) <= 0.051 for a, b in zip(sorted(head), sorted(gaps))) else None


def oil_changes(events: Sequence[Mapping[str, Any]]) -> dict[tuple[Any, str, str], tuple[int, int]]:
    """(day, site, metric) to (false events, false ships), counted as services/agents/oil_flow_job.py counts them."""
    from shared.utils.oil_flow import site_key

    out: dict[tuple[Any, str, str], tuple[int, int]] = {}
    groups: dict[tuple[Any, str], list[Mapping[str, Any]]] = defaultdict(list)
    for e in events:
        if e["region"] is not None:
            groups[(e["occurred_at"].astimezone(timezone.utc).date(), site_key(str(e["region"])))].append(e)
    for (day, site), rows in groups.items():
        ships = len({r["primary_entity_id"] for r in rows})
        out[(day, site, "dark_events")] = (len(rows), ships)
        out[(day, site, "dark_tanker_events")] = (sum(1 for r in rows if r["vessel_type"] == "Tanker"), ships)
    return out


async def find(conn: Any, start: datetime, end: datetime) -> tuple[list[Any], list[Any]]:
    events = await conn.fetch(FALSE_EVENTS, start, end, timeout=TIMEOUT)
    return events, await conn.fetch(FALSE_ALERTS, [e["event_id"] for e in events], timeout=TIMEOUT)


async def report(conn: Any, events: Sequence[Any], alerts: Sequence[Any], end: datetime) -> None:
    for e in events:
        print("EVENT", e["event_id"], e["occurred_at"].isoformat(timespec="seconds"), e["region"], e["primary_entity_name"], f"{e['gap_hours']}h")
    for a in alerts:
        print("ALERT", a["correlation_id"], a["detected_at"].isoformat(timespec="seconds"), a["rule_id"], f"tier {a['alert_tier']}", a["primary_entity_name"])
    event_ids, alert_ids = [e["event_id"] for e in events], [a["correlation_id"] for a in alerts]
    by_rule: dict[str, int] = defaultdict(int)
    for a in alerts:
        by_rule[a["rule_id"]] += 1
    print("ALERTS BY RULE", dict(sorted(by_rule.items(), key=lambda kv: -kv[1])))
    later = await conn.fetch(FALSE_EVENTS, end, datetime.now(timezone.utc), timeout=TIMEOUT)
    print(f"LATER, not marked: {len(later)} more gap detector events after the window (use --hours to include them)")
    print("ALSO CITING the events as support, not marked:", {r["rule_id"]: r["n"] for r in await conn.fetch(ALSO_CITING, event_ids, alert_ids, timeout=TIMEOUT)})
    print("SCENARIOS written from the alerts, not marked:", await conn.fetchval(SCENARIOS, alert_ids, timeout=TIMEOUT))


async def mark(conn: Any, events: Sequence[Any], alerts: Sequence[Any], start: datetime, end: datetime) -> None:
    """All the database marks. Runs inside the caller's transaction."""
    ids, alert_ids = [e["event_id"] for e in events], [a["correlation_id"] for a in alerts]
    text_ids = [str(i) for i in ids]
    days = sorted({e[k].astimezone(timezone.utc).date() for e in events for k in ("occurred_at", "collected_at")})
    rules = sorted({a["rule_id"] for a in alerts} | set(SHIP_RULES))
    steps = (("events", SAVE_EVENTS, (ids, start, end), MARK_EVENTS, (ids, start, end, TAG)),
             ("signal_event_archive", SAVE_ARCHIVE, (text_ids, start, end), MARK_ARCHIVE, (text_ids, start, end, TAG)),
             ("correlations", SAVE_ALERTS, (alert_ids,), MARK_ALERTS, (alert_ids, VOID, VOID_NAME, TAG)),
             ("correlation_rarity", SAVE_RARITY, (alert_ids,), MARK_RARITY, (alert_ids, VOID, VOID_NAME)),
             ("rule_placebo_daily", SAVE_PLACEBO, (days, rules), MARK_PLACEBO, (days, rules, VOID, VOID_NAME)),
             ("subject_readings", SAVE_READINGS, (days,), MARK_READINGS, (days, VOID)))
    changed: dict[str, int] = {}
    for name, save, save_args, change, args in steps:
        saved = int((await conn.execute(save, *save_args, timeout=TIMEOUT)).split()[-1])
        changed[name] = int((await conn.execute(change, *args, timeout=TIMEOUT)).split()[-1])
        if saved != changed[name]:
            raise RuntimeError(f"{name}: {saved} rows saved but {changed[name]} changed")
    if (changed["events"], changed["correlations"]) != (len(ids), len(alert_ids)):
        raise RuntimeError(f"found {len(ids)} events and {len(alert_ids)} alerts, changed {changed}")
    changed["oil_flow_daily"] = 0
    for (day, site, metric), (n, ships) in oil_changes(events).items():
        await conn.execute(SAVE_OIL, day, site, metric, timeout=TIMEOUT)
        changed["oil_flow_daily"] += int((await conn.execute(MARK_OIL, day, site, metric, n, ships, timeout=TIMEOUT)).split()[-1])
    print("MARKED", changed)


async def trim_gap_samples(raw: Any, events: Sequence[Any], apply: bool) -> None:
    """Takes the false gaps off each region's list. The feed was dead, so they are its newest entries; anything else is left alone."""
    by_region: dict[str, list[float]] = defaultdict(list)
    for e in events:
        # The detector records a region-less ship under Default and stores "unknown waters". Gaps of 48 h and more are never recorded.
        if e["gap_hours"] is not None and e["gap_hours"] < 48.0:
            by_region["Default" if e["region"] == "unknown waters" else e["region"]].append(e["gap_hours"])
    for region, gaps in sorted(by_region.items()):
        key = GAP_SAMPLES_KEY.format(region=region)
        stored = [float(x) for x in await raw.lrange(key, 0, len(gaps) - 1)]
        n = false_samples(stored, gaps)
        print("GAP SAMPLES", region, f"{len(gaps)} false,", "matched" if n else "NOT matched, left as they are")
        if n and apply:
            pipe = raw.pipeline()                      # a transaction: saved and removed together
            pipe.hset(REDIS_SAVED_KEY, region, json.dumps(stored))
            pipe.ltrim(key, n, -1)
            await pipe.execute()


async def restore_gap_samples(raw: Any) -> None:
    for region, blob in (await raw.hgetall(REDIS_SAVED_KEY) or {}).items():
        name = region.decode() if isinstance(region, bytes) else region
        pipe = raw.pipeline()
        pipe.lpush(GAP_SAMPLES_KEY.format(region=name), *reversed(json.loads(blob)))
        pipe.hdel(REDIS_SAVED_KEY, region)
        await pipe.execute()
        print("GAP SAMPLES", name, "restored")


async def undo(conn: Any) -> None:
    """Puts every saved row back and empties the saved table. Runs inside the caller's transaction."""
    saved = {r["tbl"]: r["n"] for r in await conn.fetch(f"SELECT tbl, count(*) AS n FROM {SAVED} GROUP BY 1")}
    start = FEED_STOPPED
    end = datetime.now(timezone.utc)
    for name, sql, timed in UNDO:
        done = int((await conn.execute(sql, *((start, end) if timed else ()), timeout=TIMEOUT)).split()[-1])
        print("RESTORED", name, done, "of", saved.get(name, 0))
        if name in ("events", "correlations") and done != saved.get(name, 0):
            raise RuntimeError(f"{name}: {saved.get(name, 0)} saved but {done} restored; nothing was changed")
    await conn.execute(f"DELETE FROM {SAVED}")


async def run(conn: Any, raw: Any, args: argparse.Namespace) -> int:
    start, end = FEED_STOPPED, FEED_STOPPED + timedelta(hours=args.hours)
    marked = bool(await conn.fetchval("SELECT to_regclass($1) IS NOT NULL", SAVED)) and await conn.fetchval(f"SELECT count(*) FROM {SAVED}")
    if args.undo:
        if not marked:
            print("Nothing is marked.")
            return 0
        async with conn.transaction():
            await undo(conn)
        await restore_gap_samples(raw)
        return 0
    if marked:
        print(f"Already marked: {marked} saved rows in {SAVED}. Run --undo first to mark a different window.")
        return 1 if args.apply else 0
    async with conn.transaction(readonly=not args.apply):
        events, alerts = await find(conn, start, end)
        await report(conn, events, alerts, end)
        print(f"FOUND {len(events)} events and {len(alerts)} alerts, {start:%d %b %H:%M} to {end:%d %b %H:%M} UTC")
        if args.apply:
            if (len(events), len(alerts)) != (args.events, args.alerts):
                print(f"REFUSED: expected {args.events} events and {args.alerts} alerts. Nothing was changed.")
                return 1
            await conn.execute(CREATE_SAVED)
            await mark(conn, events, alerts, start, end)
    try:
        await trim_gap_samples(raw, events, args.apply)
    except Exception as exc:                           # the database is committed by now, and the lists only shape later scores
        print(f"GAP SAMPLES stopped part way: {type(exc).__name__}. The database result above stands.")
    if not args.apply:
        print("DRY RUN: nothing was changed.")
    return 0


def parse(argv: Sequence[str]) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Mark the false dark-ship events of the 23 December feed outage")
    p.add_argument("--hours", type=float, default=24.0)
    p.add_argument("--events", type=int)
    p.add_argument("--alerts", type=int)
    mode = p.add_mutually_exclusive_group()
    mode.add_argument("--apply", action="store_true")
    mode.add_argument("--undo", action="store_true")
    args = p.parse_args(argv)
    if args.apply and (args.events is None or args.alerts is None):
        p.error("--apply needs --events and --alerts, the counts the dry run printed")
    return args


async def main(args: argparse.Namespace) -> int:
    from shared.db import get_redis, get_timescale

    db, redis = await get_timescale(), await get_redis()
    async with db._pool.acquire() as conn:
        return await run(conn, redis.raw, args)


if __name__ == "__main__":
    sys.exit(asyncio.run(main(parse(sys.argv[1:]))))
