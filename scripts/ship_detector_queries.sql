-- READ ONLY. Why the ship detectors write about 1,000 events a day. Run as one psql session: psql -X -A -F '|' -f ship_detector_queries.sql
-- Every statement is limited to 90 seconds. If one is cancelled, go on with the next and say which.
SET default_transaction_read_only = on;
SET statement_timeout = '90s';
SET work_mem = '32MB';

\echo == 1 per week, events and ships
SELECT date_trunc('week', occurred_at)::date wk, type, count(*) n, count(DISTINCT primary_entity_id) ships
FROM events WHERE type IN ('vessel_dark','vessel_sts') GROUP BY 1,2 ORDER BY 2,1;

\echo == 2 per region, 14 days to the outage
SELECT type, region, count(*) n, count(DISTINCT primary_entity_id) ships, round(avg(anomaly_score)::numeric,3) score
FROM events WHERE type IN ('vessel_dark','vessel_sts') AND occurred_at >= '2026-12-09' AND occurred_at < '2026-12-23 07:00+00'
GROUP BY 1,2 ORDER BY 1,3 DESC LIMIT 50;

\echo == 3 how often one ship repeats, 14 days
SELECT type, CASE WHEN k=1 THEN '1' WHEN k<=3 THEN '2-3' WHEN k<=9 THEN '4-9' WHEN k<=29 THEN '10-29' ELSE '30+' END times, count(*) ships, sum(k) n
FROM (SELECT type, primary_entity_id, count(*) k FROM events WHERE type IN ('vessel_dark','vessel_sts')
      AND occurred_at >= '2026-12-09' AND occurred_at < '2026-12-23 07:00+00' GROUP BY 1,2) q GROUP BY 1,2 ORDER BY 1,4 DESC;

\echo == 4 dark: ship type by speed at the last report, 14 days
SELECT coalesce(vessel_data->>'vessel_type','none') vtype,
       CASE WHEN vessel_data->>'speed_knots' IS NULL THEN 'unknown' WHEN (vessel_data->>'speed_knots')::float<=0.8 THEN 'stopped'
            WHEN (vessel_data->>'speed_knots')::float<=3 THEN 'slow' ELSE 'under way' END moving, count(*) n
FROM events WHERE type='vessel_dark' AND occurred_at >= '2026-12-09' AND occurred_at < '2026-12-23 07:00+00' GROUP BY 1,2 ORDER BY 3 DESC LIMIT 40;

\echo == 5 dark: hours silent by region, 14 days
SELECT region, count(*) n, percentile_cont(ARRAY[0.1,0.5,0.9]) WITHIN GROUP (ORDER BY (vessel_data->>'gap_hours')::float) hours
FROM events WHERE type='vessel_dark' AND occurred_at >= '2026-12-09' AND occurred_at < '2026-12-23 07:00+00' GROUP BY 1 ORDER BY 2 DESC LIMIT 20;

\echo == 6 where: the 40 fullest cells of 0.1 degree, 14 days, with the share stopped
SELECT type, round(latitude::numeric,1) lat, round(longitude::numeric,1) lon, count(*) n, count(DISTINCT primary_entity_id) ships,
       round(avg(((vessel_data->>'speed_knots')::float<=0.8)::int)::numeric,2) stopped
FROM events WHERE type IN ('vessel_dark','vessel_sts') AND occurred_at >= '2026-12-09' AND occurred_at < '2026-12-23 07:00+00'
GROUP BY 1,2,3 ORDER BY 4 DESC LIMIT 60;

\echo == 7 transfers: events per pair and hours alongside, 14 days
WITH s AS (SELECT least(primary_entity_id, substring(headline from 'MMSI ([0-9]+)')) a, greatest(primary_entity_id, substring(headline from 'MMSI ([0-9]+)')) b,
                  substring(headline from 'for ([0-9.]+)h')::float h
           FROM events WHERE type='vessel_sts' AND occurred_at >= '2026-12-09' AND occurred_at < '2026-12-23 07:00+00')
SELECT CASE WHEN k=1 THEN '1' WHEN k<=3 THEN '2-3' WHEN k<=9 THEN '4-9' ELSE '10+' END per_pair, count(*) pairs, sum(k) n,
       round(percentile_cont(0.5) WITHIN GROUP (ORDER BY longest)::numeric,1) median_longest_h
FROM (SELECT a,b,count(*) k,max(h) longest FROM s GROUP BY 1,2) q GROUP BY 1 ORDER BY 3 DESC;
SELECT width_bucket(h, ARRAY[2,6,12,24,48,72,168]) bucket_2_6_12_24_48_72_168, count(*) FROM (
  SELECT substring(headline from 'for ([0-9.]+)h')::float h FROM events WHERE type='vessel_sts' AND occurred_at >= '2026-12-09' AND occurred_at < '2026-12-23 07:00+00') q GROUP BY 1 ORDER BY 1;

\echo == 8 dark: when the same ship was heard again, 2 days of events
SELECT d.region, count(*) n, count(*) FILTER (WHERE back.at IS NULL) never_in_3_days,
       count(*) FILTER (WHERE back.at < d.occurred_at + interval '1 hour') within_1h,
       count(*) FILTER (WHERE back.at < d.occurred_at + interval '6 hours') within_6h
FROM (SELECT primary_entity_id id, region, occurred_at FROM events WHERE type='vessel_dark' AND occurred_at >= '2026-12-16' AND occurred_at < '2026-12-18') d
LEFT JOIN LATERAL (SELECT min(p.occurred_at) at FROM vessel_positions p WHERE p.mmsi=d.id AND p.occurred_at > d.occurred_at
                   AND p.occurred_at < d.occurred_at + interval '3 days') back ON true GROUP BY 1 ORDER BY 2 DESC LIMIT 20;

\echo == 9 ordinary silences: for ships heard on 17 December, the gaps between reports, by area
WITH g AS (SELECT mmsi, lat, lon, occurred_at - lag(occurred_at) OVER (PARTITION BY mmsi ORDER BY occurred_at) gap
           FROM vessel_positions WHERE occurred_at >= '2026-12-16' AND occurred_at < '2026-12-18'),
a AS (SELECT CASE WHEN lat BETWEEN 24 AND 27.5 AND lon BETWEEN 54 AND 58 THEN 'Gulf and Hormuz' WHEN lat BETWEEN 1 AND 6 AND lon BETWEEN 103 AND 105 THEN 'Singapore'
             WHEN lat BETWEEN 22 AND 26 AND lon BETWEEN 119 AND 122.5 THEN 'Taiwan' WHEN lat BETWEEN 5 AND 22 AND lon BETWEEN 109 AND 121 THEN 'South China Sea'
             WHEN lat BETWEEN 40.5 AND 46.5 AND lon BETWEEN 27.5 AND 41.5 THEN 'Black Sea' WHEN lat BETWEEN 11.5 AND 31.5 AND lon BETWEEN 32 AND 45.5 THEN 'Red Sea and Suez'
             ELSE 'other' END area, mmsi, extract(epoch FROM gap)/3600 h FROM g WHERE gap IS NOT NULL)
SELECT area, count(DISTINCT mmsi) ships, count(*) reports, count(*) FILTER (WHERE h>=1) over_1h, count(*) FILTER (WHERE h>=2) over_2h,
       count(*) FILTER (WHERE h>=6) over_6h, count(*) FILTER (WHERE h>=12) over_12h, count(*) FILTER (WHERE h>=24) over_24h,
       count(DISTINCT mmsi) FILTER (WHERE h>=2) ships_over_2h
FROM a GROUP BY 1 ORDER BY 2 DESC;

\echo == 10 alerts that cite these events, 14 days
SELECT e.type, count(DISTINCT e.event_id) events, count(DISTINCT c.id) alerts FROM events e CROSS JOIN LATERAL unnest(e.correlation_ids) c(id)
WHERE e.type IN ('vessel_dark','vessel_sts') AND e.occurred_at >= '2026-12-09' AND e.occurred_at < '2026-12-23 07:00+00' GROUP BY 1;
