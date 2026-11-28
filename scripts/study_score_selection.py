"""S-SEL (registered 26 Nov 2026): do higher anomaly scores pick stocks after which something happens? Read-only, batched with
pauses because Postgres runs under a 1.5 GiB limit. Reads no event dated 18 Nov or later.

    docker cp scripts/study_score_selection.py sentinel-factor-model:/tmp/sss.py
    (shared/ is bind-mounted into the container; only this script needs copying)
    docker exec -w /app -e PYTHONPATH=/app sentinel-factor-model python /tmp/sss.py > selection.md
"""
import asyncio
import bisect
import collections
import math
from datetime import date, datetime, timedelta

import numpy as np

from shared.db import get_timescale
from shared.utils import score_selection as ss
from shared.utils.excess_return import direction_sign
from shared.utils.reaction_study import benjamini_hochberg

FIRST = date(2026, 8, 24)
STOP = date(2026, 11, 18)           # events and calls from this date on are never read
BARS_FROM = date(2026, 2, 1)
HORIZONS = (1, 5)
MIN_ROWS, MIN_DAYS = 300, 15
PAUSE = 0.25
METRICS = ("z", "abs", "signed")

EVENTS_SQL = """
    SELECT type, source, t, d, early, max(s) AS s FROM (
      SELECT type, source,
             upper(coalesce(nullif(financial_data->>'ticker', ''), nullif(filing_data->>'ticker', ''),
                   CASE WHEN lower(primary_entity_type) IN ('company', 'instrument', 'equity', 'stock') THEN primary_entity_id END)) AS t,
             (occurred_at AT TIME ZONE 'America/New_York')::date AS d,
             (occurred_at AT TIME ZONE 'America/New_York')::time < TIME '15:45' AS early,
             anomaly_score AS s
      FROM events
      WHERE occurred_at >= $1::date AND occurred_at < $2::date AND anomaly_score IS NOT NULL
        AND type NOT LIKE 'vessel%' AND type NOT LIKE 'flight%' AND type NOT LIKE 'crypto%' AND type NOT LIKE 'prediction%'
        AND source NOT ILIKE 'coinbase%' AND source NOT ILIKE 'okx%' AND source NOT ILIKE 'binance%'
    ) x WHERE t IS NOT NULL GROUP BY 1, 2, 3, 4, 5
"""


async def load_market(db):
    spy = await db.query("SELECT day FROM daily_bars WHERE ticker = 'SPY' AND day >= $1::date ORDER BY day", BARS_FROM)
    sessions = [r["day"] for r in spy]
    pos = {d: i for i, d in enumerate(sessions)}
    names = set()
    for probe in (date(2026, 8, 24), date(2026, 10, 1), date(2026, 11, 17)):
        names |= {r["ticker"] for r in await db.query("SELECT ticker FROM daily_bars WHERE day = $1::date", probe)}
    names = sorted(names | {"SPY"})
    close = np.full((len(names), len(sessions)), np.nan)
    volume = np.full((len(names), len(sessions)), np.nan)
    idx = {t: i for i, t in enumerate(names)}
    for k in range(0, len(names), 250):
        for r in await db.query("SELECT ticker, day, close, volume FROM daily_bars WHERE ticker = ANY($1::text[]) AND day >= $2::date AND close > 0",
                                names[k:k + 250], BARS_FROM) or []:
            j = pos.get(r["day"])
            if j is not None:
                close[idx[r["ticker"]], j] = float(r["close"])
                volume[idx[r["ticker"]], j] = float(r["volume"] or 0.0)
        await asyncio.sleep(PAUSE)
    return sessions, names, idx, close, volume


def day_panel(i, close, volume, rets, spy_row, cache):
    """For entry session i: {ticker row: (beta, resid sd, adv)} for eligible names, plus outcomes and controls per horizon."""
    if i in cache:
        return cache[i]
    out = {"stats": {}, "h": {}}
    if i >= 21:
        c_prev = close[:, i - 1]
        dv = close[:, i - 20:i] * volume[:, i - 20:i]
        counts = np.sum(np.isfinite(dv), axis=1)
        adv = np.where(counts >= 10, np.nansum(dv, axis=1) / np.maximum(counts, 1), np.nan)
        elig = np.where((c_prev >= 5.0) & (adv >= 5e6) & np.isfinite(close[:, i]))[0]
        market = rets[spy_row, max(0, i - ss.BETA_LOOKBACK + 1):i + 1].tolist()
        for r in elig:
            if r == spy_row:
                continue
            mm = ss.market_model(rets[r, max(0, i - ss.BETA_LOOKBACK + 1):i + 1].tolist(), market)
            if mm:
                out["stats"][int(r)] = (mm[0], mm[1], float(adv[r]))
    for h in HORIZONS:
        vals = {}
        if i + h < close.shape[1] and out["stats"]:
            spy_ret = close[spy_row, i + h] / close[spy_row, i] - 1.0
            for r, (beta, sd, _adv) in out["stats"].items():
                end = close[r, i + h]
                if math.isfinite(end):
                    a = end / close[r, i] - 1.0 - beta * spy_ret
                    vals[r] = (abs(a) / (sd * math.sqrt(h)), abs(a) * 100.0, a * 100.0)
        if not vals:
            out["h"][h] = None
            continue
        rows = list(vals)
        arr = np.array([vals[r] for r in rows])
        advs = np.array([out["stats"][r][2] for r in rows])
        sds = np.array([out["stats"][r][1] for r in rows])
        cell_a = np.searchsorted(np.quantile(advs, [1 / 3, 2 / 3]), advs)
        cell_s = np.searchsorted(np.quantile(sds, [1 / 3, 2 / 3]), sds)
        cells = collections.defaultdict(list)
        for k, r in enumerate(rows):
            cells[(int(cell_a[k]), int(cell_s[k]))].append(k)
        means = {key: arr[v].mean(axis=0) for key, v in cells.items()}
        matched = {r: means[(int(cell_a[k]), int(cell_s[k]))] for k, r in enumerate(rows)}
        out["h"][h] = {"vals": vals, "all": arr.mean(axis=0), "matched": matched, "n": len(rows)}
    cache[i] = out
    return out


def evaluate(name, units, panels):
    """units: {(ticker row, entry index): score}. Returns per-horizon results for one producer."""
    res = {}
    for h in HORIZONS:
        rows = []
        for (r, i), score in units.items():
            p = panels(i)["h"].get(h)
            if p and r in p["vals"]:
                v = np.array(p["vals"][r])
                rows.append((i, score, v - p["all"], v - p["matched"][r]))
        days = {x[0] for x in rows}
        if len(rows) < MIN_ROWS or len(days) < MIN_DAYS:
            res[h] = {"n": len(rows), "days": len(days), "judged": False}
            continue
        pct = ss.midrank_percentiles([x[1] for x in rows])
        thirds = [ss.third(p) for p in pct]
        entry = {"n": len(rows), "days": len(days), "judged": True, "buckets": {}}
        for m, mi in (("z", 0), ("signed", 2)):
            for ctl, ci in (("all", 2), ("matched", 3)):
                top = [(x[0], float(x[ci][mi])) for x, t in zip(rows, thirds) if t == 2]
                bot = [(x[0], float(x[ci][mi])) for x, t in zip(rows, thirds) if t == 0]
                spread = ss.daily_spread(top, bot) if top and bot else {}
                entry[(m, "spread", ctl)] = ss.series_test(spread, h) if len(spread) >= MIN_DAYS else None
                entry[(m, "mean", ctl)] = ss.series_test(ss.daily_means([(x[0], float(x[ci][mi])) for x in rows]), h)
        by_bucket = collections.defaultdict(list)
        for x in rows:
            by_bucket[ss.bucket_of(x[1])].append(x)
        for b, xs in by_bucket.items():
            vals = []
            for mi in range(3):
                dm = ss.daily_means([(x[0], float(x[2][mi])) for x in xs])
                vals.append(sum(dm.values()) / len(dm))
            entry["buckets"][b] = (len(xs), len({x[0] for x in xs}), *vals)
        res[h] = entry
    return res


def family(results, metric, kind):
    """BH over the judged (producer, horizon) cells of one test; a pass needs q<=0.10, both halves, the matched sign, and for T1 a positive spread."""
    cells = [(name, h, r[h]) for name, r in results.items() for h in HORIZONS if r[h].get("judged") and r[h].get((metric, kind, "all"))]
    qs = benjamini_hochberg([c[2][(metric, kind, "all")]["p"] for c in cells])
    out = []
    for (name, h, e), q in zip(cells, qs):
        a, m = e[(metric, kind, "all")], e.get((metric, kind, "matched"))
        ok = q <= 0.10 and a["halves"] and bool(m) and m["mean"] * a["mean"] > 0
        if metric == "z" and kind == "spread":
            ok = ok and a["mean"] > 0
        out.append((name, h, e["n"], a, m, q, ok))
    return out


def print_family(title, rows, unit):
    print(f"\n### {title} ({len(rows)} cells)\n")
    print(f"| Producer | h | rows | days | excess vs all stocks ({unit}) | t | q | matched control | both halves | pass |")
    print("|---|---|---|---|---|---|---|---|---|---|")
    for name, h, n, a, m, q, ok in sorted(rows, key=lambda r: (r[0], r[1])):
        print(f"| {name} | {h} | {n} | {a['days']} | {a['mean']:+.3f} | {a['t']:+.2f} | {q:.3f} | "
              f"{'n/a' if not m else format(m['mean'], '+.3f')} | {'yes' if a['halves'] else 'no'} | {'**PASS**' if ok else 'fail'} |")


async def agent_calls(db):
    print("\n## Agent calls (descriptive, calls dated before 18 Nov)")
    preds = await db.query(
        "SELECT agent_name, upper(ticker) AS t, direction, occurred_at AS at, correlation_id::text AS cid, outcome_correct AS ok, excess_beta AS xb "
        "FROM agent_predictions WHERE occurred_at >= $1::date AND occurred_at < $2::date AND outcome_correct IS NOT NULL", FIRST, STOP) or []

    def ts(x):
        return datetime.fromisoformat(x.replace("Z", "+00:00")) if isinstance(x, str) else x

    cids = sorted({p["cid"] for p in preds if p["cid"]})
    links = {}
    for k in range(0, len(cids), 200):
        for r in await db.query("SELECT correlation_id::text AS c, trigger_event_id::text AS trig, supporting_event_ids AS sup FROM correlations "
                                "WHERE correlation_id::text = ANY($1::text[])", cids[k:k + 200]) or []:
            links[r["c"]] = (r["trig"], [str(s) for s in (r["sup"] or [])][:30])
        await asyncio.sleep(PAUSE)
    ids = sorted({i for t, s in links.values() for i in [t, *s] if i})
    ev = {}
    for k in range(0, len(ids), 300):
        for r in await db.query("SELECT event_id::text AS id, type, anomaly_score AS s, upper(primary_entity_id) AS t FROM events "
                                "WHERE event_id::text = ANY($1::text[]) AND occurred_at >= $2::date AND occurred_at < $3::date",
                                ids[k:k + 300], FIRST, STOP) or []:
            ev[r["id"]] = (r["type"], float(r["s"] or 0.0), r["t"])
        await asyncio.sleep(PAUSE)
    # proxy: the highest score on the same ticker in the 24 hours before the call
    tickers = sorted({p["t"] for p in preds if p["t"]})
    series = collections.defaultdict(list)
    week = FIRST - timedelta(days=1)
    while week < STOP:
        for r in await db.query("SELECT upper(primary_entity_id) AS t, occurred_at AS at, anomaly_score AS s FROM events "
                                "WHERE occurred_at >= $1::date AND occurred_at < $2::date AND primary_entity_id = ANY($3::text[]) AND anomaly_score IS NOT NULL",
                                week, min(STOP, week + timedelta(days=7)), tickers) or []:
            series[r["t"]].append((ts(r["at"]), float(r["s"])))
        week += timedelta(days=7)
        await asyncio.sleep(PAUSE)
    for v in series.values():
        v.sort()
    times = {t: [a for a, _ in v] for t, v in series.items()}

    lineage, proxy = [], []
    source_types, trig_types = collections.Counter(), collections.Counter()
    for p in preds:
        at = ts(p["at"])
        sign = direction_sign(p["direction"])
        xs = None if p["xb"] is None or sign is None else sign * float(p["xb"]) * 100.0
        if p["cid"] and p["cid"] in links:
            trig, sup = links[p["cid"]]
            found = [ev[i] for i in [trig, *sup] if i in ev]
            if trig in ev:
                trig_types[ev[trig][0]] += 1
            if found:
                source_types.update({f[0] for f in found})
                lineage.append((p["agent_name"], at.date(), max(f[1] for f in found), bool(p["ok"]), xs))
        v = series.get(p["t"] or "")
        if v:
            lo = bisect.bisect_left(times[p["t"]], at - timedelta(hours=24))
            hi = bisect.bisect_left(times[p["t"]], at)
            if hi > lo:
                proxy.append((p["agent_name"], at.date(), max(s for _, s in v[lo:hi]), bool(p["ok"]), xs))
    print(f"\ngraded calls {len(preds)}; with a correlation_id {sum(1 for p in preds if p['cid'])}; resolved to stored events {len(lineage)}; "
          f"with a same-ticker event in the prior 24 h (proxy) {len(proxy)}")
    print("trigger event types of lineage calls:", dict(trig_types.most_common(8)))
    print("event types present in the lineage calls' clusters:", dict(source_types.most_common(8)))
    amb = collections.Counter(a for a, *_ in lineage)
    print("lineage calls by agent:", dict(amb.most_common(8)))
    for label, rows in (("lineage (max score in the cluster)", lineage), ("proxy (max same-ticker score, prior 24 h)", proxy)):
        if len(rows) < 30:
            print(f"\n{label}: only {len(rows)} calls; not tabulated")
            continue
        pct = ss.midrank_percentiles([r[2] for r in rows])
        print(f"\n**{label}**\n\n| score third | calls | days | score range | hit rate | signed beta-adj excess, day mean (pp) | t |")
        print("|---|---|---|---|---|---|---|")
        for k, nm in ((0, "bottom"), (1, "middle"), (2, "top")):
            g = [r for r, p in zip(rows, pct) if ss.third(p) == k]
            if not g:
                print(f"| {nm} | 0 | | | | | |")
                continue
            dm = ss.daily_means([(r[1], r[4]) for r in g if r[4] is not None])
            res = ss.series_test(dm, 5) if len(dm) >= 5 else None
            print(f"| {nm} | {len(g)} | {len({r[1] for r in g})} | {min(r[2] for r in g):.2f}-{max(r[2] for r in g):.2f} | {sum(r[3] for r in g) / len(g):.1%} | "
                  f"{'n/a' if not res else format(res['mean'], '+.2f')} | {'n/a' if not res else format(res['t'], '+.2f')} |")


async def main() -> None:
    db = await get_timescale()
    sessions, names, idx, close, volume = await load_market(db)
    rets = np.full_like(close, np.nan)
    rets[:, 1:] = close[:, 1:] / close[:, :-1] - 1.0
    spy_row = idx["SPY"]
    cache = {}

    def panels(i):
        return day_panel(i, close, volume, rets, spy_row, cache)

    units = collections.defaultdict(dict)          # producer -> {(ticker row, entry index): max score}
    by_source = collections.defaultdict(dict)
    seen = dropped_ineligible = 0
    start = FIRST
    while start < STOP:
        end = min(STOP, start + timedelta(days=7))
        for r in await db.query(EVENTS_SQL, start - timedelta(days=0), end) or []:
            row = idx.get(r["t"])
            if row is None:
                continue
            i = ss.entry_index(sessions, r["d"], bool(r["early"]))
            if i is None:
                continue
            seen += 1
            if row not in panels(i)["stats"]:
                dropped_ineligible += 1
                continue
            for store, key in ((units, r["type"]), (by_source, f"{r['type']} / {r['source']}")):
                k = (row, i)
                s = float(r["s"])
                if s > store[key].get(k, -1.0):
                    store[key][k] = s
        start = end
        await asyncio.sleep(PAUSE)
    entry_days = sorted({i for v in units.values() for _, i in v})
    print("# S-SEL results")
    print(f"\nEvents {FIRST} to {STOP - timedelta(days=1)}; entry sessions {sessions[entry_days[0]]} to {sessions[entry_days[-1]]} ({len(entry_days)}). "
          f"Grouped day rows with a ticker in daily_bars: {seen}; {dropped_ineligible} dropped as not eligible stocks that day.")
    counts = [len(panels(i)["stats"]) for i in entry_days]
    print(f"Eligible control stocks per day: min {min(counts)}, median {int(np.median(counts))}, max {max(counts)}.")
    results = {name: evaluate(name, v, panels) for name, v in sorted(units.items())}
    print("\nProducers: " + "; ".join(f"{n} {len(units[n])} rows" for n in sorted(units, key=lambda n: -len(units[n]))))
    print("\nNot judgeable (under 300 rows or 15 days at a horizon): "
          + ", ".join(sorted({n for n, r in results.items() for h in HORIZONS if not r[h].get("judged")})))
    print_family("T1: does a higher score pick bigger moves? top third minus bottom third", family(results, "z", "spread"), "own units")
    print_family("T2: does the event matter at all? all rows against random stocks", family(results, "z", "mean"), "own units")
    print_family("T3a: direction, top third minus bottom third", family(results, "signed", "spread"), "pp")
    print_family("T3b: direction, all rows", family(results, "signed", "mean"), "pp")
    print("\n## Fixed score buckets (descriptive; day means of excess over all eligible stocks)\n")
    print("| Producer | h | bucket | rows | days | move, own units | absolute move, pp | signed move, pp |")
    print("|---|---|---|---|---|---|---|---|")
    order = [b[2] for b in ss.BUCKETS]
    for name, r in results.items():
        for h in HORIZONS:
            for b in order:
                if r[h].get("judged") and b in r[h]["buckets"]:
                    n, d, z, a, s = r[h]["buckets"][b]
                    print(f"| {name} | {h} | {b} | {n} | {d} | {z:+.3f} | {a:+.2f} | {s:+.2f} |")
    sources = {name: evaluate(name, v, panels) for name, v in sorted(by_source.items())}
    judged = {n: r for n, r in sources.items() if any(r[h].get("judged") for h in HORIZONS)}
    print("\n## By type and source (secondary, same tests, own BH families; not part of the registered verdict)")
    print_family("T1 by source", family(judged, "z", "spread"), "own units")
    print_family("T2 by source", family(judged, "z", "mean"), "own units")
    await agent_calls(db)


if __name__ == "__main__":
    asyncio.run(main())
