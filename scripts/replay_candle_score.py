"""CB: replay of stock price-bar score v2 on stored consolidated minute bars, as registered 5 Dec 2026. Read-only.

Run in sentinel-factor-model (scripts/ is not mounted: docker cp it in). Bars are read one session at a time into a cache file.
The block builder here mirrors evaluate_multi_timeframe; `parity` runs the live function on a sample and compares."""
import asyncio
import json
import math
import os
import pickle
import sys
from collections import Counter, defaultdict
from datetime import date, datetime, time, timedelta, timezone
from zoneinfo import ZoneInfo

import numpy as np

from shared.db import get_timescale
from shared.utils import candle_score as cs
from shared.utils.candles import (BAR_HISTORY_KEPT, MIN_MATERIAL_MOVE_PCT, MIN_MATERIAL_NOTIONAL_USD, TIMEFRAMES_MINUTES,
                                  evaluate_multi_timeframe)

NY = ZoneInfo("America/New_York")
CACHE = "/tmp/cb_bars.pkl"
USUAL_FROM, BLOCKS_FROM, LONG_FROM, LONG_TO = date(2026, 9, 25), date(2026, 10, 12), date(2026, 10, 26), date(2026, 12, 4)
SAME_FROM = date(2026, 11, 30)
HORIZON, LAST_T = 60, 330                    # minutes after 09:30; the last event minute is 15:00


def stamp(x):
    """The database layer hands some timestamps back as text."""
    return x if isinstance(x, datetime) else datetime.fromisoformat(x)


def open_of(d):
    return datetime.combine(d, time(9, 30), NY).astimezone(timezone.utc)


async def load():
    db = await get_timescale()
    current = await asyncio.wait_for(db.query("""SELECT primary_entity_id AS t, substring(financial_data->>'trade_type' from '_([0-9]+)M_')::int AS tf,
            occurred_at AS at, anomaly_score AS s FROM events WHERE occurred_at >= $1 AND occurred_at < $2 AND type='market_anomaly'
            AND source='finnhub_equities' AND financial_data->>'trade_type' ~ '^OHLCV_[0-9]+M_BAR'""",
            datetime(2026, 11, 30, tzinfo=timezone.utc), datetime(2026, 12, 5, tzinfo=timezone.utc)), 120)
    current = [(r["t"], r["tf"], stamp(r["at"]), float(r["s"])) for r in current]
    names = sorted({c[0] for c in current})
    days = {}
    d = USUAL_FROM
    while d <= LONG_TO:
        if d.weekday() < 5:
            a = open_of(d)
            rows = await asyncio.wait_for(db.query("""SELECT ticker, time, open, high, low, close, volume FROM tradfi_bars
                    WHERE time >= $1 AND time < $2 AND source='alpaca_sip' AND ticker = ANY($3::text[])""",
                    a, a + timedelta(minutes=390), names), 150)
            if len(rows) > 20000:                       # holidays hold nothing
                by = defaultdict(list)
                for r in rows:
                    by[r["ticker"]].append((int((stamp(r["time"]) - a).total_seconds() // 60), float(r["open"]), float(r["high"]),
                                            float(r["low"]), float(r["close"]), float(r["volume"] or 0)))
                days[d] = {t: np.array(sorted(v)) for t, v in by.items()}
            print("day", d, len(rows), flush=True)
            await asyncio.sleep(1.0)
        d += timedelta(days=1)
    with open(CACHE, "wb") as f:
        pickle.dump({"current": current, "names": names, "days": days}, f)


def replay_name(name, days, order):
    """v2 events of one stock: (day, tf, bucket, minute known, score)."""
    state = {tf: [None, [], None] for tf in TIMEFRAMES_MINUTES}      # block, closes oldest first, cached usual
    out = []
    for d in order:
        bars = days[d].get(name)
        if bars is None or d < BLOCKS_FROM:
            continue
        base = int(open_of(d).timestamp())
        for m, o, h, low, c, v in bars:
            if c <= 0 or v <= 0:
                continue
            epoch = base + int(m) * 60
            for tf in TIMEFRAMES_MINUTES:
                st = state[tf]
                bucket = epoch // (tf * 60)
                block = st[0]
                if block and block[0] == bucket:
                    block[3] = c
                    block[4] += v
                else:
                    if block:
                        st[1].append(block[3])
                        del st[1][:-BAR_HISTORY_KEPT]
                        st[2] = cs.usual_move(st[1])
                    block = st[0] = [bucket, o, None, c, v, 0]      # bucket, open, unused, close, volume, band published
                usual = st[2]
                if usual is None:
                    continue
                change = (c - block[1]) / block[1] if block[1] else 0.0
                value = cs.score(change, usual)
                if value < 0.6 or abs(change) < MIN_MATERIAL_MOVE_PCT or c * block[4] < MIN_MATERIAL_NOTIONAL_USD:
                    continue
                reached = cs.band(value)
                if reached <= block[5]:
                    continue
                block[5] = reached
                out.append((d, tf, bucket, int(m) + 1, value))
    return out


class _Pipe:
    def __init__(self, raw):
        self.raw, self.ops = raw, []

    def __getattr__(self, op):
        return lambda *a: self.ops.append((op, a))

    async def execute(self):
        for op, a in self.ops:
            await getattr(self.raw, op)(*a)


class _Raw:
    def __init__(self):
        self.kv, self.lists = {}, {}

    async def get(self, k):
        return self.kv.get(k)

    async def set(self, k, v, ex=None):
        self.kv[k] = v

    async def lrange(self, k, a, b):
        return self.lists.get(k, [])[a:b + 1]

    async def lpush(self, k, v):
        self.lists.setdefault(k, []).insert(0, v)

    async def ltrim(self, k, a, b):
        self.lists[k] = self.lists.get(k, [])[a:b + 1]

    async def expire(self, k, s):
        return None

    def pipeline(self):
        return _Pipe(self)


async def parity(names, days, order):
    """The live function against replay_name on a few stocks. Block expiry is not modelled by either side here."""
    os.environ[cs.FLAG] = "1"
    redis = type("R", (), {"raw": _Raw()})()
    scorer = type("S", (), {})()
    total, differ = 0, 0
    for name in [n for n in names if sum(n in days[d] for d in order) == len(order)][:4]:
        live = []
        for d in [d for d in order if d >= BLOCKS_FROM][:14]:
            a = open_of(d)
            for m, o, h, low, c, v in days[d][name]:
                if c <= 0 or v <= 0:
                    continue
                ts = a + timedelta(minutes=int(m))
                o, h, low, c, v = float(o), float(h), float(low), float(c), float(v)
                for tf, block, features, value, sig, cov in await evaluate_multi_timeframe(
                        redis, scorer, "tradfi", name, ts, o, h, low, c, v):
                    live.append((d, tf, int(block["bucket_id"]) // (tf * 60), int(m) + 1, round(value, 6)))
        mine = replay_name(name, days, [d for d in order if d >= BLOCKS_FROM][:14])
        mine = [(d, tf, b, m, round(s, 6)) for d, tf, b, m, s in mine]
        total += len(live)
        differ += len(set(live) ^ set(mine))
    print(f"PARITY live events {total}, differing {differ}")


def prices_of(bars):
    """price[m] = close of the last bar completed by minute m after the open, m = 0..390."""
    p = np.full(391, np.nan)
    for m, o, h, low, c, v in bars:
        if 0 <= m < 390 and c > 0:
            p[int(m) + 1] = c
    for i in range(1, 391):
        if math.isnan(p[i]):
            p[i] = p[i - 1]
    return p


def day_facts(bars):
    """(non-overlapping 60-minute absolute moves, dollar volume) of one session."""
    p = prices_of(bars)
    first = bars[0][1]
    marks = [first] + [p[m] for m in range(60, 361, 60)]
    moves = [abs(b / a - 1) for a, b in zip(marks, marks[1:]) if a > 0 and not math.isnan(a) and not math.isnan(b)]
    return moves, float(np.sum(bars[:, 4] * bars[:, 5]))


def frames(data):
    """Per scored day: outcome in own units and percent, and the matched control, per name and minute."""
    days, order = data["days"], sorted(data["days"])
    facts = {d: {n: day_facts(b) for n, b in days[d].items()} for d in order}
    out = {}
    for i, d in enumerate(order):
        if d < LONG_FROM:
            continue
        prior = order[max(0, i - 20):i]
        names, usual, dollars = [], [], []
        for n in days[d]:
            moves = [x for p in prior if n in facts[p] for x in facts[p][n][0]]
            dv = [facts[p][n][1] for p in prior if n in facts[p]]
            if len(moves) >= 60 and np.median(moves) > 0:
                names.append(n)
                usual.append(float(np.median(moves)))
                dollars.append(float(np.median(dv)))
        usual, dollars = np.array(usual), np.array(dollars)
        raw = np.full((len(names), LAST_T + 1), np.nan)
        for k, n in enumerate(names):
            p = prices_of(days[d][n])
            with np.errstate(invalid="ignore"):
                raw[k] = np.abs(p[HORIZON:HORIZON + LAST_T + 1] / p[:LAST_T + 1] - 1) * 100
        own = raw / (usual[:, None] * 100)
        cell = np.digitize(usual, np.quantile(usual, [1 / 3, 2 / 3])) * 3 + np.digitize(dollars, np.quantile(dollars, [1 / 3, 2 / 3]))
        ex_own, ex_raw = np.full_like(own, np.nan), np.full_like(raw, np.nan)
        for c in range(9):
            who = np.where(cell == c)[0]
            if not len(who):
                continue
            for src, dst in ((own, ex_own), (raw, ex_raw)):
                block = src[who]
                n_ok = np.sum(~np.isnan(block), axis=0)
                mean = np.where(n_ok >= 5, np.nansum(block, axis=0) / np.maximum(n_ok, 1), np.nan)
                dst[who] = block - mean
        out[d] = ({n: k for k, n in enumerate(names)}, ex_own, ex_raw)
    return out


def attach(events, fr):
    """events: (name, day, tf, bucket, minute, score) -> the same with both excesses; those without an outcome are left out and counted."""
    got, lost = [], 0
    for n, d, tf, bucket, m, s in events:
        f = fr.get(d)
        k = None if f is None else f[0].get(n)
        if k is None or not 0 <= m <= LAST_T or math.isnan(f[1][k, m]) or math.isnan(f[2][k, m]):
            lost += 1
            continue
        got.append((n, d, tf, bucket, m, s, float(f[1][k, m]), float(f[2][k, m])))
    return got, lost


def first_per_block(events):
    seen, out = set(), []
    for e in sorted(events, key=lambda e: (e[1], e[4])):
        key = (e[0], e[1], e[2], e[3])
        if key not in seen:
            seen.add(key)
            out.append(e)
    return out


def by_day(events, col):
    d = defaultdict(list)
    for e in events:
        d[e[1]].append(e[col])
    return {k: float(np.mean(v)) for k, v in d.items()}


def rank_corr(a, b):
    ra, rb = np.argsort(np.argsort(a)), np.argsort(np.argsort(b))
    return float(np.corrcoef(ra, rb)[0, 1])


def analyse(data):
    days, order = data["days"], sorted(data["days"])
    v2 = []
    for i, n in enumerate(data["names"]):
        v2 += [(n, d, tf, b, m, s) for d, tf, b, m, s in replay_name(n, days, order)]
        if i % 100 == 0:
            print("replayed", i, flush=True)
    long_v2 = [e for e in v2 if LONG_FROM <= e[1] <= LONG_TO]
    vals = Counter(round(e[5], 3) for e in long_v2)
    one, high = vals.most_common(1)[0][1] / len(long_v2), sum(k for x, k in vals.items() if x >= 0.99) / len(long_v2)
    print(f"Q1 v2 events {len(long_v2)}; top single value {one:.2%}; >=0.99 {high:.2%}; PASS={one < .05 and high < .03}")

    current = []
    for t, tf, at, s in data["current"]:
        d = at.astimezone(NY).date()
        if d not in days:
            continue
        offset = (at - open_of(d)).total_seconds() / 60
        if 0 <= offset <= 390:
            current.append((t, d, tf, int((at.timestamp() - 1) // (tf * 60)), int(offset), s))
    watched = {(e[0], e[1]) for e in current}
    same_v2 = [e for e in long_v2 if e[1] >= SAME_FROM and (e[0], e[1]) in watched]
    per = len(same_v2) / len({(e[0], e[1], e[2], e[3]) for e in same_v2})
    share = len(same_v2) / len(current)
    print(f"Q2 same days: v2 {len(same_v2)}, current {len(current)}, v2/current {share:.1%}; v2 per block {per:.2f}; "
          f"current per block {len(current) / len({e[:4] for e in current}):.2f}; PASS={per <= 1.5 and share <= .5}")

    fr = frames(data)
    a_long, lost_long = attach(first_per_block(long_v2), fr)
    a_same, lost_same = attach(first_per_block(same_v2), fr)
    a_cur, lost_cur = attach(first_per_block(current), fr)
    print(f"outcomes: long v2 {len(a_long)} (without {lost_long}), same v2 {len(a_same)} ({lost_same}), current {len(a_cur)} ({lost_cur})")

    diffs = []
    for d in sorted({e[1] for e in a_long}):
        todays = sorted((e for e in a_long if e[1] == d), key=lambda e: e[5])
        third = len(todays) // 3
        if third:
            diffs.append(float(np.mean([e[6] for e in todays[-third:]]) - np.mean([e[6] for e in todays[:third]])))
    diffs = np.array(diffs)
    rng = np.random.default_rng(7)
    boot = rng.choice(diffs, size=(20000, len(diffs))).mean(axis=1)
    lo, hi = np.quantile(boot, [.025, .975])
    h1, h2 = diffs[:len(diffs) // 2].mean(), diffs[len(diffs) // 2:].mean()
    print(f"Q3 top-bottom third, own units: {diffs.mean():+.3f} [{lo:+.3f}, {hi:+.3f}] over {len(diffs)} sessions; halves {h1:+.3f} / {h2:+.3f}; "
          f"above 0 on {int((diffs > 0).sum())}; PASS={lo > 0 and h1 > 0 and h2 > 0}")

    wins = []
    for col, label in ((6, "own units"), (7, "percent")):
        a, b = by_day(a_same, col), by_day(a_cur, col)
        won = sum(a[d] > b[d] for d in a if d in b)
        wins.append(won)
        print(f"Q4 {label}: " + "; ".join(f"{d} v2 {a[d]:+.3f} cur {b[d]:+.3f}" for d in sorted(a) if d in b) + f"; v2 higher on {won}/{len(a)}")
    print(f"Q4 PASS={all(w >= 4 for w in wins)}")

    for label, ev in (("v2 long", a_long), ("v2 same days", a_same), ("current", a_cur)):
        print(f"mean excess {label}: own {np.mean([e[6] for e in ev]):+.3f}, percent {np.mean([e[7] for e in ev]):+.3f}; "
              f"rank corr of score with own-units excess {rank_corr([e[5] for e in ev], [e[6] for e in ev]):+.3f}, "
              f"with percent {rank_corr([e[5] for e in ev], [e[7] for e in ev]):+.3f}")
    top = []
    for d in sorted({e[1] for e in a_same}):
        n = sum(e[1] == d for e in a_same)
        top += sorted((e for e in a_cur if e[1] == d), key=lambda e: -e[5])[:n]
    print(f"current top-N by score (N = v2 count, {len(top)}): own {np.mean([e[6] for e in top]):+.3f}, percent {np.mean([e[7] for e in top]):+.3f}")
    for tf in TIMEFRAMES_MINUTES:
        parts = []
        for label, ev in (("v2 long", a_long), ("v2 same", a_same), ("current", a_cur)):
            x = [e for e in ev if e[2] == tf]
            if x:
                parts.append(f"{label} n={len(x)} own {np.mean([e[6] for e in x]):+.3f} pct {np.mean([e[7] for e in x]):+.3f}")
        print(f"width {tf}: " + " | ".join(parts))
    per_day = Counter(e[1] for e in long_v2)
    print("v2 events per session, all replay names: median", int(np.median(list(per_day.values()))))
    json.dump({"diffs": diffs.tolist()}, open("/tmp/cb_result.json", "w"))


async def main():
    if "load" in sys.argv or not os.path.exists(CACHE):
        await load()
    with open(CACHE, "rb") as f:
        data = pickle.load(f)
    print("names", len(data["names"]), "sessions", len(data["days"]), "current events", len(data["current"]))
    if "load" in sys.argv:
        return
    await parity(data["names"], data["days"], sorted(data["days"]))
    analyse(data)


if __name__ == "__main__":
    asyncio.run(main())
