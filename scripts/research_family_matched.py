"""Read-only. R4 (registered 27 Nov): correlation families against a control matched on the stock's own move (shared/utils/matched_control.py).

Run: docker exec -i -w /app sentinel-agents-heavy python - < scripts/research_family_matched.py   (about 1 GiB at most, a few minutes)
"""
import asyncio
import random
import sys
from collections import defaultdict
from datetime import date, datetime, timezone

sys.path.insert(0, "/app")

from shared.db import get_timescale  # noqa: E402
from shared.utils import direction_grading as dg  # noqa: E402
from shared.utils import matched_control as mc  # noqa: E402
from shared.utils.paper_ledger import entry_session  # noqa: E402
from shared.utils.producer_grades import rule_family  # noqa: E402

DAYS = 90
KS = (1, 5)
MIN_DATES = 20
_SQL = """SELECT rule_name, primary_entity_id AS t, detected_at AS at FROM correlations
          WHERE detected_at > NOW() - ($1 || ' days')::interval AND primary_entity_id ~ '^[A-Z]{1,5}$'"""
_BARS = "SELECT ticker, day, open, close FROM daily_bars WHERE ticker = ANY($1::text[]) AND day > CURRENT_DATE - 260 AND close > 0 AND open > 0 ORDER BY ticker, day"


async def main() -> None:
    db = await get_timescale()
    units = {}
    for r in await db.query(_SQL, str(DAYS)) or []:
        at = r["at"]
        at = datetime.fromisoformat(at.replace("Z", "+00:00")) if isinstance(at, str) else at
        units.setdefault((rule_family(r["rule_name"]), r["t"], at.astimezone(timezone.utc).date()), at)
    tickers = sorted({k[1] for k in units} | {"SPY"})
    bars = {}
    for i in range(0, len(tickers), 400):
        for r in await db.query(_BARS, tickers[i:i + 400]) or []:
            b = bars.setdefault(r["ticker"], ([], [], []))
            d = r["day"] if isinstance(r["day"], date) else date.fromisoformat(str(r["day"])[:10])
            b[0].append(d)
            b[1].append(float(r["open"]))
            b[2].append(float(r["close"]))
    spy = bars["SPY"]
    spy_by_day = {d: (o, c) for d, o, c in zip(*spy)}
    spy_close = {d: c for d, c in zip(spy[0], spy[2])}
    pool = [t for t in bars if t != "SPY" and len(bars[t][0]) > 90]
    print(f"units {len(units)}, tickers with bars {len(pool)}")
    rng = random.Random(mc.SEED)
    moves_cache = {}

    def moves_at(at):
        key = entry_session(spy[0], at)                     # the controls' own moves depend only on which session would be the entry
        if key not in moves_cache:
            out = {}
            for t in pool:
                m = mc.own_move(bars[t], spy_close, at)
                if m is not None:
                    out[t] = m
            moves_cache[key] = out
        return moves_cache[key]

    cells = defaultdict(lambda: defaultdict(list))
    dropped_units = defaultdict(int)
    n_done = 0
    for (fam, t, d), at in units.items():
        n_done += 1
        mv = moves_at(at)
        for k in KS:
            x = mc.excess_for_unit(t, at, k, bars, spy_by_day, spy_close, mv, rng)
            if x is None:
                dropped_units[k] += 1
                continue
            cells[(fam, k)][d].append(x)
    print(f"units dropped (no bars, no ratio or under {mc.MIN_MATCHES} matches): {dict(dropped_units)}")
    rows = []
    for (fam, k), by in cells.items():
        per = {d: sum(v) / len(v) for d, v in by.items()}
        if len(per) < 8:
            continue
        vals = [per[x] for x in sorted(per)]
        mean = sum(vals) / len(vals)
        t = dg.t_over(vals)
        h1, h2 = mc.halves(per)
        judged = len(per) >= MIN_DATES and t is not None
        rows.append((fam, k, sum(len(v) for v in by.values()), len(per), mean, t, h1, h2, judged))
    judged1 = [r for r in rows if r[1] == 1 and r[8]]
    keep = dg.benjamini_hochberg([dg.two_sided_p(r[5]) for r in judged1], q=0.10) if judged1 else []
    surv = {r[0]: k for r, k in zip(judged1, keep)}
    print("family | k | units | dates | mean excess over own-move control | t | first half | second half | verdict | BH")
    for fam, k, n, nd, mean, t, h1, h2, judged in sorted(rows, key=lambda r: (r[1], -(r[5] or -99))):
        if not judged:
            v = "not judged"
        elif mean >= 0.05 and t >= 2 and h1 > 0 and h2 > 0:
            v = "SURVIVES" if k == 1 else "above (reported)"
        elif mean <= -0.05 and t <= -2 and h1 < 0 and h2 < 0:
            v = "BELOW own-move peers"
        else:
            v = "no difference"
        bh = "" if k != 1 or not judged else ("survives" if surv.get(fam) else "not surviving")
        print(f"{fam[:55]:55s} | {k} | {n:5d} | {nd:3d} | {mean:+.3f} | {t if t is None else round(t, 2)} | {h1:+.3f} | {h2:+.3f} | {v} | {bh}")


asyncio.run(main())
