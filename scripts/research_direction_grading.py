"""Read-only. Item 3 (registered 22 Nov in reports/Upgrade pre-registrations - 12 Nov.md): direction grading of peer-gap alerts.

Groups: regime labels and horizons on divergence alerts (direction = -sign of the stored z), and the peer family (direction from the stock's own
residual against the peers named in the alert). Outcome: beta-adjusted forward return from the first open after detection over 1 and 5 sessions,
signed by the reversion direction (positive = the gap closed). One observation per date; t over dates; halves by date; BH across judged cells.
Run: docker exec -i -w /app sentinel-api_gateway python - < scripts/research_direction_grading.py   (read-only, under 1 GiB)
"""
import asyncio
import json
import re
import sys
from collections import defaultdict
from datetime import datetime, timezone

sys.path.insert(0, "/app")

from shared.db import get_timescale  # noqa: E402
from shared.utils import direction_grading as dg  # noqa: E402
from shared.utils.paper_ledger import entry_session  # noqa: E402

PEER_RULE = "Quantitative Equity Peer Cointegration & Decoupling"
DIV_RULES = ("Stock Moving Against Its Peers, No News", "Stock Moving Against Its Peers on News")
KS = (1, 5)
_PEERS = re.compile(r"found peers for [^:]+: ([A-Z0-9., ]+?) \(", re.S)
_PEERS2 = re.compile(r"cointegrated peer correlation for [A-Z0-9.]+ with ([A-Z0-9., ]+?)\. Catalyst", re.S)   # the second description format


async def main() -> None:
    db = await get_timescale()
    rows = await db.query("""SELECT rule_name, primary_entity_id AS t, detected_at AS at, description, metrics_summary AS ms FROM correlations
                             WHERE (rule_name = $1 OR rule_name = ANY($2::text[])) AND primary_entity_id ~ '^[A-Z]{1,5}$'
                             AND detected_at > NOW() - INTERVAL '120 days' ORDER BY detected_at""", PEER_RULE, list(DIV_RULES)) or []
    first = {}
    for r in rows:
        at = r["at"]
        at = datetime.fromisoformat(at.replace("Z", "+00:00")) if isinstance(at, str) else at
        key = ("peer" if r["rule_name"] == PEER_RULE else "div", r["t"], at.astimezone(timezone.utc).date())
        first.setdefault(key, (r, at))
    peers_of = {}
    for (kind, t, d), (r, at) in first.items():
        if kind == "peer":
            m = _PEERS.search(r["description"] or "") or _PEERS2.search(r["description"] or "")
            peers_of[(kind, t, d)] = [p.strip() for p in m.group(1).split(",") if p.strip()] if m else []
    names = {k[1] for k in first} | {p for v in peers_of.values() for p in v} | {"SPY"}
    bars = defaultdict(lambda: ([], [], []))
    lst = sorted(names)
    for i in range(0, len(lst), 400):
        for r in await db.query("SELECT ticker, day, open, close FROM daily_bars WHERE ticker = ANY($1::text[]) AND day > CURRENT_DATE - 330 "
                                "AND close > 0 AND open > 0 ORDER BY ticker, day", lst[i:i + 400]) or []:
            b = bars[r["ticker"]]
            b[0].append(r["day"])
            b[1].append(float(r["open"]))
            b[2].append(float(r["close"]))
    spy_days, spy_o, spy_c = bars["SPY"]
    spy_idx = {d: i for i, d in enumerate(spy_days)}
    spy_open_by_day = dict(zip(spy_days, spy_o))
    spy_close_by_day = dict(zip(spy_days, spy_c))
    print(f"alerts {len(rows)}, first-per-date units {len(first)}, tickers with bars {len(bars)}")

    def stock_series(t):
        b = bars.get(t)
        if not b or len(b[0]) < 150:
            return None
        return b

    cells = defaultdict(lambda: defaultdict(list))        # (cell name, k) -> list of (date, signed)
    skipped = defaultdict(int)
    for (kind, t, d), (r, at) in first.items():
        b = stock_series(t)
        if b is None:
            skipped["no bars"] += 1
            continue
        days, o, c = b
        i = entry_session(days, at)
        if i is None or i < dg.BETA_SESSIONS + 2:
            skipped["no entry"] += 1
            continue
        # alignment with SPY by day
        try:
            si = spy_idx[days[i]]
        except KeyError:
            skipped["no spy day"] += 1
            continue
        # direction
        if kind == "div":
            ms = r["ms"]
            ms = json.loads(ms) if isinstance(ms, str) else (ms or {})
            z = ms.get("z")
            if z is None or z == 0:
                skipped["no z"] += 1
                continue
            sign = 1 if float(z) < 0 else -1               # below peers: reversion is up
            regime = ms.get("regime") or {}
            label = regime.get("label")
            # Rule version 2 (17 Dec, reports/No-catalyst label fix pre-registration - 17 Dec.md) changed which alerts get these two labels,
            # so their cells are graded apart from version 1's.
            if label in ("UNEXPLAINED_DISLOCATION", "CROWDED_NO_EDGE") and int(regime.get("rule_version") or 1) >= 2:
                label = f"{label}@v2"
            horizon = ms.get("horizon") or "?"
        else:
            plist = peers_of.get((kind, t, d)) or []
            ret_s = dg.simple_returns(c)
            bsr = ret_s[i - dg.BETA_SESSIONS - 1:i - 1]
            peer_series = []
            for p in plist:
                pb = bars.get(p)
                if not pb:
                    continue
                pmap = dict(zip(pb[0], dg.simple_returns(pb[2])))
                peer_series.append(pmap)
            if not peer_series:
                skipped["no peers"] += 1
                continue
            win_days = days[i - dg.BETA_SESSIONS - 1:i - 1]
            ref = []
            for dd in win_days:
                vals = [m.get(dd) for m in peer_series if m.get(dd) is not None]
                ref.append(sum(vals) / len(vals) if vals else None)
            beta_p = dg.ols_beta(bsr, ref)
            last_day = days[i - 1]
            vals = [m.get(last_day) for m in peer_series if m.get(last_day) is not None]
            gs = dg.gap_sign(ret_s[i - 1], vals, beta_p)
            sign = dg.reversion_sign(gs)
            if sign is None:
                skipped["no residual"] += 1
                continue
            label, horizon = None, None
        # beta to SPY
        spy_r = dg.simple_returns(spy_c)
        stock_r = dg.simple_returns(c)
        sr_win, mr_win = [], []
        for j in range(i - dg.BETA_SESSIONS, i):
            sj = spy_idx.get(days[j])
            sr_win.append(stock_r[j])
            mr_win.append(spy_r[sj] if sj is not None else None)
        bspy = dg.ols_beta(sr_win, mr_win, lo=-1.0, hi=4.0)
        so_al = [spy_open_by_day.get(dd, 0) for dd in days]
        sc_al = [spy_close_by_day.get(dd, 0) for dd in days]
        for k in KS:
            last = i + k - 1
            if bspy is None or last >= len(days) or si + k - 1 >= len(spy_c) or days[last] != spy_days[si + k - 1]:
                continue
            adj = dg.forward_adjusted(o, c, so_al, sc_al, i, k, bspy)
            if adj is None:
                continue
            signed = sign * adj
            name_all = ("peer family", None) if kind == "peer" else ("divergence, all", None)
            cells[(name_all[0], k)][None].append((d, signed))
            if kind == "div":
                cells[(f"divergence horizon {horizon}", k)][None].append((d, signed))
                if label:
                    cells[(f"divergence label {label}", k)][None].append((d, signed))
    print("skipped:", dict(skipped))
    results = []
    for (name, k), g in sorted(cells.items()):
        res = dg.cell(g[None], k)
        results.append((name, k, res))
    judged = [(n, k, r) for n, k, r in results if r["verdict"] != "not judged" and r["t"] is not None]
    keep = dg.benjamini_hochberg([dg.two_sided_p(r["t"]) for _, _, r in judged], q=0.10) if judged else []
    surv = {(n, k): kp for (n, k, _), kp in zip(judged, keep)}
    print("cell | k | units | dates | mean bps | t | first half | second half | verdict | BH")
    for n, k, r in results:
        bh = "" if r["verdict"] == "not judged" else ("survives" if surv.get((n, k)) else "not surviving")
        print(f"{n[:46]:46s} | {k} | {r['units']:5d} | {r['dates']:3d} | {r['mean_bps']} | {r['t']} | {r['first_half_bps']} | {r['second_half_bps']} | {r['verdict']} | {bh}")


asyncio.run(main())
