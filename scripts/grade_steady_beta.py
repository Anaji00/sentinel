"""Forward record of H2 (steady beta 0.6), rule fixed 5 Dec 2026 after the replay passed and BEFORE any forward return was read
(reports/Theory tests results - 5 Dec.md). Read-only; the live book is not touched and nothing is recorded by a service: the record is rebuilt from
the live stored B1 weights that `fair_combined` rows already keep, and daily closes.

Rule: from the first row on or after 7 Dec 2026, both books hold the stored B1 names with the long side at 1.0. The fixed book holds the short side at
0.4; H2 sets it, only on a day the stored names change (and on its first day), by trial_quant_theories.steady_short from 126-session betas of closes up
to that day. Next-session returns, 10 bps on weight changes (first entry charged to neither), borrow 44 bps per 21 sessions on each short side; a day
with a missing row or price is left out of both, its trade cost carried.
Judged once, at 126 scored sessions (about mid-June 2027), all three: H2's realised beta to SPY nearer 0.6 than the fixed book's; its yearly return left
after SPY not lower by more than 1 point; its largest fall no worse by more than 1 point. Under 126 nothing about returns is computed. Six or so
rebuilds cannot prove a higher Sharpe; a pass only supports asking the owner.

Run: as scripts/grade_fair_combined.py, with scripts/grade_steady_beta.py.
"""
import asyncio
import json
import sys
from datetime import date, timedelta
from pathlib import Path
from typing import Any, Dict, Mapping, Optional, Sequence

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from scripts import grade_fair_combined as fc  # noqa: E402
from scripts import trial_quant_theories as th  # noqa: E402
from shared.utils.book_exposure import daily_returns  # noqa: E402

START = date(2026, 12, 7)
SESSIONS = 126
BETA_SESSIONS = 126
MIN_BETA_RETURNS = 63
ALPHA_SLACK_PCT, FALL_SLACK = 1.0, 0.01
Closes = Mapping[str, Mapping[date, float]]


def name_beta(name: str, closes: Closes, day: date) -> float:
    """126-session beta to SPY from closes up to and including `day`; 1.0 when under 63 common returns (as the replay treats an unknown beta)."""
    spy_days = sorted(d for d in closes.get("SPY", {}) if d <= day)[-(BETA_SESSIONS + 1):]
    own = daily_returns({d: closes.get(name, {})[d] for d in spy_days if d in closes.get(name, {})})
    spy = daily_returns({d: closes["SPY"][d] for d in spy_days})
    common = [d for d in own if d in spy]
    if len(common) < MIN_BETA_RETURNS:
        return 1.0
    x, y = np.array([spy[d] for d in common]), np.array([own[d] for d in common])
    var = float(((x - x.mean()) ** 2).sum())
    return float(((x - x.mean()) * (y - y.mean())).sum() / var) if var > 0 else 1.0


def books(rows: Mapping[date, Mapping[str, Any]], closes: Closes) -> Dict[date, Dict[str, Any]]:
    """{day: row with weights for the fixed ('B1') and the H2 ('F5' slot) books}, in the shape the fair grader scores."""
    out: Dict[date, Dict[str, Any]] = {}
    names: Optional[frozenset] = None
    short = th.SHORT
    for day in sorted(d for d in rows if d >= START):
        stored = {n: w for n, w in rows[day]["weights"]["B1"].items() if w}
        longs, shorts = [n for n, w in stored.items() if w > 0], [n for n, w in stored.items() if w < 0]
        if frozenset(stored) != names:
            names = frozenset(stored)
            bl = float(np.mean([name_beta(n, closes, day) for n in longs])) if longs else 1.0
            bsh = float(np.mean([name_beta(n, closes, day) for n in shorts])) if shorts else 1.0
            short = th.steady_short(bl, bsh)

        def sized(short_size: float) -> Dict[str, float]:
            lw = sum(stored[n] for n in longs) or 1.0
            sw = -sum(stored[n] for n in shorts) or 1.0
            return {n: (w * th.LONG / lw if w > 0 else w * short_size / sw) for n, w in stored.items()}

        out[day] = {"weights": {"B1": sized(th.SHORT), "F5": sized(short)}, "held": {}, "short": short}
    return out


def grade(rows: Mapping[date, Mapping[str, Any]], sessions: Sequence[date], closes: Closes) -> Dict[str, Any]:
    built = books(rows, closes)
    days, left_out = fc.scored_days(built, sessions, closes)
    out: Dict[str, Any] = {"rows": len(built), "scored_sessions": len(days), "left_out": left_out, "needed": SESSIONS,
                           "h2_short_sizes": sorted({round(v["short"], 3) for v in built.values()})}
    if len(days) < SESSIONS:
        return {**out, "status": "too early: no return is computed"}
    window = days[:SESSIONS]
    market = np.array([closes["SPY"][d["next"]] / closes["SPY"][d["day"]] - 1.0 for d in window])
    got: Dict[str, Dict[str, float]] = {}
    for key, label in (("B1", "fixed"), ("F5", "steady")):
        r = np.array([sum(w * (closes[n][d["next"]] / closes[n][d["day"]] - 1.0) for n, w in d["weights"][key].items()) - fc.COST * d["traded"][key]
                      - fc.FEE_PER_SESSION * -sum(w for w in d["weights"][key].values() if w < 0) for d in window])
        coef, *_ = np.linalg.lstsq(np.column_stack([np.ones(len(market)), market]), r, rcond=None)
        got[label] = {"net_return": float(np.prod(1 + r) - 1), "beta": float(coef[1]), "alpha_pct": float(coef[0]) * 252 * 100,
                      "max_drawdown": th.largest_fall(r)}
    f, s = got["fixed"], got["steady"]
    bars = {"beta_nearer_0.6": abs(s["beta"] - th.TARGET_BETA) < abs(f["beta"] - th.TARGET_BETA),
            "alpha_not_lower_1pt": s["alpha_pct"] >= f["alpha_pct"] - ALPHA_SLACK_PCT, "fall_no_worse_1pt": s["max_drawdown"] >= f["max_drawdown"] - FALL_SLACK}
    return {**out, "status": "registered reading", "books": got, "bars": bars, "supports_asking_the_owner": all(bars.values())}


async def main() -> None:
    from shared.db import get_timescale

    db = await get_timescale()
    rows: Dict[date, Mapping[str, Any]] = {}
    for r in await db.query("SELECT day, payload FROM book_shadow_ledger WHERE kind = 'fair_combined' AND day >= $1::date ORDER BY day", START) or []:
        p = r["payload"]
        rows[r["day"]] = json.loads(p) if isinstance(p, (str, bytes)) else p
    if not rows:
        print(json.dumps({"rows": 0, "status": "too early: no forward row yet"}))
        return
    since = min(rows) - timedelta(days=220)
    names = sorted({n for p in rows.values() for n in p["weights"]["B1"]} | {"SPY"})
    closes: Dict[str, Dict[date, float]] = {}
    for k in range(0, len(names), 200):
        for r in await db.query("SELECT ticker, day, close FROM daily_bars WHERE ticker = ANY($1::text[]) AND day >= $2::date AND close > 0",
                                names[k:k + 200], since) or []:
            closes.setdefault(r["ticker"], {})[r["day"]] = float(r["close"])
    sessions = sorted(d for d in closes.get("SPY", {}) if d >= min(rows))
    print(json.dumps(grade(rows, sessions, closes), indent=1, default=str))


if __name__ == "__main__":
    asyncio.run(main())
