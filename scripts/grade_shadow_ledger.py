"""Read-only grading of the shadow ledger's `shock_catch_up` rows (S1; shared/utils/shadow_grading.py). Run inside a container that can reach the database:

    MSYS_NO_PATHCONV=1 docker exec -w /app sentinel-factor-model python scripts/grade_shadow_ledger.py [--out reports/shock_grading.json]

It reads book_shadow_ledger and daily_bars and writes nothing to either. It refuses (and says how many signals it found) until S1 has 200 same-direction
signals over 30 recording days. Each signal's forward move is the name's simple return from the row's session close to the close five sessions later; a signal
whose five later sessions are not all in daily_bars yet is left ungraded (never zero). It also prints the borrow_2pct series (mean and range of the daily cost).
"""
import argparse
import asyncio
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from shared.db import get_timescale  # noqa: E402
from shared.utils import shadow_grading as sg  # noqa: E402

HORIZON = 5


def _kind(signal: dict) -> str:
    kinds = {k for p in (signal.get("paths") or []) for k in (p.get("kinds") or [])[:1]}
    return kinds.pop() if len(kinds) == 1 else "mixed"


async def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="")
    args = ap.parse_args()
    db = await get_timescale()
    ledger = await db.query("SELECT day, payload FROM book_shadow_ledger WHERE kind = 'shock_catch_up' ORDER BY day")
    rows = []
    for r in ledger:
        payload = json.loads(r["payload"]) if isinstance(r["payload"], str) else r["payload"]
        for s in payload.get("signals") or []:
            bars = await db.query("SELECT day, close FROM daily_bars WHERE ticker = $1 AND day >= $2::date ORDER BY day LIMIT $3", s["ticker"], r["day"], HORIZON + 1)
            fwd = None
            if len(bars) == HORIZON + 1 and bars[0]["day"] == r["day"] and bars[0]["close"]:
                fwd = float(bars[-1]["close"]) / float(bars[0]["close"]) - 1.0
            rows.append({"day": r["day"].isoformat(), "ticker": s["ticker"], "gap": s["gap"], "implied": s["implied"], "fwd": fwd,
                         "same_direction": s.get("same_direction"), "kind": _kind(s)})
    out = {"signals_recorded": len(rows), "graded": sum(1 for x in rows if x["fwd"] is not None), "grading": sg.grade(rows)}
    borrow = await db.query("SELECT (payload->>'daily_cost_bps_nav')::float AS c FROM book_shadow_ledger WHERE kind = 'borrow_2pct' ORDER BY day")
    costs = [b["c"] for b in borrow if b["c"] is not None]
    out["borrow_2pct_bps_nav"] = {"days": len(costs), "mean": sum(costs) / len(costs) if costs else None, "min": min(costs) if costs else None, "max": max(costs) if costs else None}
    text = json.dumps(out, indent=1, default=str)
    if args.out:
        Path(args.out).write_text(text)
    print(text)


if __name__ == "__main__":
    asyncio.run(main())
