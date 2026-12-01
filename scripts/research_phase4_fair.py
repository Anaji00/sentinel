"""
The fair repeat of Phase 4's tracking-error buffer, marginal-score deadband and combined rows, with B1's size and breadth enforced
(reports/Phase 4 fair repeat pre-registration - 30 Nov.md). Read-only replay on the first run's saved inputs; no database.

    python scripts/research_phase4_fair.py --out <the first run's output folder>
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any, Dict, List

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from scripts import research_pa_pb_sim as pa_sim  # noqa: E402
from scripts import research_phase4_replay as r  # noqa: E402
from scripts.run_book_strategies import OFFSETS, calendar_start  # noqa: E402
from shared.utils import book_strategies as bs  # noqa: E402
from shared.utils import turnover_control as tc  # noqa: E402

ROWS = {"F3": "T3", "F4": "T4", "F5": "T5"}
NAMES = {"F3": "trade only part of each change", "F4": "skip trades not worth their cost", "F5": "all four together"}
TRIES = 12                                  # the first run's nine and these three
LOWER_TAIL = 0.05 / TRIES
GROSS_RANGE = (0.45, 0.55)


def fair_path(row: str, d: r.Data, start: int, last: int) -> Dict[str, Any]:
    """The first run's rule for ROWS[row], with every target it produces made comparable with B1's book of that session. Also returns what
    the version held: mean gross each side over all sessions, and the largest multiple of B1's names on a side at a trading session."""
    watched: Dict[str, List[float]] = {"long": [], "short": [], "breadth": []}
    plain = r.run_daily

    def limited(ret, begin, end, decide, **kw):
        def wrapped(t, current, past):
            if t > begin + bs.BLOCK:                      # held over the evaluated sessions, before today's trade
                watched["long"].append(float(current[current > 0].sum()))
                watched["short"].append(float(-current[current < 0].sum()))
            target = decide(t, current, past)
            if target is None:
                return None
            reference = r.b0_book(d, t)
            if reference is None:
                return target
            out = tc.comparable_book(target, reference)
            for sign in (1.0, -1.0):
                base = int((reference * sign > 0).sum())
                if base:
                    watched["breadth"].append(int((out * sign > 0).sum()) / base)
            return out
        return plain(ret, begin, end, wrapped, **kw)

    r.run_daily = limited
    try:
        path = r.path_for(ROWS[row], d, start, last)
    finally:
        r.run_daily = plain
    return {"path": path, "long": float(np.mean(watched["long"])), "short": float(np.mean(watched["short"])),
            "breadth": float(max(watched["breadth"]))}


def comparable(cells: List[Dict[str, Any]]) -> bool:
    return all(GROSS_RANGE[0] <= c["long"] <= GROSS_RANGE[1] and GROSS_RANGE[0] <= c["short"] <= GROSS_RANGE[1]
               and c["breadth"] <= tc.BREADTH_MULTIPLE + 1e-9 for c in cells)


def evaluate(d: r.Data, offsets: List[int]) -> Dict[str, Any]:
    T = d.ret.shape[0]
    starts = {o: calendar_start(d.first_scored, o) for o in offsets}
    n_blocks = min((T - 1 - (s + bs.BLOCK)) // bs.BLOCK for s in starts.values())
    base: Dict[int, Dict[str, Any]] = {}
    table: Dict[str, Dict[int, Dict[str, Any]]] = {row: {} for row in ROWS}
    held: Dict[str, List[Dict[str, Any]]] = {row: [] for row in ROWS}
    for o, start in starts.items():
        first_eval, last = start + bs.BLOCK, start + bs.BLOCK * (n_blocks + 1)
        base[o] = r.measures(r.path_for("B0", d, start, last), first_eval, n_blocks)
        if not np.allclose(base[o]["blocks"], pa_sim.simulate_legs(d.section, d.ret, start, n_blocks).block_returns, atol=1e-10):
            raise RuntimeError(f"calendar {o}: current B1 does not reproduce")
        for row in ROWS:
            got = fair_path(row, d, start, last)
            table[row][o] = r.measures(got["path"], first_eval, n_blocks)
            held[row].append(got)
        print(f"calendar {o} done", flush=True)
    base_mean = {k: float(np.mean([base[o][k] for o in base])) for k in ("sharpe", "turnover", "max_drawdown")}
    rows: Dict[str, Any] = {}
    for row, cells in table.items():
        mean = {k: float(np.mean([cells[o][k] for o in cells])) for k in ("sharpe", "turnover", "max_drawdown")}
        deltas = [cells[o]["sharpe"] - base[o]["sharpe"] for o in cells]
        diff = np.mean([cells[o]["blocks"] - base[o]["blocks"] for o in cells], axis=0)
        lower = r.bootstrap_lower(diff, tail=LOWER_TAIL)
        drawdown_ok = mean["max_drawdown"] >= base_mean["max_drawdown"] - 0.01
        change = mean["turnover"] / base_mean["turnover"] - 1.0
        fair = comparable(held[row])
        rows[row] = {**mean, "sharpe_delta": float(np.mean(deltas)), "calendars_ahead": int(sum(x > 0 for x in deltas)),
                     "turnover_change": change, "bootstrap_lower": lower, "comparable": fair,
                     "gross_long": float(np.mean([c["long"] for c in held[row]])),
                     "gross_short": float(np.mean([c["short"] for c in held[row]])),
                     "most_names_vs_b1": float(max(c["breadth"] for c in held[row])),
                     "supports": bool(fair and np.mean(deltas) >= 0.10 and sum(x > 0 for x in deltas) >= 7 and drawdown_ok and lower > 0),
                     "relief": bool(fair and change <= -0.30 and np.mean(deltas) >= -0.02 and drawdown_ok)}
    return {"calendars": len(offsets), "blocks": n_blocks, "base": base_mean, "rows": rows}


def markdown(out: Dict[str, Any]) -> str:
    b = out["base"]
    lines = ["| Row | Comparable | Held long / short | Net Sharpe | vs B1 | Calendars ahead | Turnover | Change | Max drawdown | Bootstrap lower bound "
             "| Supports promotion | Turnover relief |", "|---|---|---|---|---|---|---|---|---|---|---|---|",
             f"| B0 current B1 | | 0.50 / 0.50 | {b['sharpe']:.3f} | | | {b['turnover']:.2f}x | | {b['max_drawdown']:.1%} | | | |"]
    for row, e in out["rows"].items():
        yes = lambda v: "yes" if v else "no"                                   # noqa: E731
        lines.append(f"| {row} {NAMES[row]} | {yes(e['comparable'])} | {e['gross_long']:.2f} / {e['gross_short']:.2f} | {e['sharpe']:.3f} | "
                     f"{e['sharpe_delta']:+.3f} | {e['calendars_ahead']} of {out['calendars']} | {e['turnover']:.2f}x | {e['turnover_change']:+.0%} | "
                     f"{e['max_drawdown']:.1%} | {e['bootstrap_lower']:+.5f} | {yes(e['supports'])} | {yes(e['relief'])} |")
    return "\n".join(lines) + "\n"


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out", required=True)
    args = ap.parse_args()
    out = Path(args.out)
    result = evaluate(r.load_data(out), OFFSETS)
    (out / "phase4_fair_results.json").write_text(json.dumps(result, indent=1))
    (out / "phase4_fair_table.md").write_text(markdown(result))
    print(markdown(result))


if __name__ == "__main__":
    main()
