"""Five-seed rank average, third draw (registered 27 Nov 2026, in this docstring, BEFORE any of these fits ran; offline, record-only, no live change).

Earlier: seeds 7 to 11 gained +0.095 mean net Sharpe over seed 7 (19 Nov, BH q 0.21, not met); seeds 12 to 16 gained +0.077 over seed 7 (22 Nov,
trial 36, not met) and +0.071 over the mean of their own five single fits. The comparator below, and its +0.05 bar, were proposed on 22 Nov AFTER that
+0.071 was seen. The draw is new but the panel and period are the same, so a pass shows the gain survives new seeds, not new market data.

Draw: seeds 17, 18, 19, 20, 21, never fitted before, all in one process on one freshly built panel. The bag is the per-row mean of the five members'
cross-sectional percentiles (trial_quant_bag.rank_average). S0 is simulated on the bag and on each member alone: simple returns, 10 bps a side, 5.3%
borrow, eight calendars, one unit per block.
Comparator: per calendar, the mean Sharpe of the five single fits (sd about 0.047 / sqrt(5) = 0.021, against 0.047 for one fit).
Bar (both): (1) bag minus comparator, averaged over the eight calendars, is at least +0.05; (2) it is above zero on at least 6 of the 8.
No p-value condition: the comparator is a mean of five runs, not one paired cell. This is weaker than T3 and trial 36, and a pass does not overturn them.
Reading: met means the average is worth putting to the owner (live use is the owner's decision, about 5x fit CPU, model-switch margin applies); not met
means the question is closed on this panel. It counts as one more registered trial: take the next number from the pre-registration record at run time.
Run window: its own capped container (see trial_quant_scores.py), one heavy job at a time, after quant-trials' stage 2 rerun, never 22:00 to 06:00 UTC.

    python scripts/trial_quant_bag3.py fit   --out /out3      (a NEW directory, so every column comes from this one panel)
    python scripts/trial_quant_bag3.py judge --out /out3
"""
import argparse
import asyncio
import json
import sys
from pathlib import Path
from typing import Dict

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

SEEDS = (17, 18, 19, 20, 21)
CELLS = [f"seed{k}" for k in SEEDS]
BAR_MEAN = 0.05
BAR_WINS = 6
CALENDARS = 8


def verdict(per_calendar_diff: Dict[str, float]) -> dict:
    """The registered bar on {calendar: bag Sharpe minus the five singles' mean Sharpe}. All eight calendars or no verdict."""
    if len(per_calendar_diff) != CALENDARS or not all(np.isfinite(v) for v in per_calendar_diff.values()):
        return {"met": None, "why": "not all eight calendars have a finite difference"}
    mean = float(np.mean(list(per_calendar_diff.values())))
    wins = int(sum(v > 0 for v in per_calendar_diff.values()))
    return {"mean_diff": mean, "wins": wins, "mean_ok": mean >= BAR_MEAN, "wins_ok": wins >= BAR_WINS, "met": bool(mean >= BAR_MEAN and wins >= BAR_WINS)}


def fit(out: Path) -> None:
    from scripts import trial_quant_harness as hx
    from scripts import trial_quant_scores as ts

    ts.CELLS.update({f"seed{k}": (f"{hx.SEED_PREFIX}{k}", ts.SPEC(21, 12), "excess") for k in SEEDS})
    sys.argv = ["trial_quant_scores", "--out", str(out), "--cells", ",".join(CELLS), "--refresh-inputs"]
    asyncio.run(ts.main())


def judge(out: Path) -> None:
    from scripts import trial_quant_bag as tb
    from scripts import trial_quant_common as qc
    from shared.utils import book_strategies as bs

    inp = qc.Inputs.load(out / "inputs.npz")
    mk = qc.Market(inp)
    members = [tb.load(out, n) for n in CELLS]
    bag = tb.rank_average(members)
    first = max(min(bag), 575)
    runs = {n: qc.run_cell(n, bs.S0, mk.provider(s), inp, first, fee_bps=44.0) for n, s in zip(CELLS, members)}
    bag_run = qc.run_cell("bag", bs.S0, mk.provider(bag), inp, first, fee_bps=44.0)
    bag_sharpe = {str(o): float(bs.sharpe(bag_run.results[o].block_returns)) for o in bag_run.offsets}
    singles = {str(o): float(np.mean([bs.sharpe(r.results[o].block_returns) for r in runs.values()])) for o in bag_run.offsets}
    result = {"verdict": verdict({o: bag_sharpe[o] - singles[o] for o in bag_sharpe}), "per_calendar_bag": bag_sharpe,
              "per_calendar_mean_of_five_singles": singles,
              "single_fit_means": {n: float(np.mean([bs.sharpe(r.results[o].block_returns) for o in r.offsets])) for n, r in runs.items()}}
    (out / "bag3.json").write_text(json.dumps(result, indent=1))
    print(json.dumps(result, indent=1))


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("mode", choices=("fit", "judge"))
    ap.add_argument("--out", default="/out3")
    a = ap.parse_args()
    (fit if a.mode == "fit" else judge)(Path(a.out))
