"""Five-seed rank-average retest on a FRESH draw (registered 22 Nov 2026, in this docstring, BEFORE any fit ran; offline, record-only, no live change).

Why: on 19 Nov the five-seed rank average of seeds 7 to 11 (cell s5) gained +0.095 mean net Sharpe on 7 of 8 calendars (q 0.21, not met). The 21 Nov noise
floor (reports/Quant trial results - 19 Nov.md) puts one fit's Sharpe at sd 0.047, so +0.095 is about two sd of a single comparator fit: the test can
only be read against fresh fits, not by re-reading the old ones.

Draw: seeds 12, 13, 14, 15, 16 (never used before; the 19/20 Nov fits used 7 to 11) plus `base` (seed 7) refitted in the SAME process on the SAME
panel (trial_quant_scores.py --cells base,seed12,...,seed16 --refresh-inputs, one process, so rows and columns line up; a first noise run on mixed
panels was discarded for exactly that reason). The bag is built offline: per scored row, each member's predictions are turned into cross-sectional
percentiles (bs.percentiles) and averaged; S0 is simulated on the bag exactly as on any cell (simple returns, 10 bps a side, 5.3% fee as the trials'
accounting, eight calendars, one unit per block).

Details the 19 Nov registration left open, fixed now:
  comparator    `base` (seed 7) on this panel, as in the original test (so the same arithmetic); the five singles' mean Sharpe is reported beside it,
                descriptive only, because it is the lower-noise comparator (sd 0.047/sqrt(5) = 0.021).
  bar (all)     (1) the bag beats base by more than 0.094 (= 2 x 0.047, two sd of one fit) on the mean over calendars, AND by more than 0 on at least 6
                of the 8 calendars; (2) the bag's paired date-cluster bootstrap p (10,000 draws, the trials' seed), BH-adjusted over the 35-trial
                family (known p-values from the 19 Nov results.json, every unknown one counted as p = 1), has q below 0.10.
  trial count   this is one trial: 36 after it is run (35 registered through 21 Nov, reports/Upgrade pre-registrations - 12 Nov.md).
  reading       if the bar is not met, the five-seed average is judged not shown to help at the registered size; the descriptive comparison to the five-single
                mean is reported but changes nothing. No production use either way: shipping five fits live is the owner's decision (about 5x fit CPU).

    python scripts/trial_quant_bag.py --data /out
"""
import argparse
import json
import pickle
import sys
from pathlib import Path
from typing import Dict, List, Tuple

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from scripts import trial_quant_common as qc  # noqa: E402
from shared.utils import book_strategies as bs  # noqa: E402

FRESH = ["seed12", "seed13", "seed14", "seed15", "seed16"]
MEMBER_SD = 0.047
BAR_MEAN = 2 * MEMBER_SD
BAR_WINS = 6
Q_MAX = 0.10
FAMILY = 35
DRAWS = qc.BOOTSTRAP_DRAWS
Scores = Dict[int, Tuple[np.ndarray, np.ndarray]]


def rank_average(members: List[Scores]) -> Scores:
    """Per row present in every member: the mean of the members' cross-sectional percentiles over the same columns (sorted column order)."""
    rows = set(members[0])
    for m in members[1:]:
        rows &= set(m)
    out: Scores = {}
    for r in sorted(rows):
        cols = np.asarray(members[0][r][0])
        if any(not np.array_equal(np.asarray(m[r][0]), cols) for m in members[1:]):
            continue                                                       # members must be scored on the same names: otherwise skipped, never mixed
        out[r] = (cols, np.mean([bs.percentiles(np.asarray(m[r][1], dtype=np.float64)) for m in members], axis=0))
    return out


def bh_q(p: float, known: List[float], family: int = FAMILY) -> float:
    """BH q of `p` in a family of `family` tests where only `known` are available and every other test counts as p = 1 (conservative)."""
    rank = 1 + sum(1 for x in known if x < p)
    return min(1.0, p * family / rank)


def verdict(per_cal_diff: Dict[str, float], p: float, known: List[float]) -> dict:
    mean = float(np.mean(list(per_cal_diff.values())))
    wins = int(sum(v > 0 for v in per_cal_diff.values()))
    q = bh_q(p, known)
    return {"mean_diff": mean, "wins": wins, "p": p, "q": q, "mean_ok": mean > BAR_MEAN, "wins_ok": wins >= BAR_WINS, "q_ok": q < Q_MAX,
            "met": bool(mean > BAR_MEAN and wins >= BAR_WINS and q < Q_MAX)}


def load(data: Path, name: str) -> Scores:
    with open(data / f"scores_{name}.pkl", "rb") as fh:
        return pickle.load(fh)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", default="/out")
    ap.add_argument("--results", default="")
    args = ap.parse_args()
    data = Path(args.data)
    inp = qc.Inputs.load(data / "inputs.npz")
    mk = qc.Market(inp)
    base_scores = load(data, "base")
    members = [load(data, n) for n in FRESH]
    bag = rank_average(members)
    first = max(min(base_scores), min(bag), 575)
    bin0 = first + qc.BLOCK + 1
    runs = {"base": qc.run_cell("base", bs.S0, mk.provider(base_scores), inp, first, fee_bps=44.0),
            "bag": qc.run_cell("bag", bs.S0, mk.provider(bag), inp, first, fee_bps=44.0)}
    singles = {n: qc.run_cell(n, bs.S0, mk.provider(s), inp, first, fee_bps=44.0) for n, s in zip(FRESH, members)}
    paired = qc.paired(runs["bag"], runs["base"], bin0, DRAWS)
    diff = {o: v["sharpe"] - v["sharpe_s0"] for o, v in paired["per_calendar"].items()}
    known: List[float] = []
    if args.results:
        res = json.load(open(args.results))
        known = [v["p"] for grp in ("new_cells", "stored_cells_q", "stored_cells") for v in (res.get(grp) or {}).values() if isinstance(v, dict) and "p" in v]
    single_mean = {str(o): float(np.mean([bs.sharpe(r.results[o].block_returns) for r in singles.values()])) for o in runs["bag"].offsets}
    bag_sh = {str(o): bs.sharpe(runs["bag"].results[o].block_returns) for o in runs["bag"].offsets}
    out = {"verdict": verdict({str(o): d for o, d in diff.items()}, paired["p"], known), "per_calendar_bag": bag_sh, "per_calendar_base": {str(o): v["sharpe_s0"] for o, v in paired["per_calendar"].items()},
           "per_calendar_mean_of_five_singles": single_mean, "bag_minus_mean_of_singles": float(np.mean([bag_sh[o] - single_mean[o] for o in bag_sh])),
           "single_fit_means": {n: float(np.mean([bs.sharpe(r.results[o].block_returns) for o in r.offsets])) for n, r in singles.items()},
           "known_p_values": len(known), "mean_sharpe_bag": float(np.mean(list(bag_sh.values()))), "mean_sharpe_base": paired["mean_sharpe_s0"],
           "max_dd_bag": paired["max_dd"], "max_dd_base": paired["max_dd_s0"], "trial_count_after": FAMILY + 1}
    (data / "bag.json").write_text(json.dumps(out, indent=1, default=float))
    print(json.dumps(out, indent=1, default=float))


if __name__ == "__main__":
    main()
