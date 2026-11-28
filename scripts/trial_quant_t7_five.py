"""T7 drawdown rule re-run on FIVE fits (registered 27 Nov 2026, in this docstring and reports/Upgrade pre-registrations - 12 Nov.md, before the run;
offline, record-only; no trader, sizing or kill-switch change).

Why: on 19 Nov, on one fit, the rule cut the mean maximum drawdown 24% and the mean worst block 37% but cost 0.054 Sharpe against a limit of 0.05, a miss by
0.004, far inside the 0.047 one-fit noise found on 21 Nov.

Cell (unchanged from the 18 Nov registration): S0 with 0.5x gross after a 15% drawdown from the trailing peak, back to 1.0x once half of the fall is recovered
(qc.simulate_ext dd_policy). Fits: `base` (seed 7) and seeds 8 to 11 from one process on one panel (the noise-floor fits). Simple returns, 10 bps a side, borrow
at 5.3% a year as on 19 Nov (2.0% reported beside it, descriptive), eight calendars. Each fit is compared with ITSELF without the rule, so most fit noise cancels.

Bar (the registered one, now on the five-fit mean; all three): mean maximum drawdown smaller by at least 20% relative; mean worst block smaller by at least 20%
relative; mean Sharpe difference no worse than -0.05. "Mean" is over fits and calendars. Reported beside it, not part of the bar: the sd of the Sharpe
difference across fits and the number of fits that pass alone. Counts as one more trial (38). Meeting the bar changes nothing live: adopting the rule changes
sizing and the kill switch, which is the owner's decision.

    python scripts/trial_quant_t7_five.py --data /out
"""
import argparse
import json
import pickle
import statistics
import sys
from pathlib import Path
from typing import Dict, List, Mapping

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

FITS = ["base", "seed8", "seed9", "seed10", "seed11"]
MIN_GAIN = 0.20
MAX_SHARPE_COST = 0.05


def summarise(per_fit: Mapping[str, Mapping[str, float]]) -> Dict[str, object]:
    """per_fit: {fit: {sharpe, sharpe_s0, max_dd, max_dd_s0, worst, worst_s0}} (each already a mean over calendars). The registered bar on the five-fit mean."""
    def mean(k: str) -> float:
        return float(statistics.fmean(v[k] for v in per_fit.values()))

    dd_gain = 1.0 - abs(mean("max_dd")) / abs(mean("max_dd_s0"))
    wb_gain = 1.0 - abs(mean("worst")) / abs(mean("worst_s0"))
    diffs = [v["sharpe"] - v["sharpe_s0"] for v in per_fit.values()]
    diff = float(statistics.fmean(diffs))
    alone = sum(1 for v in per_fit.values() if (1 - abs(v["max_dd"]) / abs(v["max_dd_s0"])) >= MIN_GAIN
                and (1 - abs(v["worst"]) / abs(v["worst_s0"])) >= MIN_GAIN and v["sharpe"] - v["sharpe_s0"] >= -MAX_SHARPE_COST)
    return {"max_dd_gain": dd_gain, "worst_block_gain": wb_gain, "sharpe_diff": diff,
            "sharpe_diff_sd_across_fits": float(statistics.stdev(diffs)) if len(diffs) > 1 else None, "fits": len(per_fit), "fits_passing_alone": alone,
            "dd_ok": dd_gain >= MIN_GAIN, "worst_ok": wb_gain >= MIN_GAIN, "sharpe_ok": diff >= -MAX_SHARPE_COST,
            "met": bool(dd_gain >= MIN_GAIN and wb_gain >= MIN_GAIN and diff >= -MAX_SHARPE_COST)}


def run(data: Path) -> None:
    from scripts import trial_quant_common as qc
    from shared.utils import book_strategies as bs

    inp = qc.Inputs.load(data / "inputs.npz")
    mk = qc.Market(inp)
    out: Dict[str, object] = {}
    for label, fee in (("5.3%", 44.0), ("2.0%", qc.FEE_BPS["2.0%"])):
        per: Dict[str, Dict[str, float]] = {}
        for n in FITS:
            with open(data / f"scores_{n}.pkl", "rb") as fh:
                scores = pickle.load(fh)
            first = max(min(scores), 575)
            prov = mk.provider(scores)
            s0 = qc.run_cell("S0", bs.S0, prov, inp, first, fee_bps=fee)
            dd = qc.run_cell("DD", bs.S0, prov, inp, first, fee_bps=fee, dd_policy=True)
            offs: List[int] = [o for o in dd.offsets if o in s0.results]
            m = lambda cell, f: float(np.mean([f(cell.results[o]) for o in offs]))  # noqa: E731
            per[n] = {"sharpe": m(dd, lambda r: bs.sharpe(r.block_returns)), "sharpe_s0": m(s0, lambda r: bs.sharpe(r.block_returns)),
                      "max_dd": m(dd, lambda r: r.max_drawdown), "max_dd_s0": m(s0, lambda r: r.max_drawdown),
                      "worst": m(dd, lambda r: float(np.min(r.block_returns))), "worst_s0": m(s0, lambda r: float(np.min(r.block_returns)))}
        out[label] = {"verdict": summarise(per), "per_fit": per}
    out["trial_count_after"] = 38
    (data / "t7_five.json").write_text(json.dumps(out, indent=1, default=float))
    print(json.dumps(out, indent=1, default=float))


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", default="/out")
    run(Path(ap.parse_args().data))
