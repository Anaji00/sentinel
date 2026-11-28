import sys
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import trial_quant_common as qc  # noqa: E402


def test_trials_record_has_per_cell_sharpe_variance_and_count():
    rng = np.random.default_rng(1)
    blocks = {"A": rng.normal(0.01, 0.04, 120), "B": rng.normal(0.005, 0.04, 120), "TINY": rng.normal(0, 1, 5), "FLAT": np.zeros(50)}
    rec = qc.trials_record(blocks, 35)
    assert rec["n_trials"] == 35 and set(rec["cells"]) == {"A", "B"} and set(rec["skipped"]) == {"TINY", "FLAT"}
    a, b = rec["cells"]["A"]["monthly_sharpe"], rec["cells"]["B"]["monthly_sharpe"]
    assert abs(rec["sr_variance"] - np.var([a, b], ddof=1)) < 1e-12 and rec["cells"]["A"]["n_blocks"] == 120
    assert qc.trials_record({"A": blocks["A"]}, 1)["sr_variance"] is None                      # one cell has no variance: unknown, not zero
