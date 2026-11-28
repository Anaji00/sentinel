"""Read-only reproductions for the 27 Nov trader changes. Pure functions only: no broker, database, Redis or network.
Run from the repository root:  python scripts/review_trader_27nov.py
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from shared.utils import auto_trade as at  # noqa: E402


def gross_exposure(missing_share: float, names_per_leg: int = 80, equity: float = 100_000.0) -> float:
    """run_once's planning when `missing_share` of a held book is absent from the size table: gross exposure afterwards, as a share of equity."""
    longs, shorts = [f"L{i}" for i in range(names_per_leg)], [f"S{i}" for i in range(names_per_leg)]
    px = {t: 10.0 for t in longs + shorts}
    held = at.target_shares(at.target_weights(longs, shorts, 0.5), equity, px)
    k = int(names_per_leg * missing_share)
    kept = set(longs[:k]) | set(shorts[:k])
    weights = at.cap_weights(at.target_weights(longs[k:], shorts[k:], 0.5), 0.03)        # normalised over what is left
    target = at.target_shares(weights, equity, px)
    after = dict(held)
    for p in at.plan_orders(target, {t: q for t, q in held.items() if t not in kept}, set(held) - kept, px):
        after[p.symbol] = after.get(p.symbol, 0.0) + (p.qty if p.side == "buy" else -p.qty)
    return sum(abs(q) * px[t] for t, q in after.items()) / equity


if __name__ == "__main__":
    for share in (0.0, 0.025, 0.25, 0.5, 0.8):
        print(f"{share:>5.1%} of the book missing from the size table -> gross exposure {gross_exposure(share):.0%} of equity (design: 100%)")
