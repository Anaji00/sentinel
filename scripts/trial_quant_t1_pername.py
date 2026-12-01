"""T1 re-scored at PER-NAME quoted borrow fees (registered 22 Nov 2026, in reports/Upgrade pre-registrations - 12 Nov.md and in this docstring, before any
quote-based number exists; offline, record-only, no live change; shared/utils/b1_variants.py is NOT edited).

Why: the 19 Nov T1 used flat fees (5.3% a year as the stored cells, 2.0% as the quoted-file-supported level). The trader reads each name's own quote
(`borrow_rates.fee_rate`, percent a year, one snapshot a day since 9 Oct 2026). This re-scores S0 with each short charged its own quoted fee.

Fee per name (fixed now): the median `fee_rate` over every stored snapshot on or before the rebuild day of the book being checked (one value per name,
applied at every historical rebuild: quotes exist only since 9 Oct, so this is a persistence assumption, stated, not hidden; the point-in-time blocks
after 9 Oct are reported separately, descriptive only). Conversion as the trials: bps a block = percent a year x 100 / 12 (2.0% = 16.67). A name with no quote
is charged the registered fallback 2.0% a year, never zero, and the share of short positions that used it is reported.

Readiness (checked by `--export-fees`, refused otherwise): at least 95% of the short names of the rebuild book (the stored B1 book at the 30 Nov rebuild) have at
least one snapshot on or before that day. Otherwise the run says "not ready" and records nothing.

Fits: the five noise-floor fits (`base`, `seed8` to `seed11`, one process on one panel, trial_quant_scores.py) so the comparison is read against the five-fit mean
(single-fit sd 0.047). Statistic: per fit, per calendar (offsets 0,5,10,15,2,7,12,17), mean net Sharpe, simple returns, 10 bps a side, borrow charged per name.

Bar (T1, as registered 18 Nov, now at quoted fees): the five-fit mean net Sharpe is at least 0.30 AND every one of the eight calendars' five-fit mean is above 0.
"Within noise of the bar" is reported when the mean lies within 2 x 0.047 = 0.094 of 0.30: such a result is inconclusive about the bar either way, and is not
rounded to pass or fail. Adds one trial (37) to the deflated-Sharpe count.

    docker cp scripts/trial_quant_t1_pername.py sentinel-factor-model:/tmp/t1.py; docker exec -w /app -e PYTHONPATH=/app sentinel-factor-model python /tmp/t1.py --export-fees > fees.json   (read-only)
    python scripts/trial_quant_t1_pername.py --data /out --fees fees.json                                                                       (offline)
"""
import argparse
import json
import statistics
import sys
from datetime import date
from pathlib import Path
from typing import Dict, List, Mapping, Optional, Sequence, Set, Tuple

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

FALLBACK_PCT = 2.0
MIN_SHARE = 0.95
BAR_MEAN = 0.30
MEMBER_SD = 0.047
FITS = ["base", "seed8", "seed9", "seed10", "seed11"]
OFFSETS = (0, 5, 10, 15, 2, 7, 12, 17)


def fee_vector(tickers: Sequence[str], fees_pct: Mapping[str, Optional[float]]) -> Tuple[np.ndarray, int]:
    """Per-ticker borrow fee in bps a block from percent a year (x 100 / 12); a missing quote takes the 2.0% fallback and is counted."""
    out = np.empty(len(tickers))
    fell = 0
    quoted = {str(k).upper(): v for k, v in fees_pct.items()}
    for i, t in enumerate(tickers):
        v = quoted.get(str(t).upper())
        if v is None or not np.isfinite(v) or v < 0:
            v, fell = FALLBACK_PCT, fell + 1
        out[i] = float(v) * 100.0 / 12.0
    return out, fell


def coverage(shorts: Set[str], quoted: Set[str], min_share: float = MIN_SHARE) -> Dict[str, object]:
    """Whether enough of the rebuild book's shorts have a stored quote."""
    shorts = {str(s).upper() for s in shorts}
    have = shorts & {str(q).upper() for q in quoted}
    share = len(have) / len(shorts) if shorts else 0.0
    return {"ready": bool(shorts and share >= min_share), "share": share, "shorts": len(shorts), "missing": sorted(shorts - have)}


def verdict(per_fit: Mapping[str, Mapping[str, float]]) -> Dict[str, object]:
    """per_fit: {fit: {calendar: net Sharpe}}. Mean over fits then calendars, the per-calendar five-fit means, the registered bar and the noise band."""
    cals = sorted({c for v in per_fit.values() for c in v})
    cal_mean = {c: float(statistics.fmean(v[c] for v in per_fit.values() if c in v)) for c in cals}
    mean = float(statistics.fmean(cal_mean.values())) if cal_mean else float("nan")
    positive = bool(cal_mean) and all(v > 0 for v in cal_mean.values())
    return {"mean": mean, "per_calendar_mean": cal_mean, "all_calendars_positive": positive, "met": bool(mean >= BAR_MEAN and positive),
            "within_noise_of_bar": bool(abs(mean - BAR_MEAN) <= 2 * MEMBER_SD)}


async def export_fees() -> None:
    from shared.db import get_redis, get_timescale
    from shared.utils.signal_store import AUTO_TRADE_BOOK_KEY

    db, redis = await get_timescale(), await get_redis()
    raw = await getattr(redis, "raw", redis).get(AUTO_TRADE_BOOK_KEY)
    book = json.loads(raw.decode() if isinstance(raw, bytes) else raw) if raw else {}
    rebuilt = book.get("rebalanced_on")
    rebuilt_day = date.fromisoformat(str(rebuilt)[:10]) if rebuilt else None
    rows = await db.query("SELECT ticker, fee_rate, day FROM borrow_rates WHERE fee_rate IS NOT NULL AND day <= $1::date", rebuilt_day) if rebuilt_day else []
    by: Dict[str, List[float]] = {}
    for r in rows:
        by.setdefault(r["ticker"], []).append(float(r["fee_rate"]))
    shorts = {str(s).upper() for s in book.get("short") or []}
    cov = coverage(shorts, set(by))
    out = {"rebalanced_on": rebuilt, "coverage": cov, "snapshots": len({r["day"] for r in rows}), "fees": {t: float(statistics.median(v)) for t, v in by.items()} if cov["ready"] else {}}
    print(json.dumps(out, default=str))


def run(data: Path, fees_path: Path) -> None:
    import pickle

    from scripts import trial_quant_common as qc
    from shared.utils import book_strategies as bs

    doc = json.loads(fees_path.read_text())
    if not doc.get("coverage", {}).get("ready"):
        print(json.dumps({"ready": False, "why": "quotes do not cover the rebuild book's shorts", "coverage": doc.get("coverage")}))
        return
    inp = qc.Inputs.load(data / "inputs.npz")
    vec, fell = fee_vector(inp.tickers, doc["fees"])
    mk = qc.Market(inp)
    per_fit: Dict[str, Dict[str, float]] = {}
    for n in FITS:
        with open(data / f"scores_{n}.pkl", "rb") as fh:
            scores = pickle.load(fh)
        cell = qc.run_cell(n, bs.S0, mk.provider(scores), inp, max(min(scores), 575), offsets=OFFSETS, name_fee_bps=vec)
        per_fit[n] = {str(o): bs.sharpe(cell.results[o].block_returns) for o in cell.offsets}
    out = {"ready": True, "verdict": verdict(per_fit), "per_fit": per_fit, "names_quoted": int(len(inp.tickers) - fell), "names_fallback": fell,
           "rebalanced_on": doc.get("rebalanced_on"), "snapshots": doc.get("snapshots"), "trial_count_after": 37}
    (data / "t1_pername.json").write_text(json.dumps(out, indent=1, default=float))
    print(json.dumps(out, indent=1, default=float))


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--export-fees", action="store_true")
    ap.add_argument("--data", default="/out")
    ap.add_argument("--fees", default="")
    args = ap.parse_args()
    if args.export_fees:
        import asyncio
        asyncio.run(export_fees())
    else:
        run(Path(args.data), Path(args.fees))
