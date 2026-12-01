"""
Opt-in offline trial: does the Kronos candlestick model's zero-shot 21-session forecast rank $1bn+ stocks?

Reports, per month end, the rank correlation (RankIC) between (a) the forecast return and (b) the spread across repeated forecasts, and what the
stocks then did over 21 sessions. It writes no feature and places no order; no pass rule is registered, so it cannot adopt anything.

Needs the model's own code and weights, which this project does not depend on or install: PyTorch and the `model` package from the Kronos
repository (github.com/shiyu-coder/Kronos) on PYTHONPATH. Without them it says so and stops.

Look-ahead: a pretrained model may have seen the prices it is asked to forecast. Month ends before EARLIEST_UNSEEN are refused unless
--allow-trained-period is given, and results from them say nothing about live skill. The model publisher's training cut-off was not verified
here; set --since to a date safely after it.

    python scripts/trial_kronos_features.py --since 2025-07-01 --names 200
"""
from __future__ import annotations

import argparse
import asyncio
import pathlib
import sys
from datetime import date, timedelta
from typing import Any, List, Optional, Tuple

import numpy as np

ROOT = pathlib.Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

MODEL_ID = "NeoQuasar/Kronos-small"
TOKENIZER_ID = "NeoQuasar/Kronos-Tokenizer-base"
EARLIEST_UNSEEN = date(2025, 7, 1)
LOOKBACK = 256
HORIZON = 21
MIN_NAMES = 30


def load_predictor() -> Optional[Any]:
    """The Kronos predictor, or None when its optional code is not installed."""
    try:
        from model import Kronos, KronosPredictor, KronosTokenizer        # from the Kronos repository; not a project dependency
    except ImportError:
        return None
    return KronosPredictor(Kronos.from_pretrained(MODEL_ID), KronosTokenizer.from_pretrained(TOKENIZER_ID), max_context=512)


def rank_ic(signal: np.ndarray, outcome: np.ndarray) -> Optional[float]:
    """Spearman correlation over the names that have both; None under MIN_NAMES of them or a constant column."""
    ok = np.isfinite(signal) & np.isfinite(outcome)
    if ok.sum() < MIN_NAMES:
        return None
    a, b = (np.argsort(np.argsort(x[ok])).astype(float) for x in (signal, outcome))
    return float(np.corrcoef(a, b)[0, 1]) if a.std() > 0 and b.std() > 0 else None


def forecast(predictor: Any, frame: Any, stamps: Any, future: Any, samples: int) -> Tuple[float, float]:
    """(mean forecast return over the horizon, its standard deviation across `samples` single-path forecasts)."""
    last = float(frame["close"].iloc[-1])
    paths = [float(predictor.predict(df=frame, x_timestamp=stamps, y_timestamp=future, pred_len=HORIZON, T=1.0, top_p=0.9,
                                     sample_count=1, verbose=False)["close"].iloc[-1]) / last - 1.0 for _ in range(samples)]
    return float(np.mean(paths)), float(np.std(paths, ddof=1)) if samples > 1 else float("nan")


async def run(since: date, names: int, samples: int) -> int:
    predictor = load_predictor()
    if predictor is None:
        print("Kronos is not installed (the `model` package from its repository, and PyTorch). Nothing was run.")
        return 2
    import pandas as pd

    from services.agents.price_features_job import load_universe, weekly_sessions
    from shared.db import get_timescale

    u = await load_universe(await get_timescale(), since)
    if u is None:
        print("No sessions to score.")
        return 1
    month_ends = [i for i in weekly_sessions(u.dates, since)
                  if i + HORIZON < len(u.dates) and u.dates[i].month != u.dates[min(i + 5, len(u.dates) - 1)].month]
    results: List[Tuple[date, Optional[float], Optional[float], int]] = []
    for i in month_ends:
        eligible = [j for j in np.flatnonzero(u.eligible[i]) if i + 1 >= LOOKBACK]
        eligible.sort(key=lambda j: -u.caps[i, j])
        mean, spread, outcome = [], [], []
        for j in eligible[:names]:
            window = slice(i - LOOKBACK + 1, i + 1)
            frame = pd.DataFrame({k: u.panels[k][window, j] for k in ("open", "high", "low", "close", "volume")})
            frame["amount"] = frame["close"] * frame["volume"]
            if frame.isna().any().any():
                continue
            stamps = pd.Series(pd.to_datetime(u.dates[window]))
            future = pd.Series(pd.bdate_range(u.dates[i] + timedelta(days=1), periods=HORIZON))
            got_mean, got_spread = await asyncio.to_thread(forecast, predictor, frame, stamps, future, samples)
            mean.append(got_mean)
            spread.append(got_spread)
            outcome.append(u.panels["close"][i + HORIZON, j] / u.panels["close"][i, j] - 1.0)
        row = (u.dates[i], rank_ic(np.array(mean), np.array(outcome)), rank_ic(np.array(spread), np.array(outcome)), len(mean))
        results.append(row)
        print(f"{row[0]}  names {row[3]:4d}  RankIC forecast {row[1]}  RankIC uncertainty {row[2]}", flush=True)
    for label, k in (("forecast", 1), ("uncertainty", 2)):
        got = [r[k] for r in results if r[k] is not None]
        if len(got) > 1:
            t = np.mean(got) / (np.std(got, ddof=1) / np.sqrt(len(got)))
            print(f"mean RankIC {label}: {np.mean(got):.4f} over {len(got)} months, t {t:.2f}")
        else:
            print(f"mean RankIC {label}: not enough months")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--since", type=date.fromisoformat, default=EARLIEST_UNSEEN)
    parser.add_argument("--names", type=int, default=200, help="largest companies per month end")
    parser.add_argument("--samples", type=int, default=5, help="forecast paths per stock; their spread is the uncertainty")
    parser.add_argument("--allow-trained-period", action="store_true")
    args = parser.parse_args()
    if args.since < EARLIEST_UNSEEN and not args.allow_trained_period:
        parser.error(f"--since before {EARLIEST_UNSEEN} may score prices the model was trained on; pass --allow-trained-period to do it anyway")
    return asyncio.run(run(args.since, args.names, args.samples))


if __name__ == "__main__":
    raise SystemExit(main())
