"""Does the stock model's record change when its $3 floor reads the price of the day? A refit on a copy, registered before the run in
"reports/Price pattern base rates pre-registration - 26 Dec.md". Nothing is written: the database is opened read-only, Redis is only asked
for the asset list, and the live model's tables, keys and files are not touched. In a container of its own, never beside the nightly run
(22:00 to 02:30 UTC), from the repository folder:

    docker compose --profile agents run --rm --no-deps -T --name sentinel-floor-refit -v ./scripts:/app/scripts:ro -e PYTHONPATH=/app \\
        factor-model python - < study_model_floor_refit.py > floor_refit.json

`daily_bars` closes are adjusted for later splits, so `factor_model.tradable` lets a $0.50 stock that later did a 1-for-100 reverse split in at
$50. Both versions are fitted on the same panel and features; only the names eligible on each day differ. Placebos drop the same number of
stock-days from random other names, to show how far a refit moves by chance.
"""
from __future__ import annotations

import asyncio
import contextlib
import gc
import hashlib
import json
import os
import resource
import sys
import time
from datetime import date
from typing import Any, Dict, List, Optional, Sequence, Tuple

import numpy as np

from shared.utils import factor_model as fm

OFFSETS = (0, 5, 10, 15, 2, 7, 12, 17)          # the calendars every monthly trial is judged on
PLACEBOS = 5
MIN_PLACEBOS = 3
LAST_START_SEC = 9000        # no further placebo is begun after this; one walk of the ranker takes about half an hour on two cores
MATERIAL_SHARPE = 0.05
DRAWS = 2000
SPLITS_URL = "https://data.alpaca.markets/v1/corporate-actions"


def raw_factors(dates: Sequence[date], tickers: Sequence[str], splits: Dict[str, List[Tuple[date, float]]]) -> np.ndarray:
    """[T, N]: what to multiply a split-adjusted price by to get the price of that day."""
    out = np.ones((len(dates), len(tickers)), dtype=np.float32)
    days = np.array(dates, dtype="datetime64[D]")
    for j, t in enumerate(tickers):
        for ex, ratio in splits.get(t, ()):
            out[days < np.datetime64(ex), j] *= ratio
    return out


def own_price_mask(panel: fm.Panel, factor: np.ndarray) -> np.ndarray:
    """`factor_model.tradable` with the price of the day under the floor. Volume is put back in the shares of the day too, so the dollar volume
    that ranks the names is the same as today."""
    extra = {k: panel.extra[k] for k in ("not_a_stock",) if k in panel.extra}
    return fm.tradable(fm.Panel(panel.dates, panel.tickers, panel.close * factor, panel.high, panel.volume / factor, extra))


def placebo_mask(live: np.ndarray, own: np.ndarray, rng: np.random.Generator) -> np.ndarray:
    """Today's names less as many stock-days as the correction drops: each dropped stretch is taken from a random other name on the same days."""
    out = live.copy()
    dropped = live & ~own
    for j in np.flatnonzero(dropped.any(axis=0)):
        rows = np.flatnonzero(dropped[:, j])
        held = out[rows].mean(axis=0)
        held[j] = 0.0
        other = rng.choice(np.flatnonzero(held >= min(0.9, float(held.max()))))
        out[rows, other] = False
    return out


def verdict(diffs: Dict[int, float], placebos: Sequence[float], gate_changed: bool) -> Dict[str, Any]:
    """The registered rule on the differences (corrected less today's) in net Sharpe per calendar."""
    x = np.array([v for v in diffs.values() if np.isfinite(v)])
    if len(x) < 6 or len(placebos) < MIN_PLACEBOS:
        return {"material": None, "why": "too few calendars or placebos"}
    mean = float(x.mean())
    same = int((np.sign(x) == np.sign(mean)).sum())
    beyond = abs(mean) > max(abs(p) for p in placebos)
    return {"mean_change": round(mean, 3), "calendars_same_sign": f"{same} of {len(x)}", "beyond_every_placebo": beyond, "gate_changed": gate_changed,
            "material": bool(gate_changed or (abs(mean) >= MATERIAL_SHARPE and same >= 6 and beyond))}


@contextlib.contextmanager
def reused_fits():
    """Within it, a model asked to learn exactly the same rows a second time takes the first fit. The live calendar and the every-session walk train on the
    same rows, and each fit of the ranker is most of the cost."""
    kept: Dict[tuple, Any] = {}
    plain = fm._fit

    def fit(name: str, est: Any, X: np.ndarray, y: np.ndarray, d: np.ndarray) -> None:
        h = hashlib.blake2b(digest_size=16)
        for a in (X, y, d):
            h.update(np.ascontiguousarray(a).tobytes())
        key = (name, X.shape, h.digest())
        if key in kept:
            est.__dict__.update(kept[key].__dict__)
            return
        plain(name, est, X, y, d)
        kept[key] = est
    fm._fit = fit
    try:
        yield kept
    finally:
        fm._fit = plain


def study(panel: fm.Panel, masks: Dict[str, np.ndarray], candidates: Sequence[str], chosen: str, note=lambda s: None, draws: int = DRAWS,
          last_start: float = LAST_START_SEC) -> Dict[str, Any]:
    """Fit and judge every version. `panel` is already cut to the names either version can use."""
    from scripts.run_feature_trials import paired_calendars
    feats = fm.features(panel)
    note("features built")
    live_calendar: Dict[str, Dict[str, Any]] = {}
    every_day = fm.HorizonSpec("monthly_daily", 21, 1, 21, 21, 12)
    tables: Dict[str, Dict[int, tuple]] = {}
    began = time.monotonic()
    for version, mask in masks.items():
        if version.startswith("placebo") and time.monotonic() - began > last_start:
            note(f"no time left for {version}")
            continue
        panel.extra["_tradable"] = mask
        with reused_fits():
            preds: list = []
            fm.walk_forward(panel, chosen, spec=every_day, feats=feats, collect_preds=preds)
            tables[version] = {i: (c, p) for i, c, p, _ in preds}
            note(f"all sessions, {version}")
            if version.startswith("placebo"):
                continue
            for name in candidates:
                r = fm.walk_forward(panel, name, spec=fm.HORIZON_SPECS["monthly"], feats=feats)
                live_calendar.setdefault(name, {})[version] = {
                    "mean_ic": r.mean_ic, "ic_t": r.ic_t, "net_sharpe": r.net_sharpe, "ls_net_bps": r.ls_net_bps, "periods": r.periods,
                    "passes_first_gates": r.validated, "reasons": r.reasons, **{k: v for k, v in r.exposures.items() if k.startswith("b1_book")}}
                note(f"live calendar, {version}, {name}")
    del feats
    gc.collect()
    with np.errstate(all="ignore"):
        ret = np.vstack([np.full((1, panel.close.shape[1]), np.nan), panel.close[1:] / panel.close[:-1] - 1.0]).astype(np.float64)
    spy = ret[:, panel.tickers.index("SPY")].copy()
    borrowable = np.asarray(panel.extra["borrowable"], dtype=bool)

    def against_today(version: str) -> Dict[str, Any]:
        with contextlib.redirect_stdout(sys.stderr):
            return paired_calendars(tables[version], tables["today"], max(min(tables[version]), min(tables["today"])), borrowable, ret, spy, OFFSETS,
                                    len(panel.dates), draws)
    own = against_today("own price")
    # `paired_diffs` is variant less full; here "full" is the corrected version, so the sign is turned.
    change = {o: round(v["full"] - v["variant"], 4) for o, v in own["per_calendar"].items()}
    chance = []
    for version in tables:
        if version.startswith("placebo"):
            per = against_today(version)["per_calendar"].values()
            chance.append(round(float(np.mean([v["full"] - v["variant"] for v in per])), 4))
    gates = live_calendar[chosen]
    return {"live_calendar": live_calendar, "chosen": chosen, "net_sharpe_per_calendar": {o: {"own price": v["full"], "today": v["variant"]} for o, v in own["per_calendar"].items()},
            "change": change, "placebo_changes": chance, "bootstrap_own_beats_today": own.get("bootstrap_full_beats_variant"),
            "verdict": verdict(change, chance, gates["today"]["passes_first_gates"] != gates["own price"]["passes_first_gates"])}


class _ReadOnly:
    """The two reads the panel needs, each in a read-only transaction. It has no way to write."""

    def __init__(self, pool: Any):
        self._pool = pool

    async def query(self, sql: str, *args: Any) -> List[Any]:
        async with self._pool.acquire() as conn:
            async with conn.transaction(readonly=True):
                return await conn.fetch(sql, *args, timeout=600)


class _AssetListOnly:
    def __init__(self, raw: Any):
        self._raw = raw

    async def get(self, key: str) -> Any:
        return await self._raw.get(key)


async def read_splits(start: date, end: date) -> Dict[str, List[Tuple[date, float]]]:
    """{ticker: [(ex-date, new shares per old share)]} from the vendor whose bars these are."""
    import aiohttp
    key = os.getenv("ALPACA_API_KEY") or os.getenv("APCA_API_KEY_ID")
    secret = os.getenv("ALPACA_SECRET_KEY") or os.getenv("ALPACA_API_SECRET") or os.getenv("APCA_API_SECRET_KEY")
    if not key or not secret:
        raise SystemExit("no key for the split list: the price of the day cannot be rebuilt")
    found: Dict[str, Dict[date, float]] = {}
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=60)) as http:
        for year in range(start.year, end.year + 1):
            params: Dict[str, Any] = {"types": "forward_split,reverse_split", "start": f"{year}-01-01", "end": str(min(end, date(year, 12, 31))), "limit": 1000}
            while True:
                async with http.get(SPLITS_URL, params=params, headers={"APCA-API-KEY-ID": key, "APCA-API-SECRET-KEY": secret}) as resp:
                    if resp.status != 200:
                        raise SystemExit(f"split list refused: HTTP {resp.status}")
                    body = await resp.json()
                for rows in (body.get("corporate_actions") or {}).values():
                    for a in rows or []:
                        if a.get("new_rate") and a.get("old_rate") and a.get("ex_date"):
                            for sym in {a.get("symbol"), a.get("old_symbol"), a.get("new_symbol")} - {None, ""}:
                                found.setdefault(str(sym).upper(), {})[date.fromisoformat(a["ex_date"][:10])] = float(a["new_rate"]) / float(a["old_rate"])
                if not body.get("next_page_token"):
                    break
                params["page_token"] = body["next_page_token"]
                await asyncio.sleep(0.4)
    return {t: sorted(x.items()) for t, x in found.items()}


async def main() -> None:
    from services.agents.factor_engine import CANDIDATES, FactorEngine
    from shared.db import get_redis, get_timescale

    began = time.monotonic()

    def note(what: str) -> None:
        print(f"{time.monotonic() - began:.0f}s, peak {resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1e6:.1f} GB: {what}", file=sys.stderr, flush=True)

    db = await get_timescale()
    redis = await get_redis()
    reader = _ReadOnly(db._pool)
    last = await reader.query("SELECT report FROM factor_model_runs ORDER BY run_at DESC LIMIT 1")
    report = last[0]["report"] if last else {}
    report = json.loads(report) if isinstance(report, str) else report
    chosen: Optional[str] = ((report.get("horizons") or {}).get("monthly") or {}).get("chosen")
    if chosen not in CANDIDATES or chosen == "momentum":
        raise SystemExit(f"the live monthly model is {chosen}: nothing to refit")
    panel = await FactorEngine(reader, _AssetListOnly(getattr(redis, "raw", redis)))._panel()
    if panel is None or panel.extra.get("borrowable") is None:
        raise SystemExit("no panel or no asset list")
    note(f"panel {panel.close.shape}")
    splits = await read_splits(panel.dates[0], panel.dates[-1])
    if len(splits) < 1000:
        raise SystemExit(f"only {len(splits)} tickers in the split list")
    live = fm.tradable(panel)
    own = own_price_mask(panel, raw_factors(panel.dates, panel.tickers, splits))
    # Cut as the live run cuts, to the names either version can use, so both read the same features.
    panel.extra["_tradable"] = live | own
    keep = np.flatnonzero((live | own).any(axis=0) | (np.array(panel.tickers) == "SPY"))
    cut = fm.tradable_subset(panel)
    live, own = live[:, keep], own[:, keep]
    del panel
    gc.collect()
    masks = {"today": live, "own price": own}
    for k in range(PLACEBOS):
        masks[f"placebo {k + 1}"] = placebo_mask(live, own, np.random.default_rng(100 + k))
    note(f"cut to {cut.close.shape}")
    out = await asyncio.to_thread(study, cut, masks, CANDIDATES, chosen, note)
    print(json.dumps({"first_day": str(cut.dates[0]), "last_day": str(cut.dates[-1]), "names": len(cut.tickers), "only_today": int((live & ~own).sum()),
                      "only_own_price": int((own & ~live).sum()), "stock_days": int(live.sum()), "seconds": round(time.monotonic() - began), **out}, default=str))
    await db.close()


if __name__ == "__main__":
    asyncio.run(main())
