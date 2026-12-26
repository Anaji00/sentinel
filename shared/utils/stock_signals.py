"""Pure Stock-Domain signal & risk analytics. No I/O.

Built from data Sentinel already collects (`finra_short_volume`, `short_interest`,
`borrow_rates`, `fails_to_deliver`, Nasdaq Reg SHO, Form 4 `insider_transactions`):
  1. `compute_squeeze_stress_score`: Short-squeeze & hard-to-borrow stress monitor (0-100)
     designed to protect short books from borrow-fee spikes and Reg SHO squeezes.
  2. `detect_insider_clusters`: Filters out 10b5-1 routine plans and detects multi-insider
     open-market C-suite/director cluster buys or sells within a rolling window.
"""
from __future__ import annotations

import math
from collections import defaultdict
from datetime import datetime
from typing import Any, Dict, List, Mapping, Optional, Sequence


def _finite(val: Any, default: float = 0.0) -> float:
    if val is None or isinstance(val, bool):
        return default
    try:
        f = float(val)
    except (TypeError, ValueError):
        return default
    return f if math.isfinite(f) else default


# What the skew reader can say, in the groups the rules below ask about. A rule that spells a name nothing produces never fires and never errors.
PANIC_SKEW = ("event_panic_hedging",)
PUT_SKEW = ("event_panic_hedging", "steep_downside_skew")
CALL_SKEW = ("upside_call_chase",)
CROWDED_EXIT_PERCENTILE = 0.80          # the most crowded fifth, as the published sorts cut it


def compute_squeeze_stress_score(
    ticker: str,
    *,
    days_to_cover: Optional[float] = None,
    short_pct_float: Optional[float] = None,
    borrow_fee_pct: Optional[float] = None,
    finra_short_vol_ratio: Optional[float] = None,
    ftd_pct_float: Optional[float] = None,
    on_reg_sho: bool = False,
) -> Dict[str, Any]:
    """Compute a deterministic 0-100 Short-Squeeze & Hard-to-Borrow Risk Score."""
    sym = str(ticker or "").strip().upper()
    dtc = max(0.0, _finite(days_to_cover, 0.0))
    si_pct = max(0.0, _finite(short_pct_float, 0.0))
    fee = max(0.0, _finite(borrow_fee_pct, 0.0))
    sv_ratio = max(0.0, min(1.0, _finite(finra_short_vol_ratio, 0.0)))
    ftd = max(0.0, _finite(ftd_pct_float, 0.0))

    # Component scores (bounded)
    c_dtc = min(25.0, dtc * 2.5)                          # >=10 DTC -> 25
    c_si = min(25.0, si_pct * 1.0)                        # >=25% SI of float -> 25
    c_fee = min(25.0, math.log1p(fee) * 6.5)              # ~45% borrow fee -> ~25
    c_sv = min(10.0, max(0.0, (sv_ratio - 0.45) * 40.0))  # >70% daily short vol -> 10
    c_ftd = min(15.0, ftd * 15.0)                         # >=1% float FTD -> 15
    c_sho = 15.0 if on_reg_sho else 0.0

    score = round(min(100.0, c_dtc + c_si + c_fee + c_sv + c_ftd + c_sho), 1)
    regime = (
        "extreme_squeeze_risk" if score >= 75.0 else
        "hard_to_borrow" if score >= 50.0 else
        "elevated" if score >= 25.0 else
        "normal"
    )
    drivers: List[str] = []
    if on_reg_sho:
        drivers.append("Listed on Nasdaq Reg SHO threshold list")
    if fee >= 10.0:
        drivers.append(f"Elevated IBKR borrow fee ({fee:.1f}%)")
    if dtc >= 5.0:
        drivers.append(f"High days-to-cover ({dtc:.1f}d)")
    if si_pct >= 15.0:
        drivers.append(f"Heavy short interest ({si_pct:.1f}% of float)")
    if ftd >= 0.25:
        drivers.append(f"Elevated SEC fails-to-deliver ({ftd:.2f}% of float)")

    return {
        "ticker": sym,
        "squeeze_score": score,
        "regime": regime,
        "short_veto_recommended": score >= 75.0 or (on_reg_sho and fee >= 20.0),
        # A score of 0 with nothing measured is not "few shorts".
        "has_data": on_reg_sho or any(math.isfinite(_finite(v, float("nan"))) for v in (days_to_cover, short_pct_float, borrow_fee_pct)),
        "drivers": drivers,
    }


def detect_insider_clusters(
    transactions: Sequence[Mapping[str, Any]] = (),
    *,
    window_days: int = 15,
    min_insiders: int = 3,
    min_total_usd: float = 250_000.0,
) -> List[Dict[str, Any]]:
    """Detect opportunistic open-market C-suite/director cluster buys or sells (excluding 10b5-1 plans)."""
    grouped: Dict[tuple[str, str], List[Dict[str, Any]]] = defaultdict(list)
    for tx in transactions or ():
        if not isinstance(tx, Mapping):
            continue
        if tx.get("is_10b5_1") or tx.get("is_routine"):
            continue
        tkr = str(tx.get("ticker") or "").strip().upper()
        side = str(tx.get("side") or tx.get("transaction_type") or "").strip().lower()
        if side in ("p", "purchase", "buy"):
            side = "buy"
        elif side in ("s", "sale", "sell"):
            side = "sell"
        else:
            continue
        insider = str(tx.get("insider_name") or tx.get("reporting_owner") or "").strip()
        day_s = str(tx.get("trade_date") or tx.get("filed_at") or "")[:10]
        val = max(0.0, _finite(tx.get("value_usd") or tx.get("notional_usd"), 0.0))
        if not tkr or not insider or len(day_s) != 10 or val <= 0:
            continue
        try:
            d = datetime.fromisoformat(day_s).date()
        except ValueError:
            continue
        grouped[(tkr, side)].append({"date": d, "day": day_s, "insider": insider, "value_usd": val})

    clusters: List[Dict[str, Any]] = []
    for (tkr, side), rows in grouped.items():
        rows.sort(key=lambda r: r["date"])
        # Sliding window to find peak distinct-insider cluster
        best: Optional[Dict[str, Any]] = None
        for i, anchor in enumerate(rows):
            win = [r for r in rows[i:] if (r["date"] - anchor["date"]).days <= window_days]
            insiders = sorted({r["insider"] for r in win})
            total_usd = sum(r["value_usd"] for r in win)
            if len(insiders) >= min_insiders and total_usd >= min_total_usd:
                cand = {
                    "ticker": tkr,
                    "side": side,
                    "distinct_insiders": len(insiders),
                    "insiders": insiders[:10],
                    "total_value_usd": round(total_usd, 2),
                    "window_start": win[0]["day"],
                    "window_end": win[-1]["day"],
                }
                if best is None or (cand["distinct_insiders"], cand["total_value_usd"]) > (best["distinct_insiders"], best["total_value_usd"]):
                    best = cand
        if best is not None:
            clusters.append(best)

    clusters.sort(key=lambda c: (-c["distinct_insiders"], -c["total_value_usd"]))
    return clusters


def compute_options_skew_regime(
    ticker: str,
    *,
    put_25d_iv: Optional[float] = None,
    call_25d_iv: Optional[float] = None,
    front_atm_iv: Optional[float] = None,
    back_atm_iv: Optional[float] = None,
    spans_earnings: bool = False,
) -> Dict[str, Any]:
    """Detect stealth downside hedging via 25-delta put/call skew and IV term-structure inversion.

    `spans_earnings`: the short options run past the next earnings report. They then cost more than long ones in calm and panic alike, so the
    inversion is reported and not read as either."""
    sym = str(ticker or "").strip().upper()

    def _norm_iv(v: Optional[float]) -> Optional[float]:
        if v is None or isinstance(v, bool):
            return None
        f = _finite(v, -1.0)
        if f <= 0.0:
            return None
        return round(f * 100.0 if f <= 3.0 else f, 2)

    p25 = _norm_iv(put_25d_iv)
    c25 = _norm_iv(call_25d_iv)
    f_iv = _norm_iv(front_atm_iv)
    b_iv = _norm_iv(back_atm_iv)

    skew_pts = round(p25 - c25, 2) if (p25 is not None and c25 is not None) else None
    term_spread = round(f_iv - b_iv, 2) if (f_iv is not None and b_iv is not None) else None
    inverted = term_spread is not None and term_spread >= 4.0
    nervous = inverted and not spans_earnings
    steep_put_skew = skew_pts is not None and skew_pts >= 8.0

    regime = (
        "event_panic_hedging" if (nervous and steep_put_skew) else
        "term_inverted" if nervous else
        "steep_downside_skew" if steep_put_skew else
        "upside_call_chase" if (skew_pts is not None and skew_pts <= -5.0) else
        "normal"
    )
    return {
        "ticker": sym,
        "skew_25d_pts": skew_pts,
        "term_spread_pts": term_spread,
        "term_inverted": inverted,
        "steep_put_skew": steep_put_skew,
        "regime": regime,
    }


def summarize_13f_crowding(
    ticker: str,
    *,
    latest: Optional[Mapping[str, Any]] = None,
    previous: Optional[Mapping[str, Any]] = None,
    days_to_exit: Optional[float] = None,
    exit_percentile: Optional[float] = None,
    top_holders: Sequence[Mapping[str, Any]] = (),
) -> Dict[str, Any]:
    """What the quarter's 13F filings say about who holds a stock. `latest` and `previous` are rows of inst_holdings_13f.

    `days_to_exit` is all 13F shares over average daily volume, and `exit_percentile` (0 to 1) its rank among the companies measured that day.
    Crowded stocks have earned more on average and fallen harder in stress (Brown, Howard & Lundblad 2022), so this is a risk warning and never
    a vote on direction. Anything not known is None."""
    now = latest if isinstance(latest, Mapping) else {}
    before = previous if isinstance(previous, Mapping) else {}

    def _breadth(row: Mapping[str, Any]) -> Optional[float]:
        holders, filers = _finite(row.get("holders"), 0.0), _finite(row.get("filers"), 0.0)
        return holders / filers if holders > 0 and filers > 0 else None

    held, held_before = _breadth(now), _breadth(before)
    # The share of filers holding it, not the count: more institutions file every year.
    change = round((held / held_before - 1.0) * 100.0, 1) if held is not None and held_before else None
    top5, hhi = _finite(now.get("top5_share"), float("nan")), _finite(now.get("hhi"), float("nan"))
    days, pct = _finite(days_to_exit, float("nan")), _finite(exit_percentile, float("nan"))
    known = math.isfinite(days) and math.isfinite(pct)
    return {
        "ticker": str(ticker or "").strip().upper(),
        "regime": "unknown" if not known else "crowded_exit_risk" if pct >= CROWDED_EXIT_PERCENTILE else "normal",
        "days_to_exit": round(days, 1) if known else None,
        "exit_percentile": round(pct, 3) if known else None,
        "filer_count": int(_finite(now.get("holders"), 0.0)),
        "holder_change_pct": change,
        "top5_share_pct": round(top5 * 100.0, 1) if math.isfinite(top5) else None,
        "hhi": round(hhi, 1) if math.isfinite(hhi) else None,
        "top_holders": [{"name": str(h.get("name") or ""), "share_pct": round(_finite(h.get("share"), 0.0) * 100.0, 1)}
                        for h in top_holders or () if isinstance(h, Mapping) and h.get("name")],
        "period": str(now.get("period")) if now.get("period") else None,
        "public_day": str(now.get("public_day")) if now.get("public_day") else None,
    }


def compute_pead_revision_score(
    ticker: str,
    *,
    eps_revisions_pct: Sequence[float] = (),
    post_earnings_1d_pct: Optional[float] = None,
    post_earnings_5d_pct: Optional[float] = None,
    news_tone: Optional[float] = None,
    implied_move_pct: Optional[float] = None,
) -> Dict[str, Any]:
    """Separate sustained Post-Earnings Drift (PEAD) guidance inflections from beat-and-fade traps."""
    sym = str(ticker or "").strip().upper()
    clean_revs = [_finite(r, 0.0) for r in (eps_revisions_pct or ()) if r is not None and math.isfinite(_finite(r, float("nan")))]
    mean_rev = round(sum(clean_revs) / len(clean_revs), 2) if clean_revs else 0.0
    m1 = _finite(post_earnings_1d_pct, 0.0) if post_earnings_1d_pct is not None else None
    m5 = _finite(post_earnings_5d_pct, 0.0) if post_earnings_5d_pct is not None else None
    tone = max(-1.0, min(1.0, _finite(news_tone, 0.0))) if news_tone is not None else 0.0
    imp = max(0.0, _finite(implied_move_pct, 0.0)) if implied_move_pct is not None else None

    score = 50.0 + max(-25.0, min(25.0, mean_rev * 2.5)) + tone * 15.0
    if m1 is not None and m5 is not None:
        if m1 > 0 and m5 >= m1:
            score += 10.0
        elif m1 > 2.0 and m5 < 0:
            score -= 15.0
    score = round(max(0.0, min(100.0, score)), 1)

    regime = (
        "bullish_pead_inflection" if (mean_rev >= 3.0 and tone >= 0.15 and (m1 is None or m1 > 0)) else
        "beat_and_fade_trap" if (m1 is not None and m5 is not None and m1 >= 3.0 and m5 <= 0.0) else
        "bearish_revision_drift" if (mean_rev <= -3.0 and tone <= -0.15) else
        "neutral"
    )
    move_vs_implied = round(abs(m1) / imp, 2) if (m1 is not None and imp and imp > 0) else None
    return {
        "ticker": sym,
        "pead_score": score,
        "mean_eps_revision_pct": mean_rev,
        "news_tone": round(tone, 3),
        "realized_vs_implied_move": move_vs_implied,
        "regime": regime,
    }


def compute_revenue_at_risk(
    ticker: str,
    *,
    customer_links: Sequence[Mapping[str, Any]] = (),
    assets: Sequence[Mapping[str, Any]] = (),
    country_risk: Optional[Any] = None,
    portwatch: Optional[Any] = None,
    stressed_straits: Optional[Sequence[str]] = None,
) -> Dict[str, Any]:
    """Estimate explicit % Revenue-at-Risk from 10-K customer concentration, physical assets, and stressed regions.

    `stressed_straits`: the straits the page's disruption score counts for this company, so the two figures never disagree. Without it, every strait
    away from its own last 30 days."""
    sym = str(ticker or "").strip().upper()
    risk_items = (
        country_risk.get("items") if isinstance(country_risk, Mapping)
        else (country_risk if isinstance(country_risk, Sequence) and not isinstance(country_risk, (str, bytes)) else [])
    ) or []
    stressed_isos = {
        str(r.get("key") or r.get("iso3") or "").strip().upper(): _finite(r.get("composite_score"), 0.0)
        for r in risk_items
        if isinstance(r, Mapping) and str(r.get("tier") or r.get("level") or "").upper() in ("ELEVATED", "CRITICAL")
    }
    chokepoints = (
        portwatch.get("chokepoints") if isinstance(portwatch, Mapping)
        else (portwatch if isinstance(portwatch, Sequence) and not isinstance(portwatch, (str, bytes)) else [])
    ) or []
    stressed_chokepoints = [
        str(c.get("chokepoint") or "") for c in chokepoints
        if isinstance(c, Mapping) and str(c.get("direction") or "normal") != "normal"
    ] if stressed_straits is None else list(stressed_straits)

    customer_concentration_pct = 0.0
    major_customers: List[Dict[str, Any]] = []
    for cu in customer_links or ():
        if not isinstance(cu, Mapping):
            continue
        pct = max(0.0, min(100.0, _finite(cu.get("pct") or cu.get("revenue_pct"), 0.0)))
        cname = str(cu.get("customer_ticker") or cu.get("customer") or "").strip()
        if cname and pct > 0:
            customer_concentration_pct += pct
            major_customers.append({"customer": cname, "pct": round(pct, 1)})
    customer_concentration_pct = round(min(100.0, customer_concentration_pct), 1)

    geo_asset_risk_pct = 0.0
    stressed_assets: List[Dict[str, Any]] = []
    for a in assets or ():
        if not isinstance(a, Mapping):
            continue
        iso = str(a.get("iso3") or "").strip().upper()
        share = max(0.0, min(100.0, _finite(a.get("global_capacity_share_pct"), 0.0)))
        if iso in stressed_isos:
            geo_asset_risk_pct += max(5.0, share)
            stressed_assets.append({"asset": str(a.get("name") or a.get("asset_id") or ""), "iso3": iso, "risk_score": stressed_isos[iso]})
    geo_asset_risk_pct = round(min(100.0, geo_asset_risk_pct), 1)

    chokepoint_surcharge = min(15.0, len(stressed_chokepoints) * 5.0) if (stressed_assets or customer_concentration_pct > 0) else 0.0
    total_rar_pct = round(min(100.0, geo_asset_risk_pct + customer_concentration_pct * 0.35 + chokepoint_surcharge), 1)

    return {
        "ticker": sym,
        "revenue_at_risk_pct": total_rar_pct,
        "customer_concentration_pct": customer_concentration_pct,
        "geo_asset_risk_pct": geo_asset_risk_pct,
        "stressed_assets": stressed_assets[:10],
        "major_customers": major_customers[:10],
        "stressed_chokepoints": stressed_chokepoints[:5],
    }


def compute_earnings_vol_crush(
    ticker: str,
    *,
    quarters: Sequence[Mapping[str, Any]] = (),
) -> Dict[str, Any]:
    """Compare historical ATM straddle implied move vs. realized 1d post-earnings move (last 8 quarters)."""
    sym = str(ticker or "").strip().upper()
    ratios: List[float] = []
    overpriced_q = 0
    underpriced_q = 0
    for q in list(quarters or ())[:8]:
        if not isinstance(q, Mapping):
            continue
        imp = _finite(q.get("implied_move_pct"), -1.0)
        # The absolute value of a -1 stand-in read a missing move as a 1% one.
        real = abs(_finite(q.get("realized_1d_pct"), float("nan")))
        if imp <= 0.0 or not math.isfinite(real):
            continue
        ratio = real / imp
        ratios.append(ratio)
        if ratio < 0.80:
            overpriced_q += 1
        elif ratio > 1.20:
            underpriced_q += 1

    if not ratios:
        return {
            "ticker": sym,
            "quarters_analyzed": 0,
            "avg_realized_to_implied": None,
            "overpriced_quarters": 0,
            "underpriced_quarters": 0,
            "regime": "insufficient_history",
        }
    avg_ratio = round(sum(ratios) / len(ratios), 3)
    regime = (
        "systematic_overpricing" if avg_ratio < 0.80 else
        "underpriced_jumps" if avg_ratio > 1.20 else
        "fair"
    )
    return {
        "ticker": sym,
        "quarters_analyzed": len(ratios),
        "avg_realized_to_implied": avg_ratio,
        "overpriced_quarters": overpriced_q,
        "underpriced_quarters": underpriced_q,
        "regime": regime,
    }


def compute_factor_pnl_attribution(
    book_returns: Sequence[float] = (),
    spy_returns: Sequence[float] = (),
    *,
    momentum_returns: Sequence[float] = (),
    size_returns: Sequence[float] = (),
    avg_short_borrow_bps_ann: float = 0.0,
) -> Dict[str, Any]:
    """Decompose book return series into Market Beta, Momentum, Size, Borrow Carry, and Idiosyncratic Alpha."""
    pairs = [
        (_finite(b, float("nan")), _finite(s, float("nan")))
        for b, s in zip(book_returns or (), spy_returns or ())
    ]
    pairs = [(b, s) for b, s in pairs if math.isfinite(b) and math.isfinite(s)]
    n = len(pairs)
    if n < 3:
        return {
            "sessions": n,
            "total_return_pct": 0.0,
            "market_beta": 0.0,
            "market_contrib_pct": 0.0,
            "momentum_contrib_pct": 0.0,
            "size_contrib_pct": 0.0,
            "borrow_carry_pct": 0.0,
            "idiosyncratic_alpha_pct": 0.0,
        }

    bs = [p[0] for p in pairs]
    ss_r = [p[1] for p in pairs]
    mb, ms = sum(bs) / n, sum(ss_r) / n
    var_s = sum((x - ms) ** 2 for x in ss_r)
    cov_bs = sum((b - mb) * (s - ms) for b, s in pairs)
    beta = (cov_bs / var_s) if var_s > 1e-12 else 0.0

    total_ret = sum(bs)
    mkt_contrib = beta * sum(ss_r)

    def _factor_contrib(factor_seq: Sequence[float]) -> float:
        f_clean = [_finite(x, float("nan")) for x in list(factor_seq or ())[:n]]
        if len(f_clean) != n or not all(math.isfinite(x) for x in f_clean):
            return 0.0
        mf = sum(f_clean) / n
        vf = sum((x - mf) ** 2 for x in f_clean)
        if vf <= 1e-12:
            return 0.0
        resid = [b - beta * s for b, s in pairs]
        mr = sum(resid) / n
        bf = sum((r - mr) * (f - mf) for r, f in zip(resid, f_clean)) / vf
        return bf * sum(f_clean)

    mom_contrib = _factor_contrib(momentum_returns)
    size_contrib = _factor_contrib(size_returns)
    borrow_drag = -max(0.0, _finite(avg_short_borrow_bps_ann, 0.0)) / 10_000.0 * (n / 252.0)
    idio = total_ret - mkt_contrib - mom_contrib - size_contrib - borrow_drag

    return {
        "sessions": n,
        "total_return_pct": round(total_ret * 100.0, 2),
        "market_beta": round(beta, 3),
        "market_contrib_pct": round(mkt_contrib * 100.0, 2),
        "momentum_contrib_pct": round(mom_contrib * 100.0, 2),
        "size_contrib_pct": round(size_contrib * 100.0, 2),
        "borrow_carry_pct": round(borrow_drag * 100.0, 2),
        "idiosyncratic_alpha_pct": round(idio * 100.0, 2),
    }


def compute_dark_pool_divergence(
    ticker: str,
    *,
    block_prints: Sequence[Mapping[str, Any]] = (),
    price_return_20d_pct: Optional[float] = None,
) -> Dict[str, Any]:
    """Compare net dark-pool/block buying ratio against 20d price return to catch stealth accumulation/distribution."""
    sym = str(ticker or "").strip().upper()
    buy_usd = 0.0
    sell_usd = 0.0
    count = 0
    for bp in block_prints or ():
        if not isinstance(bp, Mapping):
            continue
        notional = max(0.0, _finite(bp.get("notional_usd") or bp.get("notional"), 0.0))
        if notional <= 0.0:
            continue
        side = str(bp.get("side") or bp.get("direction") or "").strip().lower()
        if side in ("buy", "bullish", "bid", "at_ask"):
            buy_usd += notional
            count += 1
        elif side in ("sell", "bearish", "ask", "at_bid"):
            sell_usd += notional
            count += 1

    total = buy_usd + sell_usd
    net_buy_ratio = round((buy_usd - sell_usd) / total, 3) if total > 0 else 0.0
    ret20 = _finite(price_return_20d_pct, 0.0) if price_return_20d_pct is not None else None

    regime = "neutral"
    if total >= 1_000_000.0 and ret20 is not None:
        if net_buy_ratio >= 0.35 and ret20 <= 2.0:
            regime = "stealth_accumulation"
        elif net_buy_ratio <= -0.35 and ret20 >= -2.0:
            regime = "stealth_distribution"
        elif net_buy_ratio >= 0.35 and ret20 > 2.0:
            regime = "confirmed_markup"
        elif net_buy_ratio <= -0.35 and ret20 < -2.0:
            regime = "confirmed_markdown"

    return {
        "ticker": sym,
        "block_count": count,
        "total_notional_usd": round(total, 2),
        "net_buy_ratio": net_buy_ratio,
        "price_return_20d_pct": ret20,
        "regime": regime,
    }


def evaluate_shadow_signal_trial(
    signal_name: str,
    excess_returns_bps: Sequence[float] = (),
    *,
    cost_roundtrip_bps: float = 20.0,
    min_sessions: int = 20,
    min_t_stat: float = 2.5,
    newey_west_lags: int = 2,
) -> Dict[str, Any]:
    """Pre-registered shadow signal standing evaluator (Sentinel bar: >=20 sessions, net of 20 bps,
    Newey-West t >= 2.5, AND positive in BOTH halves). Never promotes first-half-only luck."""
    clean = [_finite(x, float("nan")) for x in (excess_returns_bps or ())]
    clean = [x - max(0.0, _finite(cost_roundtrip_bps, 20.0)) for x in clean if math.isfinite(x)]
    n = len(clean)
    if n < 2:
        return {
            "signal": signal_name,
            "sessions": n,
            "mean_net_bps": 0.0,
            "t_newey_west": 0.0,
            "first_half_mean_bps": 0.0,
            "second_half_mean_bps": 0.0,
            "passes_standing_bar": False,
            "reason": "insufficient_sessions",
        }

    mean_all = sum(clean) / n
    centered = [x - mean_all for x in clean]
    gamma0 = sum(c * c for c in centered) / n
    nw_var = gamma0
    max_lag = min(max(0, int(newey_west_lags)), n - 1)
    for lag in range(1, max_lag + 1):
        weight = 1.0 - lag / (max_lag + 1)
        gamma_l = sum(centered[i] * centered[i - lag] for i in range(lag, n)) / n
        nw_var += 2.0 * weight * gamma_l

    se = math.sqrt(max(0.0, nw_var) / n) if nw_var > 0 else 0.0
    t_nw = (mean_all / se) if se > 1e-12 else 0.0
    mid = n // 2
    h1 = sum(clean[:mid]) / max(1, mid)
    h2 = sum(clean[mid:]) / max(1, n - mid)

    passed = (n >= min_sessions) and (t_nw >= min_t_stat) and (h1 > 0.0) and (h2 > 0.0)
    reason = (
        "passed" if passed else
        "insufficient_sessions" if n < min_sessions else
        "failed_both_halves" if not (h1 > 0.0 and h2 > 0.0) else
        "below_t_threshold"
    )
    return {
        "signal": signal_name,
        "sessions": n,
        "mean_net_bps": round(mean_all, 2),
        "t_newey_west": round(t_nw, 3),
        "first_half_mean_bps": round(h1, 2),
        "second_half_mean_bps": round(h2, 2),
        "passes_standing_bar": passed,
        "reason": reason,
    }


def detect_stock_trend_and_regime(
    ticker: str,
    *,
    closes: Sequence[Any] = (),
    volumes: Sequence[Any] = (),
) -> Dict[str, Any]:
    """Multi-horizon Stock Trend, Volatility Regime & Volume-Surge Anomaly Detector.

    Computes 5d/20d/60d returns, Kaufman Directional Efficiency Ratio (trend persistence
    vs chop), realized-vol compression/expansion ratio (`rv_10d / rv_60d`), and 20d volume
    surge z-score to classify actionable regimes (`breakout_accumulation`,
    `parabolic_exhaustion`, `distribution_breakdown`, `vol_compression_coil`,
    `uptrend_steady`, `downtrend_steady`, `mean_reverting_chop`).
    """
    sym = str(ticker or "").strip().upper()
    clean_c = [v for v in (_finite(x, -1.0) for x in (closes or ())) if v > 0.0]
    clean_v = [max(0.0, _finite(x, 0.0)) for x in (volumes or ())]
    n = len(clean_c)
    if n < 6:
        return {
            "ticker": sym,
            "bars": n,
            "regime": "insufficient_history",
            "ret_5d_pct": 0.0,
            "ret_20d_pct": 0.0,
            "ret_60d_pct": 0.0,
            "efficiency_ratio": 0.0,
            "vol_ratio_10_60": 1.0,
            "volume_zscore": 0.0,
            "realized_vol_20d_pct": None,
            "anomalies": [],
        }

    def _ret(lookback: int) -> float:
        idx = max(0, n - 1 - lookback)
        base = clean_c[idx]
        return ((clean_c[-1] - base) / base) * 100.0 if base > 0 else 0.0

    ret_5d = _ret(5)
    ret_20d = _ret(min(20, n - 1))
    ret_60d = _ret(min(60, n - 1))

    # Kaufman Directional Efficiency Ratio over last min(20, n-1) steps
    w = min(20, n - 1)
    net_move = abs(clean_c[-1] - clean_c[-1 - w])
    path_len = sum(abs(clean_c[i] - clean_c[i - 1]) for i in range(n - w, n))
    er = (net_move / path_len) if path_len > 1e-12 else 0.0

    # Daily log returns for realized volatility compression/expansion
    log_rets = [math.log(clean_c[i] / clean_c[i - 1]) for i in range(1, n) if clean_c[i - 1] > 0 and clean_c[i] > 0]

    def _rv(slice_rets: List[float]) -> float:
        if len(slice_rets) < 2:
            return 0.0
        mu = sum(slice_rets) / len(slice_rets)
        var = sum((r - mu) ** 2 for r in slice_rets) / (len(slice_rets) - 1)
        return math.sqrt(max(0.0, var)) * math.sqrt(252.0)

    rv_10 = _rv(log_rets[-10:])
    rv_60 = _rv(log_rets[-60:]) if len(log_rets) >= 15 else rv_10
    vol_ratio = (rv_10 / rv_60) if rv_60 > 1e-9 else 1.0

    # Volume surge z-score vs trailing 20 sessions
    vol_z = 0.0
    if len(clean_v) >= 6:
        trail = clean_v[max(0, len(clean_v) - 21):-1]
        if len(trail) >= 5:
            mu_v = sum(trail) / len(trail)
            std_v = math.sqrt(sum((x - mu_v) ** 2 for x in trail) / max(1, len(trail) - 1))
            if std_v > 1e-9:
                vol_z = (clean_v[-1] - mu_v) / std_v

    anomalies: List[str] = []
    if vol_z >= 2.5:
        anomalies.append(f"Volume surge anomaly ({vol_z:.1f}σ vs 20d avg)")
    if vol_ratio <= 0.62 and len(log_rets) >= 20:
        anomalies.append(f"Volatility compression coil (10d/60d RV={vol_ratio:.2f})")
    elif vol_ratio >= 1.65:
        anomalies.append(f"Volatility regime expansion (10d/60d RV={vol_ratio:.2f})")
    if abs(ret_5d) >= 12.0:
        anomalies.append(f"Extreme 5d move ({ret_5d:+.1f}%)")

    if ret_5d >= 12.0 and ret_20d >= 25.0 and vol_ratio >= 1.4:
        regime = "parabolic_exhaustion"
    elif ret_5d >= 4.0 and er >= 0.45 and vol_z >= 1.8:
        regime = "breakout_accumulation"
    elif ret_5d <= -4.0 and er >= 0.45 and vol_z >= 1.8:
        regime = "distribution_breakdown"
    elif vol_ratio <= 0.62 and abs(ret_5d) < 3.0 and len(log_rets) >= 20:
        regime = "vol_compression_coil"
    elif ret_20d >= 6.0 and er >= 0.40:
        regime = "uptrend_steady"
    elif ret_20d <= -6.0 and er >= 0.40:
        regime = "downtrend_steady"
    else:
        regime = "mean_reverting_chop"

    return {
        "ticker": sym,
        "bars": n,
        "regime": regime,
        "ret_5d_pct": round(ret_5d, 2),
        "ret_20d_pct": round(ret_20d, 2),
        "ret_60d_pct": round(ret_60d, 2),
        "efficiency_ratio": round(er, 3),
        "vol_ratio_10_60": round(vol_ratio, 3),
        "volume_zscore": round(vol_z, 2),
        "realized_vol_20d_pct": round(_rv(log_rets[-20:]) * 100.0, 1) if len(log_rets) >= 20 else None,
        "anomalies": anomalies,
    }


def detect_sector_sympathy_lag(
    leader_ticker: str,
    leader_move_pct: float,
    peers: Sequence[Mapping[str, Any]] = (),
    *,
    min_corr: float = 0.35,
    min_gap_pct: float = 1.5,
) -> Dict[str, Any]:
    """Identify sympathy laggard catch-up alpha or overextended fades after a leader shock."""
    leader = str(leader_ticker or "").strip().upper()
    l_move = _finite(leader_move_pct, 0.0)
    opportunities: List[Dict[str, Any]] = []

    for p in peers or ():
        if not isinstance(p, Mapping):
            continue
        sym = str(p.get("ticker") or "").strip().upper()
        if not sym or sym == leader:
            continue
        corr = _finite(p.get("corr"), 0.0)
        beta = _finite(p.get("beta_to_leader"), 0.0)
        actual = _finite(p.get("move_pct"), 0.0)
        if corr < min_corr or beta <= 0.0:
            continue
        expected = l_move * beta
        gap = expected - actual
        if abs(gap) < min_gap_pct:
            signal = "in_line"
        elif l_move > 0 and gap >= min_gap_pct:
            signal = "sympathy_laggard_long"
        elif l_move < 0 and gap <= -min_gap_pct:
            signal = "sympathy_laggard_short"
        else:
            signal = "sympathy_overextended_fade"

        opportunities.append({
            "ticker": sym,
            "corr": round(corr, 3),
            "beta_to_leader": round(beta, 3),
            "actual_move_pct": round(actual, 2),
            "expected_move_pct": round(expected, 2),
            "sympathy_gap_pct": round(gap, 2),
            "signal": signal,
        })

    opportunities.sort(key=lambda r: abs(r["sympathy_gap_pct"]), reverse=True)
    return {
        "leader": leader,
        "leader_move_pct": round(l_move, 2),
        "opportunities": opportunities,
        "actionable_count": sum(1 for o in opportunities if o["signal"] != "in_line"),
    }


OVEREXTENDED_VOTE = -16.0       # one bearish vote at the size of the others: enough to lean negative alone, as the measured fall is


def votes_as_measured(votes: Sequence[tuple[str, float, str]], regime: str) -> List[tuple[str, float, str]]:
    """The lean's votes with those that matched nothing in the platform's own prices left out ("reports/Price pattern base rates pre-registration -
    26 Dec.md"): breakouts, breakdowns, steady trends, insider groups and the squeeze. Only an overextended stock did worse afterwards."""
    kept = [v for v in votes if v[0] not in ("trend", "squeeze", "insider_cluster")]
    if regime == "parabolic_exhaustion":
        kept.append(("trend", OVEREXTENDED_VOTE, "Overextended after a steep rise"))
    return kept


def synthesize_stock_conviction(
    ticker: str,
    *,
    trend: Optional[Mapping[str, Any]] = None,
    squeeze: Optional[Mapping[str, Any]] = None,
    options_skew: Optional[Mapping[str, Any]] = None,
    insider_clusters: Sequence[Mapping[str, Any]] = (),
    pead: Optional[Mapping[str, Any]] = None,
    dark_pool: Optional[Mapping[str, Any]] = None,
    corporate_profile: Optional[Mapping[str, Any]] = None,
    physical_beta: Optional[Mapping[str, Any]] = None,
    vendor_bridge: Optional[Mapping[str, Any]] = None,
    cross_domain: Optional[Mapping[str, Any]] = None,
    consensus_prob: Optional[float] = None,
    measured_votes: bool = False,
) -> Dict[str, Any]:
    """Composite Stock-Domain Alpha & Risk Conviction Synthesizer (-100 to +100).

    Fuses technical regime, microstructure, filings, corporate/sanctions, physical OSINT,
    Watchlight civic risk, and swarm consensus into a calibrated directional conviction,
    explicit risk veto gates, signal agreement ratio, anomalies, and contradictions.
    """
    sym = str(ticker or "").strip().upper()
    votes: List[tuple[str, float, str]] = []  # (source, signed_score [-25..+25], driver)
    veto_gates: List[str] = []
    anomalies: List[str] = []
    contradictions: List[str] = list((cross_domain or {}).get("contradictions") or []) if isinstance(cross_domain, Mapping) else []

    if isinstance(trend, Mapping) and trend.get("regime") not in (None, "insufficient_history"):
        reg = str(trend.get("regime"))
        for a in (trend.get("anomalies") or []):
            anomalies.append(str(a))
        if reg == "breakout_accumulation":
            votes.append(("trend", 20.0, f"Breakout accumulation ({_finite(trend.get('ret_5d_pct')):+.1f}% 5d, vol {_finite(trend.get('volume_zscore')):.1f}σ)"))
        elif reg == "uptrend_steady":
            votes.append(("trend", 12.0, f"Steady uptrend (ER={_finite(trend.get('efficiency_ratio')):.2f})"))
        elif reg == "distribution_breakdown":
            votes.append(("trend", -20.0, f"Distribution breakdown ({_finite(trend.get('ret_5d_pct')):+.1f}% 5d, vol {_finite(trend.get('volume_zscore')):.1f}σ)"))
        elif reg == "downtrend_steady":
            votes.append(("trend", -12.0, f"Steady downtrend (ER={_finite(trend.get('efficiency_ratio')):.2f})"))
        elif reg == "parabolic_exhaustion":
            votes.append(("trend", -8.0, "Parabolic exhaustion risk (overextended 5d/20d)"))

    if isinstance(squeeze, Mapping):
        sq_score = _finite(squeeze.get("squeeze_score"), 0.0)
        if squeeze.get("short_veto_recommended") or sq_score >= 75.0:
            veto_gates.append("short_veto_squeeze")
            anomalies.append(f"Extreme short-squeeze stress ({sq_score:.1f}/100)")
            votes.append(("squeeze", 12.0, f"Short-squeeze asymmetry ({sq_score:.1f}/100)"))

    if isinstance(options_skew, Mapping):
        sreg = str(options_skew.get("regime") or "")
        if sreg in PANIC_SKEW:
            veto_gates.append("long_veto_crash_skew")
            anomalies.append(f"Options panic skew ({sreg})")
            votes.append(("options_skew", -18.0, f"Options panic hedging ({sreg})"))
        elif sreg in CALL_SKEW:
            anomalies.append("Call-skew upside chasing")
            votes.append(("options_skew", 14.0, "Call-skew upside chasing"))

    for cl in (insider_clusters or ()):
        if not isinstance(cl, Mapping):
            continue
        side = str(cl.get("side") or "").lower()
        cnt = int(_finite(cl.get("distinct_insiders"), 0))
        if side == "buy" and cnt >= 3:
            anomalies.append(f"Insider cluster BUY ({cnt} insiders)")
            votes.append(("insider_cluster", 22.0, f"Opportunistic insider cluster BUY ({cnt} insiders)"))
        elif side == "sell" and cnt >= 3:
            anomalies.append(f"Insider cluster SELL ({cnt} insiders)")
            votes.append(("insider_cluster", -16.0, f"Opportunistic insider cluster SELL ({cnt} insiders)"))

    if isinstance(pead, Mapping):
        p_reg = str(pead.get("regime") or pead.get("drift_bias") or "").lower()
        p_score = _finite(pead.get("pead_score"), 0.0)
        if p_reg in ("bullish_pead_inflection", "bullish_drift") and p_score >= 55.0:
            votes.append(("pead", 16.0, f"Bullish PEAD inflection ({p_score:.0f}/100)"))
        elif p_reg in ("bearish_revision_drift", "beat_and_fade_trap", "bearish_drift"):
            votes.append(("pead", -16.0, f"Bearish PEAD / fade trap ({p_reg})"))

    if isinstance(dark_pool, Mapping):
        dp_sig = str(dark_pool.get("regime") or dark_pool.get("signal") or "").lower()
        if dp_sig in ("stealth_accumulation", "confirmed_markup"):
            anomalies.append(f"Dark-pool {dp_sig.replace('_', ' ')}")
            votes.append(("dark_pool", 15.0, f"Dark-pool {dp_sig.replace('_', ' ')}"))
        elif dp_sig in ("stealth_distribution", "confirmed_markdown"):
            anomalies.append(f"Dark-pool {dp_sig.replace('_', ' ')}")
            votes.append(("dark_pool", -15.0, f"Dark-pool {dp_sig.replace('_', ' ')}"))

    if isinstance(corporate_profile, Mapping):
        pres = _finite(corporate_profile.get("pressure_score"), 0.0)
        sanc = corporate_profile.get("sanctions") if isinstance(corporate_profile.get("sanctions"), Mapping) else {}
        sanc_counts = sanc.get("counts") if isinstance(sanc.get("counts"), Mapping) else sanc
        is_legally_sanctioned = (
            bool(sanc.get("legally_sanctioned"))
            or int(_finite(sanc_counts.get("direct"), 0)) > 0
            or int(_finite(sanc_counts.get("control_50pct"), 0)) > 0
        )
        if is_legally_sanctioned:
            veto_gates.append("long_veto_ofac_sanction")
            anomalies.append("Direct/50%-OFAC sanction exposure")
            votes.append(("corporate_sanction", -25.0, "OFAC direct/50%-rule sanction exposure"))
        elif pres >= 55.0:
            votes.append(("corporate_pressure", -14.0, f"Elevated corporate/regulatory pressure ({pres:.0f}/100)"))

    if isinstance(physical_beta, Mapping) and _finite(physical_beta.get("disruption_score"), 0.0) >= 40.0:
        d_sc = _finite(physical_beta.get("disruption_score"), 0.0)
        anomalies.append(f"Physical disruption beta ({d_sc:.0f}/100)")
        votes.append(("physical_osint", -14.0, f"Physical chokepoint/disaster disruption ({d_sc:.0f}/100)"))

    if isinstance(vendor_bridge, Mapping) and _finite(vendor_bridge.get("civic_backlash_risk"), 0.0) >= 55.0:
        br = _finite(vendor_bridge.get("civic_backlash_risk"), 0.0)
        veto_gates.append("watchlight_backlash_headwind")
        votes.append(("watchlight_civic", -12.0, f"Watchlight civic/CCOPS backlash ({br:.0f}/100)"))

    if consensus_prob is not None:
        cp = _finite(consensus_prob, float("nan"))
        if math.isfinite(cp):
            cp = max(0.0, min(1.0, cp))
            if cp >= 0.62:
                votes.append(("agent_swarm", (cp - 0.5) * 40.0, f"Swarm consensus bullish ({cp:.2f})"))
            elif cp <= 0.38:
                votes.append(("agent_swarm", (cp - 0.5) * 40.0, f"Swarm consensus bearish ({cp:.2f})"))

    if measured_votes:
        votes = votes_as_measured(votes, str(trend.get("regime") or "") if isinstance(trend, Mapping) else "")

    raw_sum = sum(v[1] for v in votes)
    conviction = max(-100.0, min(100.0, round(raw_sum, 1)))
    direction = "bullish" if conviction >= 15.0 else ("bearish" if conviction <= -15.0 else "neutral")

    # The score squeezed into 0.05..0.95. Not fitted to any outcome, so not a chance of rising.
    prob_up = 1.0 / (1.0 + math.exp(-conviction / 35.0))
    prob_up = round(max(0.05, min(0.95, prob_up)), 3)

    # Signal agreement ratio (how coherent vs split the independent signals are)
    pos_cnt = sum(1 for _, w, _ in votes if w > 0)
    neg_cnt = sum(1 for _, w, _ in votes if w < 0)
    tot_cnt = pos_cnt + neg_cnt
    agreement = round(max(pos_cnt, neg_cnt) / tot_cnt, 3) if tot_cnt > 0 else 1.0
    if tot_cnt >= 3 and agreement <= 0.60:
        contradictions.append(
            f"Split stock-domain signals ({pos_cnt} bullish vs {neg_cnt} bearish) — treat as competing hypotheses (ACH)"
        )

    return {
        "ticker": sym,
        "conviction_score": conviction,
        "direction": direction,
        "uncalibrated_prob_up": prob_up,
        "signal_agreement": agreement,
        "active_signal_count": len(votes),
        "veto_gates": sorted(set(veto_gates)),
        "anomalies": anomalies[:10],
        "contradictions": contradictions[:10],
        "drivers": [d for _, _, d in sorted(votes, key=lambda x: abs(x[1]), reverse=True)[:8]],
    }


# ── ROADMAP P0-P2 STOCK-DOMAIN ALPHA & CALIBRATION ENGINES ───────────────────

def scan_leader_sympathy_shocks(
    leader_ticker: str,
    leader_move_pct: float,
    sympathy_peer_rows: Sequence[Mapping[str, Any]] = (),
    peer_moves_pct: Optional[Mapping[str, float]] = None,
    *,
    min_leader_shock_pct: float = 4.0,
) -> Dict[str, Any]:
    """P0 #1: Convert nightly `sympathy_peers` rows + live peer returns into actionable sympathy-lag alerts."""
    l_move = _finite(leader_move_pct, 0.0)
    sym = str(leader_ticker or "").strip().upper()
    if abs(l_move) < min_leader_shock_pct:
        return {"leader": sym, "leader_move_pct": round(l_move, 2), "shock_triggered": False, "opportunities": [], "actionable_count": 0}
    moves = peer_moves_pct if isinstance(peer_moves_pct, Mapping) else {}
    peers: List[Dict[str, Any]] = []
    for r in sympathy_peer_rows or ():
        if not isinstance(r, Mapping):
            continue
        p = str(r.get("peer") or r.get("ticker") or "").strip().upper()
        corr = _finite(r.get("corr"), 0.0)
        if not p or p == sym or corr < 0.35:
            continue
        # A peer whose own move was not read is left out: read as 0% it was called a laggard on every page of a stock that had moved (26 Dec 2026).
        move = _finite(moves.get(p), float("nan"))
        if not math.isfinite(move):
            continue
        peers.append({
            "ticker": p,
            "corr": corr,
            "beta_to_leader": _finite(r.get("beta_to_leader"), corr * 0.85),
            "move_pct": move,
        })
    res = detect_sector_sympathy_lag(sym, l_move, peers)
    res["shock_triggered"] = True
    return res


def evaluate_signal_brier_calibration(
    records: Sequence[Mapping[str, Any]] = (),
    *,
    bins: int = 5,
) -> Dict[str, Any]:
    """P0 #2: Swarm Conviction Calibration Feedback Loop (Brier score, Brier Skill vs 0.25 coin flip,
    Expected Calibration Error (ECE), and per-sub-signal skill breakdown)."""
    valid: List[tuple[float, float, List[str]]] = []
    for r in records or ():
        if not isinstance(r, Mapping):
            continue
        p = _finite(r.get("prob_up"), float("nan"))
        y_raw = r.get("outcome_up")
        if not math.isfinite(p) or y_raw is None:
            continue
        p = max(0.0, min(1.0, p))
        y = 1.0 if bool(y_raw) else 0.0
        sigs = [str(s) for s in (r.get("active_signals") or ()) if s]
        valid.append((p, y, sigs))

    n = len(valid)
    if n == 0:
        return {"samples": 0, "brier_score": None, "brier_skill": None, "ece": None, "by_signal": {}}

    brier = sum((p - y) ** 2 for p, y, _ in valid) / n
    skill = 1.0 - (brier / 0.25)

    # Expected Calibration Error (ECE) across equal-width probability bins
    k = max(2, int(bins))
    ece = 0.0
    for b in range(k):
        lo, hi = b / k, (b + 1) / k
        bucket = [(p, y) for p, y, _ in valid if (lo <= p < hi) or (b == k - 1 and p == hi)]
        if bucket:
            avg_p = sum(p for p, _ in bucket) / len(bucket)
            avg_y = sum(y for _, y in bucket) / len(bucket)
            ece += (len(bucket) / n) * abs(avg_p - avg_y)

    # Per-signal skill breakdown
    by_sig_raw: Dict[str, List[float]] = defaultdict(list)
    for p, y, sigs in valid:
        sq_err = (p - y) ** 2
        for s in sigs:
            by_sig_raw[s].append(sq_err)
    by_signal = {
        s: {
            "samples": len(errs),
            "brier": round(sum(errs) / len(errs), 4),
            "skill": round(1.0 - (sum(errs) / len(errs)) / 0.25, 4),
        }
        for s, errs in sorted(by_sig_raw.items())
    }
    return {
        "samples": n,
        "brier_score": round(brier, 4),
        "brier_skill": round(skill, 4),
        "ece": round(ece, 4),
        "by_signal": by_signal,
    }


def compute_options_gamma_pin_risk(
    ticker: str,
    *,
    spot: float,
    strikes: Sequence[Mapping[str, Any]] = (),
    dte_days: int = 5,
) -> Dict[str, Any]:
    """P1 #3: Options Gamma / Pin-Risk & Max-Pain Expiry Magnet Detector using free strike OI."""
    sym = str(ticker or "").strip().upper()
    s0 = _finite(spot, 0.0)
    dte = max(0, int(_finite(dte_days, 5)))
    clean: List[Dict[str, float]] = []
    for row in strikes or ():
        if not isinstance(row, Mapping):
            continue
        k = _finite(row.get("strike"), 0.0)
        c_oi = max(0.0, _finite(row.get("call_oi"), 0.0))
        p_oi = max(0.0, _finite(row.get("put_oi"), 0.0))
        if k > 0.0 and (c_oi > 0.0 or p_oi > 0.0):
            clean.append({"strike": k, "call_oi": c_oi, "put_oi": p_oi})

    if s0 <= 0.0 or not clean:
        return {"ticker": sym, "max_pain_strike": None, "distance_to_max_pain_pct": None, "gamma_regime": "unknown", "pin_risk": "low"}

    # Max-pain strike minimizes total option-holder intrinsic payout at expiry
    best_k, best_pain = clean[0]["strike"], float("inf")
    for cand in clean:
        ck = cand["strike"]
        pain = sum(max(0.0, ck - r["strike"]) * r["call_oi"] + max(0.0, r["strike"] - ck) * r["put_oi"] for r in clean)
        if pain < best_pain:
            best_pain, best_k = pain, ck

    dist_pct = ((best_k - s0) / s0) * 100.0
    near = [r for r in clean if abs(r["strike"] - s0) / s0 <= 0.05]
    near_call_oi = sum(r["call_oi"] for r in near)
    near_put_oi = sum(r["put_oi"] for r in near)
    net_dealer_bias = (near_call_oi - near_put_oi) / max(1.0, near_call_oi + near_put_oi)

    gamma_regime = (
        "positive_gamma_dampener" if net_dealer_bias >= 0.15 else
        "negative_gamma_accelerator" if net_dealer_bias <= -0.15 else
        "balanced_gamma"
    )
    pin_risk = "high" if (dte <= 5 and abs(dist_pct) <= 2.5 and (near_call_oi + near_put_oi) >= 5_000) else ("moderate" if dte <= 7 and abs(dist_pct) <= 5.0 else "low")
    return {
        "ticker": sym,
        "max_pain_strike": round(best_k, 2),
        "distance_to_max_pain_pct": round(dist_pct, 2),
        "gamma_regime": gamma_regime,
        "pin_risk": pin_risk,
        "near_spot_call_oi": int(near_call_oi),
        "near_spot_put_oi": int(near_put_oi),
    }


_RISK_DRIFT_TERMS: Dict[str, tuple[str, float]] = {
    "going concern": ("going_concern", 35.0),
    "material weakness": ("material_weakness", 25.0),
    "department of justice": ("doj_investigation", 25.0),
    "sec investigation": ("sec_investigation", 25.0),
    "subpoena": ("subpoena", 20.0),
    "ofac": ("ofac_sanction_risk", 30.0),
    "export control": ("export_control_risk", 20.0),
    "loss of a major customer": ("customer_loss_risk", 20.0),
    "restatement": ("restatement_risk", 30.0),
    "antitrust": ("antitrust_risk", 18.0),
}


def detect_filing_risk_drift(
    ticker: str,
    prior_text: str = "",
    current_text: str = "",
) -> Dict[str, Any]:
    """P1 #4: 8-K / 10-Q Filing Diff & Risk-Factor Semantic Drift Engine (zero paid NLP)."""
    sym = str(ticker or "").strip().upper()
    prev_l = str(prior_text or "").lower()
    curr_l = str(current_text or "").lower()

    newly_added: List[str] = []
    removed: List[str] = []
    drift_score = 0.0
    for phrase, (tag, weight) in _RISK_DRIFT_TERMS.items():
        in_prev = phrase in prev_l
        in_curr = phrase in curr_l
        if in_curr and not in_prev:
            newly_added.append(tag)
            drift_score += weight
        elif in_prev and not in_curr:
            removed.append(tag)

    prev_words = set(prev_l.split())
    curr_words = set(curr_l.split())
    jaccard_change = 1.0 - (len(prev_words & curr_words) / max(1, len(prev_words | curr_words))) if (prev_words or curr_words) else 0.0
    severity = "critical" if drift_score >= 45.0 else ("elevated" if drift_score >= 20.0 else "normal")
    return {
        "ticker": sym,
        "drift_score": round(min(100.0, drift_score), 1),
        "severity": severity,
        "newly_added_risks": newly_added,
        "removed_risks": removed,
        "lexical_churn": round(jaccard_change, 3),
    }


def one_trade_per_day(congress_trades: Sequence[Mapping[str, Any]]) -> List[Mapping[str, Any]]:
    """A member's lots of one stock on one day are one decision to trade: the first is kept for each member, side and day. A row without a
    member or a day is kept, because it cannot be matched to another."""
    kept: List[Mapping[str, Any]] = []
    seen: set = set()
    for t in congress_trades:
        member, day = str(t.get("member") or "").strip().lower(), str(t.get("traded_date") or "")[:10]
        side = str(t.get("side") or t.get("type") or "").lower()
        key = (member, {"purchase": "buy", "sale": "sell"}.get(side, side), day)
        if member and day:
            if key in seen:
                continue
            seen.add(key)
        kept.append(t)
    return kept


def detect_policy_catalyst_convergence(
    ticker: str,
    *,
    congress_trades: Sequence[Mapping[str, Any]] = (),
    fedreg_rules: Sequence[Mapping[str, Any]] = (),
    lobby_roi: Optional[Mapping[str, Any]] = None,
    options_skew: Optional[Mapping[str, Any]] = None,
    insider_clusters: Sequence[Mapping[str, Any]] = (),
) -> Dict[str, Any]:
    """P1 #5: Congressional & Regulatory Pre-Catalyst Positioning Cross-Check."""
    sym = str(ticker or "").strip().upper()
    buys = sum(1 for t in (congress_trades or ()) if isinstance(t, Mapping) and str(t.get("side") or t.get("type") or "").lower() in ("buy", "purchase"))
    sells = sum(1 for t in (congress_trades or ()) if isinstance(t, Mapping) and str(t.get("side") or t.get("type") or "").lower() in ("sell", "sale"))
    mat_rules = sum(1 for r in (fedreg_rules or ()) if isinstance(r, Mapping) and r.get("is_material"))
    roi_x = _finite((lobby_roi or {}).get("contract_per_lobby_dollar"), 0.0) if isinstance(lobby_roi, Mapping) else 0.0

    score = 0.0
    signals: List[str] = []
    if buys >= 2:
        score += 25.0
        signals.append(f"{buys} STOCK Act congressional buys")
    elif sells >= 2:
        score += 25.0
        signals.append(f"{sells} STOCK Act congressional sells")
    if mat_rules > 0:
        score += min(30.0, mat_rules * 15.0)
        signals.append(f"{mat_rules} material Federal Register rule(s)")
    if roi_x >= 25.0:
        score += 20.0
        signals.append(f"High lobbying-to-contract ROI ({roi_x:.1f}x)")
    if isinstance(options_skew, Mapping) and str(options_skew.get("regime") or "") in PANIC_SKEW + CALL_SKEW:
        score += 15.0
        signals.append(f"Options positioning active ({options_skew.get('regime')})")
    if insider_clusters:
        score += 15.0
        signals.append(f"{len(insider_clusters)} insider cluster(s) aligned")

    bias = "bullish_policy_tailwind" if (buys > sells and roi_x >= 10.0) else ("bearish_regulatory_headwind" if (sells > buys or (mat_rules > 0 and buys == 0)) else "neutral")
    return {
        "ticker": sym,
        "convergence_score": round(min(100.0, score), 1),
        "bias": bias,
        "congress_buys": buys,
        "congress_sells": sells,
        "material_rules": mat_rules,
        "signals": signals,
    }


def evaluate_veto_gate_shadow_lift(
    shadow_trades: Sequence[Mapping[str, Any]] = (),
) -> Dict[str, Any]:
    """P2 #6: Measure Sharpe, hit-rate, and drawdown lift of applying risk `veto_gates` in the shadow book."""
    all_r: List[float] = []
    kept_r: List[float] = []
    vetoed_r: List[float] = []
    for t in shadow_trades or ():
        if not isinstance(t, Mapping):
            continue
        ret = _finite(t.get("return_bps"), float("nan"))
        if not math.isfinite(ret):
            continue
        side = str(t.get("side") or "long").lower()
        gates = set(str(g) for g in (t.get("veto_gates") or ()))
        blocked = (side == "short" and "short_veto_squeeze" in gates) or (
            side == "long" and bool(gates & {"long_veto_ofac_sanction", "long_veto_crash_skew"})
        )
        all_r.append(ret)
        if blocked:
            vetoed_r.append(ret)
        else:
            kept_r.append(ret)

    def _stats(xs: List[float]) -> Dict[str, float]:
        if not xs:
            return {"count": 0, "mean_bps": 0.0, "hit_rate": 0.0, "max_dd_bps": 0.0}
        mu = sum(xs) / len(xs)
        hr = sum(1 for x in xs if x > 0) / len(xs)
        eq = peak = max_dd = 0.0
        for x in xs:
            eq += x
            peak = max(peak, eq)
            max_dd = min(max_dd, eq - peak)
        return {"count": len(xs), "mean_bps": round(mu, 2), "hit_rate": round(hr, 3), "max_dd_bps": round(max_dd, 2)}

    base = _stats(all_r)
    gated = _stats(kept_r)
    return {
        "baseline": base,
        "with_veto_gates": gated,
        "vetoed_count": len(vetoed_r),
        "vetoed_mean_bps": round(sum(vetoed_r) / len(vetoed_r), 2) if vetoed_r else 0.0,
        "mean_lift_bps": round(gated["mean_bps"] - base["mean_bps"], 2),
        "drawdown_saved_bps": round(gated["max_dd_bps"] - base["max_dd_bps"], 2),
    }


def compute_macro_market_regime(
    *,
    share_above_50d: Optional[float] = None,
    realized_vol_pct: Optional[float] = None,
    spread_2y10y_bps: Optional[float] = None,
    credit_stress: bool = False,
    spy_gex_regime: Optional[str] = None,
    active_geo_flashpoints: int = 0,
) -> Dict[str, Any]:
    """Synthesize Breadth, Volatility, Rates/Credit, Dealer Gamma, and Geopolitical Flashpoints
    into a live Macro Market Regime with recommended posture and favored factor styles."""
    br = _finite(share_above_50d, float("nan"))
    vol = _finite(realized_vol_pct, float("nan"))
    yc = _finite(spread_2y10y_bps, float("nan"))
    geo = max(0, int(_finite(active_geo_flashpoints, 0)))
    gex_r = str(spy_gex_regime or "").lower()

    stress_score = 0.0
    drivers: List[str] = []
    if math.isfinite(vol) and vol >= 28.0:
        stress_score += 35.0
        drivers.append(f"Elevated market vol ({vol:.1f}%)")
    elif math.isfinite(vol) and vol >= 20.0:
        stress_score += 18.0
    if math.isfinite(br) and br <= 0.35:
        stress_score += 25.0
        drivers.append(f"Weak market breadth ({br * 100:.0f}% > 50d)")
    if credit_stress:
        stress_score += 30.0
        drivers.append("HYG/LQD credit stress active")
    if math.isfinite(yc) and yc < -20.0:
        stress_score += 15.0
        drivers.append(f"Inverted 2s10s yield curve ({yc:.0f} bps)")
    if gex_r == "negative":
        stress_score += 15.0
        drivers.append("Negative SPY dealer gamma (move amplifier)")
    if geo >= 2:
        stress_score += min(30.0, geo * 12.0)
        drivers.append(f"{geo} active geopolitical flashpoint(s)")

    stress_score = round(min(100.0, stress_score), 1)
    if credit_stress and stress_score >= 60.0:
        regime, posture, styles = "credit_stress_crisis", "defensive_de_risk", ["quality", "low_vol", "cash_hedges"]
    elif geo >= 2 and (math.isfinite(vol) and vol >= 22.0):
        regime, posture, styles = "geopolitical_stagflation_shock", "barbell_energy_defense", ["energy_beta", "defense", "vol_hedges"]
    elif math.isfinite(vol) and vol >= 28.0 and gex_r == "negative":
        regime, posture, styles = "vol_shock_deleveraging", "reduced_gross_tight_stops", ["mean_reversion", "short_gamma_caution"]
    elif math.isfinite(br) and br <= 0.42 and (not math.isfinite(vol) or vol < 22.0):
        regime, posture, styles = "late_cycle_narrowing", "selective_leaders_hedge_tail", ["large_cap_quality", "pair_trades"]
    else:
        regime, posture, styles = "risk_on_expansion", "constructive_long_bias", ["momentum", "pead_drift", "sympathy_catchup"]

    return {
        "regime": regime,
        "stress_score": stress_score,
        "recommended_posture": posture,
        "favored_styles": styles,
        "drivers": drivers,
    }


def compute_early_warning_radar(
    ticker: str,
    *,
    trend_regime: Optional[Mapping[str, Any]] = None,
    dark_pool: Optional[Mapping[str, Any]] = None,
    insider_clusters: Sequence[Mapping[str, Any]] = (),
    options_skew: Optional[Mapping[str, Any]] = None,
    filing_drift: Optional[Mapping[str, Any]] = None,
    policy_convergence: Optional[Mapping[str, Any]] = None,
    physical_beta: Optional[Mapping[str, Any]] = None,
    iv_divergences: Sequence[Mapping[str, Any]] = (),
) -> Dict[str, Any]:
    """Anticipatory Pre-Move Coil & Early-Warning Radar.

    Spots high-asymmetry setups *before* price breaks out or breaks down:
      - Bullish Pre-Breakout Coil: vol compression + stealth dark-pool buying + insider buy cluster / policy tailwind
      - Bearish Pre-Breakdown Trap: critical filing drift + crash put skew + stealth dark-pool selling + insider sell cluster
      - Macro/Physical Pre-Shock: prediction-market IV divergence or physical disruption while tape is still calm
    """
    sym = str(ticker or "").strip().upper()
    tr = trend_regime if isinstance(trend_regime, Mapping) else {}
    ret5 = abs(_finite(tr.get("ret_5d_pct"), 0.0))
    is_quiet_tape = ret5 < 3.5 or str(tr.get("regime") or "") == "vol_compression_coil"

    bull_pts = 0.0
    bear_pts = 0.0
    precursors: List[str] = []

    if str(tr.get("regime") or "") == "vol_compression_coil":
        bull_pts += 18.0
        bear_pts += 18.0
        precursors.append(f"Volatility compression coil (10d/60d RV={_finite(tr.get('vol_ratio_10_60'), 1.0):.2f})")

    dp_reg = str((dark_pool or {}).get("regime") or "").lower() if isinstance(dark_pool, Mapping) else ""
    if dp_reg == "stealth_accumulation":
        bull_pts += 28.0
        precursors.append("Dark-pool stealth accumulation while tape is quiet")
    elif dp_reg == "stealth_distribution":
        bear_pts += 28.0
        precursors.append("Dark-pool stealth distribution into calm/strong tape")

    for cl in (insider_clusters or ()):
        if not isinstance(cl, Mapping):
            continue
        side = str(cl.get("side") or "").lower()
        if side == "buy":
            bull_pts += 26.0
            precursors.append("Opportunistic insider cluster BUY")
        elif side == "sell":
            bear_pts += 24.0
            precursors.append("Opportunistic insider cluster SELL")

    sk_reg = str((options_skew or {}).get("regime") or "").lower() if isinstance(options_skew, Mapping) else ""
    if sk_reg in PANIC_SKEW:
        bear_pts += 24.0
        precursors.append(f"Stealth crash-put hedging ({sk_reg})")
    elif sk_reg in CALL_SKEW:
        bull_pts += 22.0
        precursors.append("Upside call-skew positioning")

    if isinstance(filing_drift, Mapping) and str(filing_drift.get("severity") or "") in ("critical", "elevated"):
        bear_pts += 28.0
        precursors.append(f"Filing risk drift ({filing_drift.get('severity')})")

    if isinstance(policy_convergence, Mapping) and _finite(policy_convergence.get("convergence_score"), 0.0) >= 50.0:
        bias = str(policy_convergence.get("bias") or "")
        if bias == "bullish_policy_tailwind":
            bull_pts += 22.0
            precursors.append("Bullish congressional/regulatory pre-catalyst tailwind")
        elif bias == "bearish_regulatory_headwind":
            bear_pts += 22.0
            precursors.append("Bearish regulatory pre-catalyst headwind")

    if isinstance(physical_beta, Mapping) and _finite(physical_beta.get("disruption_score"), 0.0) >= 40.0:
        bear_pts += 20.0
        precursors.append(f"Physical chokepoint/disaster pressure ({_finite(physical_beta.get('disruption_score')):.0f}/100)")

    if any(isinstance(d, Mapping) for d in (iv_divergences or ())):
        bull_pts += 12.0
        bear_pts += 12.0
        precursors.append("Prediction-market vs options IV mispricing detected")

    lead_score = round(min(100.0, max(bull_pts, bear_pts) * (1.10 if is_quiet_tape else 0.85)), 1)
    expected_dir = "bullish_coil" if (bull_pts > bear_pts + 10.0) else ("bearish_trap" if (bear_pts > bull_pts + 10.0) else "two_sided_vol_expansion")
    level = "imminent_move" if lead_score >= 65.0 else ("building_pressure" if lead_score >= 35.0 else "quiet")
    return {
        "ticker": sym,
        "warning_level": level,
        "expected_direction": expected_dir,
        "lead_score": lead_score,
        "quiet_tape_before_move": is_quiet_tape,
        "precursor_signals": precursors[:8],
    }


def compute_smart_money_divergence(
    ticker: str,
    *,
    insider_clusters: Sequence[Mapping[str, Any]] = (),
    crowding_13f: Optional[Mapping[str, Any]] = None,
    options_skew: Optional[Mapping[str, Any]] = None,
    squeeze: Optional[Mapping[str, Any]] = None,
) -> Dict[str, Any]:
    """Compare 4 independent informed-actor cohorts (Form 4 insiders, 13F institutions,
    options skew/flow, and short sellers/borrow desk) to identify unanimous alignment
    or high-volatility 'battleground' divergences."""
    sym = str(ticker or "").strip().upper()
    cohorts: Dict[str, float] = {}

    # 1. Insiders (-1 to +1)
    buy_n = sum(1 for c in (insider_clusters or ()) if isinstance(c, Mapping) and str(c.get("side") or "").lower() == "buy")
    sell_n = sum(1 for c in (insider_clusters or ()) if isinstance(c, Mapping) and str(c.get("side") or "").lower() == "sell")
    if buy_n or sell_n:
        cohorts["insiders"] = max(-1.0, min(1.0, (buy_n - sell_n) / max(1, buy_n + sell_n)))

    # 2. 13F institutions: the quarter's change in how many hold it (-1 to +1). How crowded it is says nothing about direction.
    c13 = crowding_13f if isinstance(crowding_13f, Mapping) else {}
    holder_change = _finite(c13.get("holder_change_pct"), float("nan"))
    if math.isfinite(holder_change) and holder_change != 0.0:
        cohorts["institutions_13f"] = max(-1.0, min(1.0, holder_change / 10.0))

    # 3. Options Skew (-1 bearish put skew to +1 bullish call skew)
    sk = options_skew if isinstance(options_skew, Mapping) else {}
    sk_reg = str(sk.get("regime") or "").lower()
    if sk_reg in PANIC_SKEW:
        cohorts["options_desk"] = -0.85
    elif sk_reg in PUT_SKEW:
        cohorts["options_desk"] = -0.35
    elif sk_reg in CALL_SKEW:
        cohorts["options_desk"] = 0.75

    # 4. Short Sellers / Borrow Desk (-1 heavy shorting, +0.4 low short stress)
    sq = squeeze if isinstance(squeeze, Mapping) else {}
    sq_score = _finite(sq.get("squeeze_score"), float("nan"))
    if sq.get("has_data") and math.isfinite(sq_score):
        if sq_score >= 65.0:
            cohorts["short_sellers"] = -0.85
        elif sq_score >= 40.0:
            cohorts["short_sellers"] = -0.45
        elif sq_score <= 15.0:
            cohorts["short_sellers"] = 0.35

    if not cohorts:
        return {
            "ticker": sym,
            "cohorts": {},
            "alignment_score": 0.0,
            "battleground_intensity": 0.0,
            "smart_money_regime": "insufficient_data",
            "divergence_note": "No active informed-actor cohort data available.",
        }

    vals = list(cohorts.values())
    mean_v = sum(vals) / len(vals)
    pos = [k for k, v in cohorts.items() if v > 0.2]
    neg = [k for k, v in cohorts.items() if v < -0.2]
    spread = max(vals) - min(vals) if len(vals) >= 2 else 0.0
    battleground = round(min(100.0, (spread / 2.0) * 100.0 if (pos and neg) else 0.0), 1)

    if pos and not neg and len(pos) >= 2:
        regime = "unanimous_bullish"
        note = f"Aligned bullish positioning across {', '.join(pos)}."
    elif neg and not pos and len(neg) >= 2:
        regime = "unanimous_bearish"
        note = f"Aligned bearish positioning across {', '.join(neg)}."
    elif cohorts.get("insiders", 0.0) > 0.3 and cohorts.get("short_sellers", 0.0) < -0.4:
        regime = "insider_vs_shorts_battleground"
        note = "Insiders buying directly against heavy short-seller pressure — high asymmetric squeeze/volatility setup."
    elif cohorts.get("options_desk", 0.0) < -0.5 and cohorts.get("institutions_13f", 0.0) > 0.3:
        regime = "options_hedging_crowded_longs"
        note = "Options desk pricing crash/put protection while more 13F institutions are holding it."
    elif cohorts.get("insiders", 0.0) < -0.3 and cohorts.get("institutions_13f", 0.0) > 0.3:
        regime = "insider_distribution_into_institutions"
        note = "Corporate insiders selling into institutional accumulation."
    else:
        regime = "mixed"
        note = f"Mixed informed-actor signals (bullish: {', '.join(pos) or 'none'}; bearish: {', '.join(neg) or 'none'})."

    return {
        "ticker": sym,
        "cohorts": {k: round(v, 3) for k, v in cohorts.items()},
        "alignment_score": round(mean_v, 3),
        "battleground_intensity": battleground,
        "smart_money_regime": regime,
        "divergence_note": note,
    }


def detect_cross_domain_lead_lag_anomalies(
    ticker: str,
    *,
    insider_clusters: Sequence[Mapping[str, Any]] = (),
    crowding_13f: Optional[Mapping[str, Any]] = None,
    options_skew: Optional[Mapping[str, Any]] = None,
    squeeze: Optional[Mapping[str, Any]] = None,
    trend_regime: Optional[Mapping[str, Any]] = None,
    lobby_roi: Optional[Mapping[str, Any]] = None,
    catalysts: Sequence[Mapping[str, Any]] = (),
    iv_rv_spread_pts: Optional[float] = None,
) -> Dict[str, Any]:
    """Mine 4 high-conviction composite cross-table patterns from Sentinel's existing
    SEC, 13F, options, short-interest, trend, and federal-award tables."""
    sym = str(ticker or "").strip().upper()
    patterns: List[Dict[str, Any]] = []

    buy_ins = any(isinstance(c, Mapping) and str(c.get("side") or "").lower() == "buy" for c in (insider_clusters or ()))
    sell_ins = any(isinstance(c, Mapping) and str(c.get("side") or "").lower() == "sell" for c in (insider_clusters or ()))

    c13 = crowding_13f if isinstance(crowding_13f, Mapping) else {}
    crowded = str(c13.get("regime") or "") == "crowded_exit_risk"
    holder_change = _finite(c13.get("holder_change_pct"), 0.0)

    sq = squeeze if isinstance(squeeze, Mapping) else {}
    sq_score = _finite(sq.get("squeeze_score"), 0.0)

    sk = options_skew if isinstance(options_skew, Mapping) else {}
    sk_reg = str(sk.get("regime") or "").lower()
    iv_rv = _finite(iv_rv_spread_pts, 0.0)

    tr = trend_regime if isinstance(trend_regime, Mapping) else {}
    tr_name = str(tr.get("regime") or "").lower()
    ret_5d = _finite(tr.get("ret_5d_pct"), 0.0)

    lob = lobby_roi if isinstance(lobby_roi, Mapping) else {}
    award_usd = _finite(lob.get("federal_contracts_usd"), 0.0)
    lob_usd = _finite(lob.get("lobbying_usd"), 0.0)

    has_near_catalyst = any(
        isinstance(e, Mapping) and 0 <= _finite(e.get("days_until"), 999.0) <= 14.0
        for e in (catalysts or ())
    )

    # Pattern 1: Stealth Institutional Accumulation
    if buy_ins and holder_change > 0 and abs(ret_5d) <= 4.0 and sq_score < 35.0:
        patterns.append({
            "pattern_id": "stealth_institutional_accumulation",
            "direction": "bullish",
            "confidence": 0.78,
            "horizon": "1m",
            "evidence": [
                "Open-market insider buy cluster active",
                f"More institutions holding it than a quarter before ({holder_change:+.1f}%)",
                f"Quiet tape before breakout (5d return {ret_5d:+.1f}%, low short stress {sq_score:.0f}/100)",
            ],
        })

    # Pattern 2: Pre-Event Informed Positioning
    if has_near_catalyst and (
        sk_reg in PUT_SKEW + CALL_SKEW
        or abs(iv_rv) >= 15.0
    ) and (buy_ins or sell_ins or sq_score >= 55.0):
        direction = "bearish" if (sell_ins or sk_reg in PUT_SKEW) else "bullish"
        patterns.append({
            "pattern_id": "pre_event_informed_positioning",
            "direction": direction,
            "confidence": 0.81,
            "horizon": "2w",
            "evidence": [
                "Upcoming catalyst within 14 days",
                f"Options dislocation ({sk_reg or 'iv_rv'}, IV-RV spread {iv_rv:+.1f} pts)",
                "Corroborated by insider cluster or elevated short-interest stress",
            ],
        })

    # Pattern 3: Crowded Air-Pocket Fragility
    if crowded and (sq_score >= 50.0 or sk_reg in PUT_SKEW) and (
        tr_name in ("distribution_breakdown", "downtrend_steady") or sell_ins
    ):
        patterns.append({
            "pattern_id": "crowded_air_pocket_fragility",
            "direction": "bearish",
            "confidence": 0.84,
            "horizon": "1m",
            "evidence": [
                f"Institutions would need {_finite(c13.get('days_to_exit'), 0.0):.0f} days of normal trading to sell out",
                f"Downside positioning pressure (skew={sk_reg or 'n/a'}, short_stress={sq_score:.0f}/100)",
                "Risk of mechanical deleveraging / air-pocket gap on negative catalyst",
            ],
        })

    # Pattern 4: Policy Tailwind Inflection
    if award_usd >= 5_000_000.0 and lob_usd > 0.0 and (buy_ins or holder_change > 0):
        patterns.append({
            "pattern_id": "policy_tailwind_inflection",
            "direction": "bullish",
            "confidence": 0.74,
            "horizon": "3m",
            "evidence": [
                f"Federal awards totaling ${award_usd / 1e6:.1f}M alongside active lobbying (${lob_usd / 1e6:.2f}M)",
                "Confirmed by insider or institutional accumulation",
            ],
        })

    return {
        "ticker": sym,
        "pattern_count": len(patterns),
        "patterns": patterns,
        "top_pattern": patterns[0]["pattern_id"] if patterns else None,
    }


def compute_cross_market_mispricing_radar(
    ticker: str,
    *,
    prediction_markets: Sequence[Mapping[str, Any]] = (),
    return_5d_pct: Optional[float] = None,
    options_implied_move_pct: Optional[float] = None,
) -> Dict[str, Any]:
    """Compare live Polymarket/Kalshi event probabilities against an exposed equity's
    5-day price reaction and options implied move to detect stale-pricing dislocations."""
    sym = str(ticker or "").strip().upper()
    ret5 = _finite(return_5d_pct, 0.0)
    imp = _finite(options_implied_move_pct, float("nan"))
    signals: List[Dict[str, Any]] = []

    for m in prediction_markets or ():
        if not isinstance(m, Mapping):
            continue
        q = str(m.get("question") or m.get("title") or "").strip()
        prob = _finite(m.get("yes_probability") if m.get("yes_probability") is not None else m.get("probability"), float("nan"))
        delta_p = _finite(m.get("delta_p_24h"), 0.0)
        impact_sign = -1.0 if str(m.get("equity_impact_direction") or "bearish").lower() in ("bearish", "down", "negative") else 1.0
        expected_shock_pct = max(2.0, _finite(m.get("expected_shock_pct"), 8.0))
        if not (math.isfinite(prob) and 0.0 <= prob <= 1.0):
            continue

        # Expected equity drift implied by a sharp 24h odds shift
        implied_delta_pct = delta_p * expected_shock_pct * impact_sign
        realized_aligned = ret5 * impact_sign
        lag_gap = abs(implied_delta_pct) - max(0.0, realized_aligned)

        regime = "aligned"
        score = 0.0
        rationale = "Equity and prediction-market pricing broadly aligned."

        if abs(delta_p) >= 0.12 and lag_gap >= 1.5:
            regime = "equity_lagging_prediction_odds"
            score = min(100.0, round(abs(delta_p) * 180.0 + lag_gap * 8.0, 1))
            rationale = (
                f"Prediction odds jumped {delta_p:+.0%} (to {prob:.0%}), implying ~{implied_delta_pct:+.1f}% move, "
                f"while {sym} moved only {ret5:+.1f}% over 5d."
            )
        elif prob >= 0.35 and prob <= 0.85 and math.isfinite(imp) and imp > 0 and imp < expected_shock_pct * prob * 0.65:
            regime = "options_underpricing_event_tail"
            score = min(100.0, round((expected_shock_pct * prob - imp) * 14.0, 1))
            rationale = (
                f"Event odds at {prob:.0%} imply ~{expected_shock_pct * prob:.1f}% expected move, "
                f"exceeding options implied move ({imp:.1f}%)."
            )
        elif prob >= 0.75 and abs(ret5) >= expected_shock_pct * 0.9:
            regime = "priced_in_fade_risk"
            score = min(100.0, round(abs(ret5) * 6.0, 1))
            rationale = f"{sym} ({ret5:+.1f}%) has already priced ~{prob:.0%} event odds; asymmetric fade risk if catalyst misses."

        signals.append({
            "question": q[:140],
            "probability": round(prob, 4),
            "delta_p_24h": round(delta_p, 4),
            "regime": regime,
            "mispricing_score": score,
            "rationale": rationale,
        })

    signals.sort(key=lambda s: s["mispricing_score"], reverse=True)
    top = signals[0] if signals else None
    return {
        "ticker": sym,
        "markets_evaluated": len(signals),
        "top_mispricing": top,
        "signals": signals[:6],
    }


def compute_regime_conditioned_move_band(
    ticker: str,
    *,
    realized_vol_pct: Optional[float] = None,
    atm_iv_pct: Optional[float] = None,
    horizon_days: int = 5,
    options_skew_regime: Optional[str] = None,
    gex_regime: Optional[str] = None,
    macro_regime: Optional[str] = None,
    active_crisis_count: int = 0,
    upside_crisis_count: int = 0,
    past_multiple: float = 1.0,
) -> Dict[str, Any]:
    """Compute asymmetric upside/downside expected-move bands conditioned on realized vol,
    options IV, dealer gamma, skew, macro stress, and active geopolitical crises (`upside_crisis_count`: those the stock can gain from).
    `past_multiple` corrects the part taken from past prices (measured_moves.swing_multiple); the options' own part is not measured."""
    sym = str(ticker or "").strip().upper()
    h = max(1, min(63, int(_finite(horizon_days, 5))))
    rv = _finite(realized_vol_pct, float("nan")) * past_multiple
    iv = _finite(atm_iv_pct, float("nan"))

    if math.isfinite(iv) and iv > 0 and math.isfinite(rv) and rv > 0:
        base_ann_vol = 0.65 * iv + 0.35 * rv
    elif math.isfinite(iv) and iv > 0:
        base_ann_vol = iv
    elif math.isfinite(rv) and rv > 0:
        base_ann_vol = rv
    else:
        base_ann_vol = 28.0

    base_move = base_ann_vol * math.sqrt(h / 252.0)
    up_mult = 1.0
    dn_mult = 1.0
    drivers: List[str] = []
    if past_multiple != 1.0 and math.isfinite(rv) and rv > 0:
        drivers.append(f"Past swings counted at {past_multiple:.0%}: stocks this volatile stayed inside the full figure 82% of the time, not 68%")

    if str(gex_regime or "").lower() == "negative":
        up_mult *= 1.12
        dn_mult *= 1.22
        drivers.append("Negative dealer gamma amplifies intraday swings")
    sk = str(options_skew_regime or "").lower()
    if sk in PUT_SKEW:
        dn_mult *= 1.28
        drivers.append(f"Put skew ({sk}) widens downside tail")
    elif sk in CALL_SKEW:
        up_mult *= 1.22
        drivers.append(f"Call skew ({sk}) widens upside tail")

    mr = str(macro_regime or "").lower()
    if mr in ("credit_stress_crisis", "vol_shock_deleveraging", "geopolitical_stagflation_shock"):
        dn_mult *= 1.20
        drivers.append(f"Macro stress regime ({mr}) adds downside tail risk")

    crises = max(0, int(_finite(active_crisis_count, 0)))
    if crises > 0:
        dn_mult *= min(1.30, 1.0 + 0.10 * crises)
        drivers.append(f"{crises} active geopolitical playbook(s)")
    gains = max(0, int(_finite(upside_crisis_count, 0)))
    if gains > 0:
        up_mult *= min(1.30, 1.0 + 0.10 * gains)
        drivers.append(f"{gains} active geopolitical playbook(s) the stock can gain from")

    exp_up = round(base_move * up_mult, 2)
    exp_dn = round(-base_move * dn_mult, 2)
    asym = round(abs(exp_dn) / max(0.01, exp_up), 2)
    return {
        "ticker": sym,
        "horizon_days": h,
        "base_symmetric_move_pct": round(base_move, 2),
        "expected_upside_pct": exp_up,
        "expected_downside_pct": exp_dn,
        "skew_asymmetry_ratio": asym,
        "tail_risk_multiplier": round(dn_mult, 2),
        "drivers": drivers,
    }


__all__ = [
    "summarize_13f_crowding",
    "compute_cross_market_mispricing_radar",
    "compute_dark_pool_divergence",
    "compute_early_warning_radar",
    "compute_earnings_vol_crush",
    "compute_factor_pnl_attribution",
    "compute_macro_market_regime",
    "compute_options_gamma_pin_risk",
    "compute_options_skew_regime",
    "compute_pead_revision_score",
    "compute_regime_conditioned_move_band",
    "compute_revenue_at_risk",
    "compute_smart_money_divergence",
    "compute_squeeze_stress_score",
    "detect_cross_domain_lead_lag_anomalies",
    "detect_filing_risk_drift",
    "detect_insider_clusters",
    "detect_policy_catalyst_convergence",
    "one_trade_per_day",
    "detect_sector_sympathy_lag",
    "detect_stock_trend_and_regime",
    "evaluate_shadow_signal_trial",
    "evaluate_signal_brier_calibration",
    "evaluate_veto_gate_shadow_lift",
    "scan_leader_sympathy_shocks",
    "synthesize_stock_conviction",
]
