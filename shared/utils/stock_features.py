"""
shared/utils/stock_features.py

The contract between the platform's domains and the stock model: every domain
writes per-stock, per-day values into stock_features_daily, and the model reads
them back as panel columns -- only through a pre-registered trial until one is
adopted.

Each feature is valid for `ttl_days` after the day it is dated: a weekly
measure for a week, an 8-K event for a month. A value is dated the day it
became known (a Form 4 by its filing date), so reading it forward within its
window is point in time; past the window it is missing, not zero.

Builders here are pure: rows in, feature rows out.
"""
from __future__ import annotations

from bisect import bisect_right
from collections import defaultdict
from dataclasses import dataclass
from datetime import date, timedelta
from typing import Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

import numpy as np


@dataclass(frozen=True)
class Feature:
    ttl_days: int
    source: str
    description: str


REGISTRY: Dict[str, Feature] = {
    "cmdty_exposure_21": Feature(4, "commodity_links", "Signed 21-session move of what the company makes or buys"),
    "cmdty_exposure_63": Feature(4, "commodity_links", "Signed 63-session move of what the company makes or buys"),
    "ins_npr_182": Feature(7, "insider", "Net insider purchase ratio, open-market buys less sells over all, 182 days "
                                         "(Lakonishok & Lee 2001)"),
    "ins_buyers_91": Feature(7, "insider", "Distinct insiders buying on the open market, 91 days"),
    "ins_opp_sells_91": Feature(7, "insider", "Opportunistic insider sales outside a 10b5-1 plan, 91 days "
                                              "(Cohen, Malloy & Pomorski 2012)"),
    "ev_8k_dilution": Feature(30, "filings", "8-K Item 3.02 unregistered equity sale in the last 30 days"),
    "ev_8k_delisting_notice": Feature(30, "filings", "8-K Item 3.01 delisting notice in the last 30 days"),
    "ev_8k_impairment": Feature(30, "filings", "8-K Item 2.06 impairment in the last 30 days"),
    "ev_8k_auditor_change": Feature(30, "filings", "8-K Item 4.01 auditor change in the last 30 days"),
    "ev_8k_nonreliance": Feature(30, "filings", "8-K Item 4.02 non-reliance on past statements in the last 30 days"),
    "ev_8k_bankruptcy": Feature(30, "filings", "8-K Item 1.03 bankruptcy in the last 30 days"),
    "cust_mom_21": Feature(4, "customer_links", "Major customers' 21-session return, weighted by their share of "
                                                "revenue in the latest 10-K (Cohen & Frazzini 2008)"),
    "comention_mom_21": Feature(4, "comention", "21-session return of the firms named in the same headlines over "
                                                "the past year, weighted by co-mentions (Scherbina & Schlusche 2020; "
                                                "Ali & Hirshleifer 2020)"),
    "ev_13d_activist": Feature(30, "activist_13d", "A Schedule 13D in the last 30 days whose Item 4 states an "
                                                 "activist purpose (Brav, Jiang, Partnoy & Thomas 2008)"),
    "llm_news_30": Feature(4, "llm_news", "Mean of a hosted language model's good/bad/unclear read of the stock's "
                                          "headlines over 30 days (Lopez-Lira & Tang); scored forward only"),
    "ev_guidance": Feature(60, "filing_extract", "An earnings release that raises (+) or cuts (-) the company's own "
                                                 "guidance: the change in the guided figure when stated, else +1 / -1"),
    "ev_comment_letter": Feature(90, "comment_letters", "A reply to an SEC comment letter: 1 agreeing to restate or "
                                                         "amend, 0.5 a substantive accounting topic, 0.25 disclosure "
                                                         "only (Ryans 2021)"),
    "cust_news_30": Feature(4, "customer_links", "Customers' llm_news_30, weighted by share of revenue (supply-chain "
                                                 "propagation, trial)"),
    "cust_fil_change": Feature(4, "customer_links", "Customers' latest fil_change, weighted by share of revenue (trial)"),
    "text_peer_mom_21": Feature(4, "sympathy", "Mean 21-session return of the company's text-based peers, from 10-K "
                                               "business descriptions (Hoberg & Phillips 2018, text-based industry momentum)"),
    "fil_change": Feature(100, "filing_change", "One minus the cosine similarity of this 10-K / 10-Q to the comparable filing "
                                                "before it (Cohen, Malloy & Nguyen 2020, Lazy Prices)"),
    "fil_change_risk": Feature(100, "filing_change", "The same for the 10-K's risk-factor section (Item 1A) alone"),
    "ev_alert_drift_5": Feature(5, "alert_drift", "Sign of the session before an alert from a family graded to "
                                                  "continue it over five sessions; forward from 30 Oct 2026"),
}

# Features added on 29 Nov 2026 for walk-forward trials only (shared/utils/price_features.py, edgar_fundamentals.py, structural_flows.py and
# schema_peers.py). Kept out of REGISTRY on purpose: REGISTRY feeds the case files the agents read and the weekly screen's prompt, so adding to it
# would change model inputs and inference cost. Nothing live reads these; a pre-registered trial must adopt one first.
TRIAL_REGISTRY: Dict[str, Feature] = {
    "high52_ratio": Feature(7, "price", "Close over the 252-session high (George & Hwang 2004)"),
    "fip_id_252": Feature(7, "price", "Information discreteness, sign(12-1 return) x (share of down days - share of up days) (Da, Gurun & Warachka 2014)"),
    "max_ret_21": Feature(7, "price", "Largest one-day return in 21 sessions (Bali, Cakici & Whitelaw 2011)"),
    "mom_x_max": Feature(7, "price", "12-1 momentum times the 21-session largest one-day return"),
    "imom_12_1": Feature(7, "price", "12-1 month return left after SPY and the SIC two-digit industry, summed residuals"),
    "mom_vol_atten": Feature(7, "price", "12-1 momentum, scaled by 252-session over 21-session volatility when volatility is raised"),
    "amihud_21": Feature(7, "price", "Mean |return| per $1m traded, 21 sessions (Amihud 2002)"),
    "ret_overnight_21": Feature(7, "flows", "Sum of log close-to-open returns, 21 sessions"),
    "ret_intraday_21": Feature(7, "flows", "Sum of log open-to-close returns, 21 sessions"),
    "ret_open30_21": Feature(7, "flows", "Sum of 09:30-10:00 returns, 21 sessions (minute bars, from Aug 2026)"),
    "ret_core_21": Feature(7, "flows", "Sum of 10:00-15:30 returns, 21 sessions (minute bars, from Aug 2026)"),
    "ret_moc_21": Feature(7, "flows", "Sum of 15:30-16:00 returns, 21 sessions (minute bars, from Aug 2026)"),
    "borrow_fee_21": Feature(7, "borrow", "Mean borrow fee over 21 daily snapshots (from Oct 2026)"),
    "borrow_fee_z_21": Feature(7, "borrow", "Today's borrow fee against its 21-snapshot mean, in standard deviations"),
    "borrow_fee_vel_z_21": Feature(7, "borrow", "The 5-snapshot change in borrow fee against its usual daily step"),
    "buyback_blackout": Feature(7, "flows", "1 inside [T-30d, T+2d] of an earnings date on the calendar as it then stood, else 0 (from Oct 2026)"),
    "ins_npr_w_182": Feature(7, "insider", "Dollar net purchase ratio of open-market insider trades, 182 days, trades winsorized at 1%/99%"),
    "inst_own_chg_13f": Feature(7, "13f", "Quarter's change in the share of the company held by 13F filers"),
    "inst_breadth_chg_13f": Feature(7, "13f", "Quarter's change in the fraction of 13F filers holding the stock (after Chen, Hong & Stein 2002)"),
    "inst_days_adv_13f": Feature(7, "13f", "Days of average trading 13F filers would need to sell everything they hold (after Brown, Howard & Lundblad 2022)"),
    "schema_peer_mom_21": Feature(7, "schema_peers", "21-session return of customers, suppliers, named competitors and shared-technology "
                                                     "peers, less the mean of that figure among same-sector, same-size names"),
    "lev_rebalance_pressure": Feature(7, "etf", "Forced closing-auction flow from leveraged ETFs (Cheng & Madhavan 2009), as a share of the "
                                              "stock's 20-day dollar volume; fund sizes and weights from quarterly N-PORT reports"),
    "etf_nav_gap_5": Feature(7, "etf", "5-session return of the sector ETFs holding the stock less their constituents'"),
    "etf_lead_lag_days": Feature(7, "etf", "ETF rows only: the lag, in sessions, at which an ETF and its constituents move most together"),
    "gross_prof_ta": Feature(7, "fundamentals", "Trailing gross profit over assets, financials excluded (Novy-Marx 2013)"),
    "asset_growth_yoy": Feature(7, "fundamentals", "Total assets against a year before (Cooper, Gulen & Schill 2008)"),
    "op_accruals": Feature(7, "fundamentals", "Year's change in operating working capital less depreciation, over assets (Sloan 1996)"),
    "shareholder_yield": Feature(7, "fundamentals", "Trailing common dividends, net buybacks and net debt paydown over that day's market value"),
    "gross_margin_chg": Feature(7, "fundamentals", "Trailing gross margin against a year before, financials excluded"),
    "roa_pit": Feature(7, "fundamentals", "Trailing net income over assets as filed"),
    "ixbrl_10b5_1_adoption": Feature(100, "ixbrl", "1 when the 10-Q or 10-K tags a Rule 10b5-1 plan adopted by a director or officer, else 0"),
    # Phase 6 OSINT multi-horizon trial features (strictly point-in-time; must pass purged walk-forward ablation via scripts/audit_osint_alpha.py before promotion)
    "osint_chokepoint_stress_5d": Feature(5, "osint_portwatch", "5-day rolling exposure-weighted PortWatch/AIS chokepoint anomaly stress"),
    "osint_infra_thermal_anom": Feature(5, "osint_firms", "NASA FIRMS non-flare thermal anomaly spike at mapped operator facilities"),
    "osint_corpjet_cluster_21d": Feature(21, "osint_adsb", "21-day non-routine corporate-jet convergence cluster at target/HQ airports"),
    "osint_litigation_shock_5d": Feature(5, "osint_pacer", "5-day material PACER antitrust/patent/securities/bankruptcy/enforcement shock"),
    "osint_contract_rev_pct": Feature(21, "osint_procurement", "USASpending/SAM.gov federal contract award normalized by trailing annual revenue (>=0.5%)"),
    "osint_fedreg_exposure_5d": Feature(5, "osint_fedreg", "5-day pre-publication Federal Register Public Inspection regulatory exposure"),
    "osint_country_risk_delta_21d": Feature(21, "osint_acled", "21-day change in ACLED conflict intensity weighted by country revenue share"),
    # Public-data trial features (strictly point-in-time; TRIAL_REGISTRY only until audited via scripts/audit_osint_alpha.py)
    "pub_accounting_red_flag_21d": Feature(21, "sec_red_flags", "SEC accounting red flag filing severity over 21 sessions"),
    "pub_fdic_stress_60d": Feature(60, "fdic_stress", "FDIC elevated/failed bank stress indicator over 60 sessions"),
    "pub_cfpb_velocity_z_21d": Feature(21, "cfpb_complaints", "CFPB daily complaint velocity z-score spike (>=2.5) over 21 sessions"),
    "pub_cyber_breach_5d": Feature(5, "cyber_breaches", "Disclosed cyber breach / CISA KEV severity over 5 sessions"),
    "pub_safety_recall_21d": Feature(21, "safety_recalls", "Product safety recall severity (NHTSA/CPSC/FDA) over 21 sessions"),
    "pub_congress_net_buys_21d": Feature(21, "congress_trades", "STOCK Act congressional disclosed net buy/sell indicator over 21 sessions"),
    "pub_federal_grant_21d": Feature(21, "federal_grants", "USASpending federal grant/loan award amount ($M, >=$10M) over 21 sessions"),
    # Alt-data trial features (TRIAL_REGISTRY only)
    "alt_wiki_attention": Feature(7, "alt_wiki", "Wikipedia pageview attention anomaly over 7 sessions"),
    "alt_retail_rel_yoy": Feature(30, "alt_retail", "Retail sales relative year-over-year change over 30 sessions"),
    "alt_transit_yoy": Feature(14, "alt_transit", "Transit/port activity year-over-year change over 14 sessions"),
}

EIGHT_K_FEATURES = {"3.02": "ev_8k_dilution", "3.01": "ev_8k_delisting_notice", "2.06": "ev_8k_impairment",
                    "4.01": "ev_8k_auditor_change", "4.02": "ev_8k_nonreliance", "1.03": "ev_8k_bankruptcy"}


@dataclass(frozen=True)
class Trade:
    filed: date
    owner: str
    code: str              # "P" open-market buy, "S" open-market sale
    planned: bool          # under a 10b5-1 plan
    opportunistic: bool


def insider_rows(trades: Mapping[str, Sequence[Trade]], grid: Sequence[date]) -> List[Tuple[str, date, str, float]]:
    """(ticker, day, feature, value) on each grid day for every stock with
    open-market activity in the window; quiet stocks write nothing (missing)."""
    out: List[Tuple[str, date, str, float]] = []
    for ticker, rows in trades.items():
        rows = sorted(rows, key=lambda t: t.filed)
        days = [t.filed for t in rows]
        for d in grid:
            hi = bisect_right(days, d)
            lo182 = bisect_right(days, d - timedelta(days=182))
            window = rows[lo182:hi]
            buys = sum(1 for t in window if t.code == "P")
            sells = sum(1 for t in window if t.code == "S" and not t.planned)
            if buys + sells == 0:
                continue
            out.append((ticker, d, "ins_npr_182", round((buys - sells) / (buys + sells), 4)))
            recent = [t for t in window if t.filed > d - timedelta(days=91)]
            out.append((ticker, d, "ins_buyers_91", float(len({t.owner for t in recent if t.code == "P"}))))
            out.append((ticker, d, "ins_opp_sells_91",
                        float(sum(1 for t in recent if t.code == "S" and t.opportunistic and not t.planned))))
    return out


def eightk_rows(filings: Iterable[Tuple[str, date, Sequence[str]]]) -> List[Tuple[str, date, str, float]]:
    """(ticker, filed, feature, 1.0) for each adverse 8-K item, once per day."""
    seen = set()
    out: List[Tuple[str, date, str, float]] = []
    for ticker, filed, items in filings:
        for item in items or ():
            feat = EIGHT_K_FEATURES.get(str(item))
            if feat and (ticker, filed, feat) not in seen:
                seen.add((ticker, filed, feat))
                out.append((ticker, filed, feat, 1.0))
    return out


def to_panel(rows: Iterable[Tuple[str, date, float]], dates: Sequence[date], tickers: Sequence[str],
             ttl_days: int) -> np.ndarray:
    """[T, N] float32: each value forward from its day for `ttl_days`, NaN beyond."""
    ti = {t: j for j, t in enumerate(tickers)}
    out = np.full((len(dates), len(tickers)), np.nan, dtype=np.float32)
    by_t: Dict[int, List[Tuple[date, float]]] = defaultdict(list)
    for t, d, v in rows:
        j = ti.get(t)
        if j is not None and v is not None:
            by_t[j].append((d, float(v)))
    for j, pts in by_t.items():
        pts.sort()
        pd = [p[0] for p in pts]
        for i, day in enumerate(dates):
            k = bisect_right(pd, day) - 1
            if k >= 0 and (day - pd[k]).days <= ttl_days:
                out[i, j] = pts[k][1]
    return out


def weekly_grid(start: date, end: date) -> List[date]:
    """Every Friday from start to end."""
    d = start + timedelta(days=(4 - start.weekday()) % 7)
    out: List[date] = []
    while d <= end:
        out.append(d)
        d += timedelta(days=7)
    return out


def ttl(feature: str) -> Optional[int]:
    f = REGISTRY.get(feature) or TRIAL_REGISTRY.get(feature)
    return f.ttl_days if f else None


def expired(feature: str, day: str, today: date) -> bool:
    """Whether a value dated `day` (ISO) is past the feature's window: missing from then on, as in to_panel. A feature
    with no window, or a value with no readable date, is not called expired."""
    days = ttl(feature)
    try:
        return days is not None and (today - date.fromisoformat(str(day)[:10])).days > days
    except ValueError:
        return False


__all__ = ["EIGHT_K_FEATURES", "Feature", "REGISTRY", "TRIAL_REGISTRY", "Trade", "eightk_rows", "expired", "insider_rows", "to_panel", "ttl",
           "weekly_grid"]


def bar_microstructure(bars: Sequence[Tuple[float, float, float, float, float]]) -> Dict[str, Optional[float]]:
    """Bar-mode microstructure measures for one name from OHLCV bars, oldest first, as a feature dict: the bulk-volume
    VPIN, its signed direction and the Corwin-Schultz spread in basis points. Not in REGISTRY: nothing reads these
    as a panel column until a pre-registered trial adopts them. Missing is None, never zero."""
    from shared.utils import microstructure as ms

    cs = ms.corwin_schultz([b[1] for b in bars], [b[2] for b in bars])
    return {"vpin_bvc": ms.bvc_vpin(bars), "vpin_direction": ms.bvc_direction(bars),
            "cs_spread_bps": cs * 1e4 if cs is not None else None}
