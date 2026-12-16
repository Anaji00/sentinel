"""A Treasury auction that went unusually well or badly, as an event. Pure.

The macro collector has stored every auction since 2016 (TreasuryDirect, free), 1 or 2 a day, but none became an event, so a
weak 10-year sale could never meet the bond and equity moves after it. "Unusual" is measured against the same security's recent
auctions: bid-to-cover (demand per dollar offered) and the dealers' share (what the primary dealers had to take because others
did not). Only notes, bonds and TIPS: bills are sold several times a week, and their auctions rarely move markets.
"""
from __future__ import annotations

from statistics import mean, pstdev
from typing import Any, Dict, List, Mapping, Optional, Sequence

SOURCE = "treasury_auction"
TAG = "treasury_auction"
COUPON_TYPES = frozenset({"note", "bond", "tips"})
HISTORY = 6                  # earlier auctions of the same security compared against
MIN_HISTORY = 4
Z_EVENT = 1.5                # a reading this many standard deviations from its recent auctions is announced
SENT_KEY = "sentinel:treasury_auction:sent:{cusip}:{day}"


def _f(x: Any) -> Optional[float]:
    try:
        return None if x is None else float(x)
    except (TypeError, ValueError):
        return None


def _z(value: Optional[float], past: Sequence[float]) -> Optional[float]:
    if value is None or len(past) < MIN_HISTORY:
        return None
    sd = pstdev(past)
    if sd <= 0:
        return None
    return (value - mean(past)) / sd


def is_coupon(row: Mapping[str, Any]) -> bool:
    """A note, bond or TIPS auction, not a bill or a cash-management sale."""
    kind = str(row.get("security_type") or "").strip().lower()
    return kind in COUPON_TYPES and not bool(row.get("cash_management"))


def surprise(row: Mapping[str, Any], history: Sequence[Mapping[str, Any]]) -> Optional[Dict[str, Any]]:
    """How far this auction's demand sat from the same security's last HISTORY auctions, or None if it was ordinary.

    `history` holds earlier auctions of the same type and term, newest first. Weak means low bid-to-cover or a high dealer share;
    strong means the opposite. When the two disagree the larger reading decides.
    """
    if not is_coupon(row):
        return None
    past = list(history)[:HISTORY]
    btc_z = _z(_f(row.get("bid_to_cover")), [v for v in (_f(h.get("bid_to_cover")) for h in past) if v is not None])
    dealer_z = _z(_f(row.get("dealer_share")), [v for v in (_f(h.get("dealer_share")) for h in past) if v is not None])
    # Demand reads the same way on both: low cover is weak, a high dealer share is weak.
    readings = [z for z in (btc_z, None if dealer_z is None else -dealer_z) if z is not None]
    if not readings:
        return None
    lead = max(readings, key=abs)
    if abs(lead) < Z_EVENT:
        return None
    return {"side": "strong" if lead > 0 else "weak", "demand_z": round(lead, 2),
            "bid_to_cover_z": None if btc_z is None else round(btc_z, 2),
            "dealer_share_z": None if dealer_z is None else round(dealer_z, 2), "compared_with": len(past)}


def anomaly(demand_z: float) -> float:
    """0.6 at the announcement bar, 0.9 at three standard deviations."""
    return round(min(0.9, 0.6 + 0.2 * (abs(demand_z) - Z_EVENT)), 4)


def describe(row: Mapping[str, Any], s: Mapping[str, Any]) -> Dict[str, Any]:
    """Headline and tags for one auction surprise."""
    term = str(row.get("security_term") or "").strip()
    kind = str(row.get("security_type") or "").strip()
    btc = _f(row.get("bid_to_cover"))
    hy = _f(row.get("high_yield"))
    dealer = _f(row.get("dealer_share"))
    parts = [f"bid-to-cover {btc:.2f}" if btc is not None else "", f"high yield {hy:.3f}%" if hy is not None else "",
             f"dealers took {dealer:.1f}%" if dealer is not None else ""]
    detail = ", ".join(p for p in parts if p)
    headline = f"{s['side'].capitalize()} {term} {kind} auction: {detail} ({s['demand_z']:+.1f} sd against its last {s['compared_with']})"
    tags = ["macro", "rates", "us", TAG, f"{TAG}_{s['side']}", f"tenor:{term.lower().replace(' ', '_').replace('-', '_')}"]
    return {"headline": headline, "tags": tags}


def pick_history(rows: Sequence[Mapping[str, Any]], row: Mapping[str, Any]) -> List[Mapping[str, Any]]:
    """Earlier auctions of the same type and term as `row`, newest first. `rows` may hold anything."""
    key = (str(row.get("security_type") or "").lower(), str(row.get("security_term") or "").lower())
    day = row.get("auction_date")
    same = [r for r in rows if (str(r.get("security_type") or "").lower(), str(r.get("security_term") or "").lower()) == key
            and r.get("auction_date") is not None and day is not None and r.get("auction_date") < day
            and not bool(r.get("cash_management"))]
    return sorted(same, key=lambda r: r.get("auction_date"), reverse=True)


__all__ = ["COUPON_TYPES", "HISTORY", "SENT_KEY", "SOURCE", "TAG", "Z_EVENT", "anomaly", "describe", "is_coupon", "pick_history",
           "surprise"]
