"""
shared/utils/auto_trade.py

The model portfolio's stock picks as broker orders. The portfolio engine
(services/agents/portfolio_engine.py) decides the book and values it on paper
beside an S&P 500 core; the account holds the picks alone -- no index fund --
so what it makes or loses is the stock picking and nothing else.

Pure: books, sizing, account value and prices in; target shares and orders out.

  weights   each long at `leg` x its share of the long leg, each short at
            `leg` x short tilt x its share of the short leg (equal shares, or the
            meta-label weights when the lab confirmed them); index funds are
            never held, even if one were ranked
  shares    longs may be fractional (the venue accepts them on market day
            orders); shorts must be whole shares. Rounding each short alone
            would drop most of a small leg (on $100,000, 146 of 195 shorts were
            under one share and the leg came to a fifth of its size), so the
            leg's whole shares are allocated together: its dollar total stays on
            target, each share going to the name furthest below its weight
  orders    only for names this trader manages (its target, or a name it has
            traded before): it never sells what someone else bought in the same
            account. A position that changes side is closed first and opened
            in a second order, because the venue rejects one order that does both.
"""
from __future__ import annotations

import math
import re
from datetime import date, timedelta
from dataclasses import dataclass
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Set, Tuple

from shared.broker.base import OrderNotSent
from shared.utils.market_session import _is_market_holiday

# Funds that hold the market rather than pick from it.
INDEX_FUNDS = frozenset({"SPY", "QQQ", "IWM", "DIA", "VOO", "IVV", "VTI", "RSP", "SPLG", "QQQM"})
# The book (trial B1, adopted 24 Oct 2026; MODEL_TRIALS.md): the monthly
# model's extremes only. Short the bottom tenth that can be borrowed; buy the
# 90th to 99th percentile, leaving out the very top 1%, which lost money in the
# model's own calibration. Equal weight in each leg, rebuilt every 21 sessions.
# Over 98 out-of-sample months it beat the top-and-bottom-fifth book by 0.20% a
# month (net Sharpe 0.82 against 0.71) with the same worst month.
B1_LONG = (0.90, 0.99)
B1_SHORT_MAX = 0.10
REBALANCE_SESSIONS = 21
# Fewer scores than this and the book is kept. A run that loaded while the newest
# session was being written scored 94 names (4 Nov 2026), which would have rebuilt
# B1 as about 9 longs and 9 shorts. The model ranks about 1,000.
MIN_SCORES_TO_REBUILD = 800

# Orders worth less than this are not sent: they cost more in attention than
# they move the book.
MIN_ORDER_USD = 5.0
# Fractional quantities as the venue accepts them.
QTY_DECIMALS = 4


@dataclass(frozen=True)
class Plan:
    symbol: str
    qty: float          # positive: shares to trade
    side: str           # "buy" or "sell"
    reason: str         # "open", "add", "trim", "close", "flip-close", "flip-open"


def b1_book(percentiles: Mapping[str, float], borrowable: Set[str]) -> Tuple[List[str], List[str]]:
    """(longs, shorts) from the monthly scores' percentiles, index funds excluded."""
    longs, shorts = [], []
    for t, p in percentiles.items():
        t = str(t).upper()
        if t in INDEX_FUNDS or p is None or not math.isfinite(float(p)):
            continue
        p = float(p)
        if B1_LONG[0] <= p < B1_LONG[1]:
            longs.append(t)
        elif p <= B1_SHORT_MAX and t in borrowable:
            shorts.append(t)
    return sorted(longs), sorted(shorts)


def picks_only(names: Iterable[str], stocks: Optional[Set[str]]) -> List[str]:
    """The names that are companies' shares. INDEX_FUNDS stopped ten broad index
    funds; on 29 Oct 2026 B1 still bought EWZ, VGK and IBIT and shorted SPDN and
    USFR -- country, bitcoin, inverse and Treasury funds -- because the model's
    universe carries them. `stocks` is the set the venue's asset names classify
    as common stock (asset_universe.classify); without it, only INDEX_FUNDS go."""
    keep = []
    for t in names:
        s = str(t).upper()
        if s in INDEX_FUNDS or (stocks is not None and s not in stocks):
            continue
        keep.append(s)
    return keep


def rebalance_due(sessions_since: Optional[int]) -> bool:
    """A new book when none is held or REBALANCE_SESSIONS have passed."""
    return sessions_since is None or sessions_since >= REBALANCE_SESSIONS


def target_weights(long: Iterable[str], short: Iterable[str], leg: float, short_tilt: float = 1.0,
                   weights: Optional[Mapping[str, float]] = None) -> Dict[str, float]:
    """Signed share of the account per stock: the long picks and the short picks."""
    out: Dict[str, float] = {}

    def leg_(names: List[str], size: float, sign: int) -> None:
        ws = {t: (float(weights.get(t, 1.0)) if weights else 1.0) for t in names}
        total = sum(w for w in ws.values() if w > 0)
        if total <= 0 or size <= 0:
            return
        for t, w in ws.items():
            if w > 0:
                out[t] = out.get(t, 0.0) + sign * size * w / total

    picks = lambda names: sorted({str(t).upper() for t in names} - INDEX_FUNDS)  # noqa: E731
    leg_(picks(long), float(leg), 1)
    leg_(picks(short), float(leg) * float(short_tilt or 1.0), -1)
    return out


def alert_risk_weights(names: Iterable[str], flagged: Set[str], scale: float) -> Dict[str, float]:
    """Relative weight per name for target_weights: `scale` for a name with a
    recent alert from a family graded to precede bigger moves, 1 otherwise.
    Within a leg, so a flagged name's share goes to the others. A size forecast
    shrinks the bet; it says nothing about the direction."""
    s = min(1.0, max(0.0, float(scale)))
    return {str(t).upper(): (s if str(t).upper() in flagged else 1.0) for t in names}


# Alert-based weights are set when the book is rebuilt and held until the next rebuild (approved 11 Nov 2026): re-deriving
# them every session put about 30% of the book in drift trades on 30 Oct. The one exception is a hard risk-off veto, which
# only ever reduces exposure and stays in force until the next rebuild, so the name is not bought back and sold again.
VETO_8K_ITEMS = frozenset({"3.01", "1.03", "4.02"})      # delisting notice, bankruptcy, non-reliance on financials
VETO_DIVERGENCE_Z = 3.0                                  # a peer divergence this many sigma, against the position


def veto_names(long: Iterable[str], short: Iterable[str], eight_k: Iterable[Mapping[str, Any]],
               divergences: Iterable[Mapping[str, Any]], z_min: float = VETO_DIVERGENCE_Z) -> Dict[str, str]:
    """{ticker: reason} for book names with a hard adverse event: an 8-K naming one of VETO_8K_ITEMS, or a peer
    divergence of at least `z_min` sigma that moves against the position (a long that fell against its peers, a short that
    rose). `eight_k` rows carry ticker and item codes; `divergences` rows carry ticker, ret and z."""
    longs, shorts = {str(t).upper() for t in long}, {str(t).upper() for t in short}
    out: Dict[str, str] = {}
    for r in eight_k:
        t = str(r.get("ticker") or "").upper()
        hit = sorted(set(r.get("items") or []) & VETO_8K_ITEMS)
        if t in (longs | shorts) and hit and t not in out:
            out[t] = f"8-K item {', '.join(hit)}"
    for r in divergences:
        t = str(r.get("ticker") or "").upper()
        try:
            ret, z = float(r["ret"]), float(r["z"])
        except (KeyError, TypeError, ValueError):
            continue
        if not (math.isfinite(ret) and math.isfinite(z)) or abs(z) < z_min or t in out:
            continue
        if (t in longs and ret < 0) or (t in shorts and ret > 0):
            out[t] = f"adverse peer divergence {abs(z):.1f} sigma"
    return out


def apply_vetoes(weights: Mapping[str, float], vetoes: Mapping[str, str], scale: float) -> Dict[str, float]:
    """The weights with each vetoed name cut to `scale` of its weight (0 = exit). Applied after the leg is normalised, so
    the freed weight stays in cash and is not spread over the other names, which would be a purchase."""
    s = min(1.0, max(0.0, float(scale)))
    return {t: (w * s if t in vetoes else w) for t, w in weights.items()}


def whole_share_leg(dollars: Mapping[str, float], prices: Mapping[str, float],
                    max_usd: Optional[float] = None) -> Dict[str, int]:
    """Whole shares for one leg's dollar targets (positive), totalling as near
    the leg's dollars as whole shares allow. `max_usd` is the most any one name
    may reach: a share is never added past it, so the leg may total less."""
    want = {t: d for t, d in dollars.items() if d > 0 and prices.get(t, 0) > 0}
    shares = {t: int(d // prices[t]) for t, d in want.items()}
    left = sum(want.values()) - sum(shares[t] * prices[t] for t in want)
    while True:
        # The name furthest below its target, in shares, among those a share of
        # which brings the leg's total nearer its target.
        fits = [t for t in want if prices[t] / 2 < left
                and (max_usd is None or (shares[t] + 1) * prices[t] <= max_usd + 1e-6)]
        if not fits:
            break
        t = max(fits, key=lambda x: (want[x] - shares[x] * prices[x]) / prices[x])
        shares[t] += 1
        left -= prices[t]
    return {t: q for t, q in shares.items() if q}


def target_shares(weights: Mapping[str, float], equity: float, prices: Mapping[str, float],
                  max_name: Optional[float] = None) -> Dict[str, float]:
    """Share counts for the weights at `equity`: longs fractional, shorts whole
    and allocated across the leg. A symbol without a price is left out. `max_name`
    is the per-name ceiling the weights were capped to; whole-share rounding of
    the short leg stays under it."""
    out: Dict[str, float] = {}
    if equity <= 0:
        return out
    ok = {t: w for t, w in weights.items() if prices.get(t) and prices[t] > 0 and math.isfinite(prices[t])}
    for t, w in ok.items():
        if w > 0:
            q = round(w * equity / prices[t], QTY_DECIMALS)
            if q:
                out[t] = q
    max_usd = None if max_name is None else abs(float(max_name)) * equity
    for t, q in whole_share_leg({t: -w * equity for t, w in ok.items() if w < 0}, prices, max_usd).items():
        out[t] = -float(q)
    return out


FILL_MAX_CHECKS = 5


CLIENT_ID_MAX = 128                      # Alpaca's limit
CLIENT_ID_ROOM = 12                      # what a slice mark and a resend suffix may add after the base


def client_order_id(portfolio: str, day: Any, symbol: str, side: str, reason: str) -> str:
    """The same order on the same day has the same id, short enough that its slice and resend suffixes stay within the venue's limit."""
    return f"{portfolio}-{day}-{symbol}-{side}-{reason}"[:CLIENT_ID_MAX - CLIENT_ID_ROOM]


GROWTH_REASONS = frozenset({"open", "add", "flip-open"})        # the orders that open or enlarge a position; every other reason reduces one
_ID_REASON = re.compile(r"-(?:buy|sell)-(flip-open|flip-close|open|add|trim|close)(?:-s\d+)?(?:-r\d+)?$")


def order_reason(client_id: str) -> Optional[str]:
    """The Plan reason in a client_order_id, behind any slice and resend marks; None when the id does not end in one."""
    found = _ID_REASON.search(client_id)
    return found.group(1) if found else None


def order_failure_status(exc: BaseException) -> str:
    """What a failed submit means. 'rejected' when the venue answered and
    refused or client-side validation rejected the order before sending;
    'duplicate' when it already holds this id; otherwise 'unknown', since
    a timed-out order may be live."""
    if isinstance(exc, OrderNotSent):       # not every ValueError: an unreadable answer is one too, and that order may be live
        return "rejected"
    text = str(exc)
    if "submit_order failed" not in text:
        return "unknown"
    if "client_order_id" in text and "unique" in text:
        return "duplicate"
    # A server error, a gateway timeout or "too many requests" is not a refusal: the order may have been taken before the answer was
    # lost. It is looked up and reconciled like any other unanswered send.
    code = _FAILED_CODE.search(text)
    if code and (int(code.group(1)) >= 500 or int(code.group(1)) in (408, 429)):
        return "unknown"
    return "rejected"


_FAILED_CODE = re.compile(r"submit_order failed \((\d{3})\)")


def fill_outcome(qty: float, filled_qty: float) -> str:
    """How a finished order ended, from what filled."""
    if filled_qty <= 0:
        return "unfilled"
    return "filled" if filled_qty >= qty * 0.999 else "partial"


def slippage_bps(side: str, fill: Optional[float], ref: Optional[float]) -> Optional[float]:
    """Cost against the decision price in basis points, positive when worse."""
    if not fill or not ref or fill <= 0 or ref <= 0:
        return None
    return (fill / ref - 1.0) * 1e4 if side == "buy" else (1.0 - fill / ref) * 1e4


def unplaced(weights: Mapping[str, float], shares: Mapping[str, float]) -> List[str]:
    """Names the book holds that the account does not (no price, or a short whose share went elsewhere)."""
    return sorted(t for t, w in weights.items() if w != 0 and t not in shares)


def plan_orders(target: Mapping[str, float], held: Mapping[str, float], managed: Set[str],
                prices: Mapping[str, float], min_order_usd: float = MIN_ORDER_USD) -> List[Plan]:
    """Orders moving the managed part of the account from `held` to `target`.

    Exits and trims come first, so the cash they free funds the buys."""
    first: List[Plan] = []
    then: List[Plan] = []
    for t in sorted(set(target) | (set(held) & set(managed))):
        have, want = float(held.get(t, 0.0)), float(target.get(t, 0.0))
        px = prices.get(t) or 0.0
        if have and want and (have > 0) != (want > 0):
            first.append(Plan(t, abs(have), "sell" if have > 0 else "buy", "flip-close"))
            then.append(Plan(t, abs(want), "buy" if want > 0 else "sell", "flip-open"))
            continue
        delta = round(want - have, QTY_DECIMALS)
        if delta == 0 or (px and abs(delta) * px < min_order_usd and want != 0):
            continue
        if want == 0:
            first.append(Plan(t, abs(have), "sell" if have > 0 else "buy", "close"))
        elif have == 0:
            then.append(Plan(t, abs(want), "buy" if want > 0 else "sell", "open"))
        elif abs(want) < abs(have):
            first.append(Plan(t, abs(delta), "sell" if want > 0 else "buy", "trim"))
        else:
            then.append(Plan(t, abs(delta), "buy" if want > 0 else "sell", "add"))
    return first + then


def without_unshortable(plans: Sequence[Plan], unshortable: Set[str]) -> Tuple[List[Plan], List[Plan]]:
    """(kept, skipped): orders that would open or add to a short on a name the venue marks unshortable are skipped.
    Closes, trims and flip-closes are never skipped; a name the venue says nothing about is not in `unshortable`."""
    kept: List[Plan] = []
    skipped: List[Plan] = []
    for p in plans:
        if p.side == "sell" and p.reason in ("open", "add", "flip-open") and p.symbol.upper() in unshortable:
            skipped.append(p)
        else:
            kept.append(p)
    return kept, skipped


# ── Legs after the filters, alert-weight expiry, realised cost (owner's list, 28 Nov 2026) ──

# The most of the larger leg that may be cut to match the smaller one in a single run. A wider gap points at bad input (an asset list marking
# everything unshortable), and selling a large part of the book on it would be the bigger error: the rest of the gap is reported, not traded.
MAX_BALANCE_CUT = 0.25


def balance_legs(target: Mapping[str, float], held: Mapping[str, float], kept: Set[str], prices: Mapping[str, float],
                 unshortable: Set[str], adv_usd: Mapping[str, float], max_participation: float,
                 max_cut: float = MAX_BALANCE_CUT, short_per_long: float = 1.0) -> Tuple[Dict[str, float], Dict[str, Any]]:
    """The targets today's orders can reach, with the leg that is over the designed ratio cut back to it.

    `short_per_long` is the design's short dollars per long dollar: 1 for equal legs, 0.4 for 100% long and 40% short (owner, 1 Dec 2026).

    Reachable: an unshortable name keeps the short already held and no more; a position grows by at most `max_participation` of its daily dollar
    volume (whole shares for a short). Then only the larger leg is scaled down, never the smaller one up, so no cap or veto is undone. `kept` names
    stay as held: they count in their leg and are not scaled. Returns (targets, report)."""
    reach: Dict[str, float] = {}
    blocked: List[str] = []
    for t, want in target.items():
        have, px = float(held.get(t, 0.0)), prices.get(t) or 0.0
        want = float(want)
        if want < 0 and t.upper() in unshortable and want < min(have, 0.0):
            want = min(have, 0.0)
            blocked.append(t)
        same = abs(have) if have * want > 0 else 0.0
        adv = adv_usd.get(t)
        if abs(want) > same and adv and adv > 0 and px > 0:
            room = math.floor(max_participation * adv / px * 10 ** QTY_DECIMALS) / 10 ** QTY_DECIMALS
            if want < 0:
                room = math.floor(room)
            if abs(want) - same > room:
                want = math.copysign(same + room, want)
        if want:
            reach[t] = want

    def leg_usd(sign: int, names: Mapping[str, float]) -> float:
        return sum(abs(q) * (prices.get(t) or 0.0) for t, q in names.items() if q * sign > 0)

    fixed = {t: float(held[t]) for t in kept if held.get(t)}
    long_usd = leg_usd(1, reach) + leg_usd(1, fixed)
    short_usd = leg_usd(-1, reach) + leg_usd(-1, fixed)
    report: Dict[str, Any] = {"blocked_unshortable": sorted(blocked), "long_usd_before": long_usd, "short_usd_before": short_usd,
                              "cut_side": None, "cut_fraction": 0.0, "capped": False}
    ratio = float(short_per_long)
    if ratio <= 0.0:
        report["net_usd_after"] = leg_usd(1, reach) + leg_usd(1, fixed) - leg_usd(-1, reach) - leg_usd(-1, fixed)
        return reach, report
    over_long = long_usd - short_usd / ratio          # long dollars beyond what the shorts support
    sign = 1 if over_long > 0 else -1
    over = over_long if sign > 0 else short_usd - long_usd * ratio
    scalable = leg_usd(sign, reach)
    if over > 0 and scalable > 0:
        wanted = over / scalable
        cut = min(wanted, max_cut)
        report.update(cut_side="long" if sign > 0 else "short", cut_fraction=cut, capped=wanted > max_cut)
        side = {t: q for t, q in reach.items() if q * sign > 0}
        if sign > 0:
            for t, q in side.items():
                reach[t] = round(q * (1.0 - cut), QTY_DECIMALS)
        else:
            shares = whole_share_leg({t: -q * (prices.get(t) or 0.0) * (1.0 - cut) for t, q in side.items()}, prices)
            for t, q in side.items():
                reach[t] = -float(min(shares.get(t, 0), abs(q))) if prices.get(t) else q
        reach = {t: q for t, q in reach.items() if q}
    report["net_usd_after"] = leg_usd(1, reach) + leg_usd(1, fixed) - leg_usd(-1, reach) - leg_usd(-1, fixed)
    return reach, report


def without_growth(target: Mapping[str, float], held: Mapping[str, float]) -> Tuple[Dict[str, float], List[str]]:
    """The targets with every opening and addition taken out: closes and trims stay, a flip only closes. Returns (targets, names held back)."""
    out: Dict[str, float] = {}
    back: List[str] = []
    for t, want in target.items():
        have = float(held.get(t, 0.0))
        same_side = have * want > 0
        q = (min(abs(want), abs(have)) if same_side else 0.0) * (1 if want > 0 else -1)
        if q != want:
            back.append(t)
        if q:
            out[t] = q
    return out, sorted(back)


# An alert's weight scale lasts the sessions its grade was measured over (1 to 5), then the name returns to equal weight (owner, 28 Nov 2026;
# before, it was held to the next rebuild, 11 Nov). Vetoes are unaffected and still hold to the rebuild.
ALERT_WEIGHT_SESSIONS = 5


def active_risk_weights(book: Mapping[str, Any], today: date, sessions: int = ALERT_WEIGHT_SESSIONS) -> Dict[str, float]:
    """The stored alert weights while they apply: the session they were set and the `sessions` - 1 after it. A book with no readable set date
    uses its rebuild date; with neither, the weights apply (they cannot be shown to have expired)."""
    weights = {str(t).upper(): float(w) for t, w in (book.get("risk_weights") or {}).items()}
    try:
        set_on = date.fromisoformat(str(book.get("risk_weights_set_on") or book.get("rebalanced_on"))[:10])
    except ValueError:
        return weights
    index = 0 if today <= set_on else weekdays_between(set_on, today) + 1
    return weights if index < sessions else {}


SHORTFALL_RATIO_LIMIT = 2.0
SHORTFALL_MIN_ORDERS = 50
SHORTFALL_MIN_DAYS = 5


def shortfall_ratio(rows: Iterable[Mapping[str, Any]]) -> Optional[float]:
    """Dollar-weighted realised cost over dollar-weighted predicted cost, one way, or None under SHORTFALL_MIN_ORDERS orders or SHORTFALL_MIN_DAYS
    days, or when the predicted cost is not positive. Rows: realized_bps, predicted_cost_bps, usd, day."""
    use = [r for r in rows if r.get("realized_bps") is not None and r.get("predicted_cost_bps") is not None and float(r.get("usd") or 0) > 0]
    if len(use) < SHORTFALL_MIN_ORDERS or len({str(r.get("day"))[:10] for r in use}) < SHORTFALL_MIN_DAYS:
        return None
    predicted = sum(float(r["predicted_cost_bps"]) * float(r["usd"]) for r in use)
    return sum(float(r["realized_bps"]) * float(r["usd"]) for r in use) / predicted if predicted > 0 else None


# ── Safety: per-name caps, liquidity, limit prices, halts ────────────────────
#
# FIA and CFTC guidance for automated trading: a kill switch that stops new
# orders, automatic pre-trade limits per name and on order size, and limits
# that do not let one bad day or a broken execution path run on. Pure here;
# AutoTrader applies them and owns the halt flag.

def cap_weights(weights: Mapping[str, float], max_name: float) -> Dict[str, float]:
    """Each name's |weight| clipped to `max_name`; the excess stays as cash
    rather than being spread over the others."""
    m = abs(float(max_name))
    return {t: max(-m, min(m, float(w))) for t, w in weights.items()}


def liquidity_capped(plan: Plan, price: float, adv_usd: Optional[float], max_participation: float) -> Plan:
    """An opening or adding order shrunk to `max_participation` of the name's
    average daily dollar volume. Closes and trims are never shrunk: an exit
    that cannot complete is the larger risk."""
    if plan.reason not in ("open", "add", "flip-open") or not adv_usd or adv_usd <= 0 or price <= 0:
        return plan
    cap = math.floor(max_participation * adv_usd / price * 10 ** QTY_DECIMALS) / 10 ** QTY_DECIMALS
    if cap >= plan.qty:
        return plan
    # A short is whole shares only (the venue refuses a fractional short sale, and enough refusals halt the book): a sell that opens or adds
    # is floored to a whole share, and a cap under one share leaves a zero-quantity plan that the caller drops (review F5, 18 Nov 2026).
    qty = float(math.floor(cap)) if plan.side == "sell" else cap
    return Plan(plan.symbol, qty, plan.side, plan.reason)


def limit_price(side: str, ref: float, offset: float) -> float:
    """A marketable limit: up to `offset` worse than the reference, never more.
    Cents at $1 and above, hundredths of a cent below (the venue's ticks)."""
    px = ref * (1.0 + offset) if side == "buy" else ref * (1.0 - offset)
    # The tick depends on the price sent, not on the reference: 0.998 plus the offset is above $1, where only whole cents are accepted.
    return round(px, 2 if px >= 1.0 else 4)


def usable_account_value(value: object) -> bool:
    """Whether the venue's account value can size orders and be judged for halts: a finite number above zero. A NaN passes every
    loss comparison (all are False) and max(0.0, NaN) is 0.0, which sizes every target at nothing and so closes the book."""
    try:
        v = float(value)
    except (TypeError, ValueError):
        return False
    return math.isfinite(v) and v > 0


def benchmark_series(rows: Sequence[Mapping[str, Any]], spy_close: Optional[float],
                     spy_now: Optional[float]) -> Tuple[List[Tuple[float, float]], Optional[float]]:
    """The (equity, SPY) record and today's SPY that safety_halts judges, rows oldest first. The drift check compares today with the row
    21 sessions back: when that row and this run both hold SPY read beside the account value, those two are used. Otherwise both ends
    are the daily closes, as before. The two kinds are never mixed."""
    back = rows[-21] if len(rows) >= 21 else None
    timed = bool(spy_now and back is not None and back.get("spy_at_equity"))
    column = "spy_at_equity" if timed else "spy_close"
    return [(float(r["equity"]), float(r.get(column) or 0.0)) for r in rows], (spy_now if timed else spy_close)


def safety_halts(history: Sequence[Tuple[float, float]], equity: float, spy: Optional[float],
                 max_day_loss: float, max_drawdown: float, max_underperf_21: float,
                 beta: float = 1.0) -> List[str]:
    """Reasons to stop trading, from the book's recorded (equity, SPY close) per
    session, oldest first, and today's equity and SPY:
      - today's loss on the last recorded equity beyond max_day_loss;
      - drawdown from the recorded peak beyond max_drawdown;
      - trailing its market benchmark by more than max_underperf_21 over 21
        sessions (the drift alarm: the live book is not behaving like the
        tested one). The benchmark is `beta` -- the book's net exposure -- times
        SPY's return: 0 for B1's dollar-neutral book, which would otherwise read
        any strong rally as drift."""
    out: List[str] = []
    eq = [e for e, _ in history if e and e > 0]
    if eq and equity > 0 and equity / eq[-1] - 1 < -abs(max_day_loss):
        out.append(f"day loss {equity / eq[-1] - 1:.1%} beyond {max_day_loss:.0%}")
    peak = max(eq + [equity]) if eq else equity
    if peak > 0 and equity / peak - 1 < -abs(max_drawdown):
        out.append(f"drawdown {equity / peak - 1:.1%} beyond {max_drawdown:.0%}")
    if len(history) >= 21 and spy and history[-21][0] and history[-21][1]:
        excess = (equity / history[-21][0] - 1.0) - float(beta) * (spy / history[-21][1] - 1.0)
        if excess < -abs(max_underperf_21):
            out.append(f"trailing its benchmark ({beta:+.2f} x SPY) by {-excess:.1%} over 21 sessions (drift)")
    return out


def execution_halt(sent: int, failed: int, max_fail_share: float, min_orders: int = 5) -> Optional[str]:
    """A day whose orders mostly failed: the execution path is broken."""
    n = sent + failed
    if n >= min_orders and failed / n > max_fail_share:
        return f"{failed} of {n} orders failed"
    return None


MAX_SESSIONS_BEHIND = 2      # the factor engine's own catch-up threshold (CATCH_UP_SESSIONS)


def weekdays_between(as_of: date, today: date) -> int:
    """Exchange sessions (weekdays that are not market holidays) strictly after `as_of` and strictly before `today`: the sessions that must have completed since the scores' date, read from the
    calendar and not from the bars table the model itself runs on (senior review F12, 19 Nov 2026: if bar ingestion for everything stops, SPY stops
    with it and a count of SPY days after `as_of` stays at 0 while the market moves on). Holidays are skipped from 27 Nov 2026 (owner); a year the
    calendar does not list counts its holidays as sessions, which only halts sooner."""
    n, d = 0, as_of + timedelta(days=1)
    while d < today:
        if d.weekday() < 5 and not _is_market_holiday(d):
            n += 1
        d += timedelta(days=1)
    return n


def with_kept(book: Mapping[str, Any], full_book: Mapping[str, Any], kept: Set[str]) -> Dict[str, Any]:
    """The day's book with the kept names back in their legs, for weighting. Without them each leg's whole budget is spread over the others
    while the kept positions are still held, so gross exposure runs above the design (1.5x with half the book kept; review, 27 Nov 2026)."""
    return {**book, **{leg: list(book[leg]) + [n for n in full_book[leg] if str(n).upper() in kept and n not in book[leg]]
                       for leg in ("long", "short")}}


# Sessions a held name may be missing from the size table before it is closed like any other dropped name.
SIZE_UNKNOWN_SESSIONS = 5


def scores_too_old(sessions_after: Optional[int], limit: int = MAX_SESSIONS_BEHIND) -> Optional[str]:
    """Why orders should wait because the model's scores miss completed sessions, or None. `sessions_after` is the number of completed
    sessions after the report's as-of date; None means it could not be determined, which is not a pass: seven nightly runs published the
    same 6 Nov scores while 96 to 147 orders a day were placed on them (13 Nov 2026)."""
    if sessions_after is None:
        return ("the model's score date could not be read: no factor report could be read (neither the live one, which expires 3 days after the last "
                "published run, nor the stored copy), or its date is missing or unreadable")
    if sessions_after >= limit:
        return f"model scores are {sessions_after} completed sessions behind"
    return None


__all__ = ["MAX_SESSIONS_BEHIND", "scores_too_old", "weekdays_between", "B1_LONG", "B1_SHORT_MAX", "REBALANCE_SESSIONS", "b1_book", "rebalance_due", "INDEX_FUNDS", "MIN_ORDER_USD", "Plan", "plan_orders", "without_unshortable", "target_shares", "target_weights", "unplaced",
           "whole_share_leg", "alert_risk_weights", "cap_weights", "execution_halt", "limit_price", "liquidity_capped", "picks_only",
           "safety_halts", "benchmark_series", "usable_account_value", "ALERT_WEIGHT_SESSIONS", "MAX_BALANCE_CUT", "active_risk_weights", "balance_legs", "without_growth", "shortfall_ratio"]
