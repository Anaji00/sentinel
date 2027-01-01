"""Which prediction-market money is worth calling big: trades joined into orders, and a day's flow into one market. Pure; no I/O.

Of 4,828 "Big bet" headlines in the 24 hours to 31 December 2026, 91% were bets on the next minutes or days of bitcoin and ether, the median was $13, and
$5,690 put into one market in 30 pieces was not seen as one bet. So the money is counted over the trades that came together, on an outcome still open.
"""
from __future__ import annotations

import re
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Deque, Dict, List, Mapping, Optional, Tuple

from shared.utils import bet_words, market_odds

MIN_ORDER_USD = 1_000.0         # a joined order under this is not a big bet
JOIN_GAP_SEC = 10.0             # trades on one side of one outcome, each this close to the last, are one order
MAX_ORDER_SEC = 120.0           # a market that never pauses still reports; its next trade begins a new order
LOWEST_ODDS, HIGHEST_ODDS = 0.05, 0.95      # outside these the outcome is all but settled
NEAR_DAYS = 31                  # a bet on a coin's price that ends within this repeats the price feed
MIRROR_SEC = 2.0
FLOW_HOURS = 24
FLOW_TAG = "bet_flow"           # the feed shows only the newest event with this tag for one side of one market
QUIET_TAG = "quiet_bet"         # a bet too small to matter: the feed leaves it out, every other reader still gets it

_COIN = re.compile(r"\b(bitcoin|btc|ethereum|eth|solana|xrp|dogecoin)\b")
_PRICE = re.compile(r"\b(updown|up or down|above|below|between|reach|dip|hit|price|close|closes)\b")
# A game's slug is league, side, side, date: "cricbbl-psc-mst-2026-12-26". 59 of the 120 newest orders of $1,000 or more in the count of 1 Jan 2027.
_MATCH = re.compile(r"^[a-z0-9]+-[a-z0-9]+-[a-z0-9]+-\d{4}-\d{2}-\d{2}(?:-|$)")


def _ends(value: Any) -> Optional[datetime]:
    try:
        end = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None
    return end if end.tzinfo else end.replace(tzinfo=timezone.utc)


def is_open(price: float) -> bool:
    return LOWEST_ODDS <= price <= HIGHEST_ODDS


def is_near_coin_bet(slug: str, question: str, ends: Any, now: datetime) -> bool:
    """A bet on where a coin's price will be within NEAR_DAYS. One with no readable end counts as near: most of them are."""
    text = f"{slug} {question}".lower().replace("-", " ")
    if not (_COIN.search(text) and _PRICE.search(text)):
        return False
    end = _ends(ends)
    return end is None or end - now <= timedelta(days=NEAR_DAYS)


def is_sports_match(slug: str) -> bool:
    return bool(_MATCH.match(slug.lower()))


@dataclass
class Order:
    """Trades that came together. It may be one trader's split order or several traders at once: the feed names nobody."""
    started: datetime
    last: datetime
    payload: Dict[str, Any]             # the newest trade's
    usd: float = 0.0
    shares: float = 0.0
    trades: int = 0

    def add(self, at: datetime, payload: Mapping[str, Any]) -> None:
        self.last, self.payload = at, dict(payload)
        self.usd += float(payload.get("notional_usd") or 0.0)
        self.shares += float(payload.get("size_shares") or 0.0)
        self.trades += 1

    @property
    def price(self) -> float:
        return round(self.usd / self.shares, 4) if self.shares > 0 else 0.0

    def big(self) -> bool:
        p = self.payload
        slug = str(p.get("market_slug") or "")
        return (self.usd >= MIN_ORDER_USD and is_open(self.price) and not is_sports_match(slug)
                and not is_near_coin_bet(slug, str(p.get("market_question") or ""), p.get("resolution_date"), self.last))

    def as_payload(self) -> Dict[str, Any]:
        """The newest trade's payload with the whole order's money, size and average price."""
        return {**self.payload, "notional_usd": self.usd, "size_shares": self.shares, "price": self.price, "joined_trades": self.trades}


@dataclass
class OrderJoiner:
    """Feed it every trade; `due` hands back the orders that have ended and are big."""
    _open: Dict[Tuple[str, str], Order] = field(default_factory=dict)
    _done: List[Order] = field(default_factory=list)
    _recent: Dict[Tuple[str, str], Deque[Tuple[datetime, str, float, float]]] = field(default_factory=dict)

    def add(self, at: datetime, payload: Mapping[str, Any]) -> None:
        asset = str(payload.get("asset_id") or "")
        if not asset or self._is_mirror(at, asset, payload):
            return
        key = (asset, bet_words.taker_side(payload.get("side")) or "")
        order = self._open.get(key)
        if order and ((at - order.last).total_seconds() > JOIN_GAP_SEC or (at - order.started).total_seconds() > MAX_ORDER_SEC):
            self._done.append(self._open.pop(key))
            order = None
        if order is None:
            order = self._open[key] = Order(started=at, last=at, payload={})
        order.add(at, payload)

    def _is_mirror(self, at: datetime, asset: str, payload: Mapping[str, Any]) -> bool:
        """A buyer of YES matched with a buyer of NO is one trade that the venue reports on both tokens. The first report is kept."""
        slug, question = str(payload.get("market_slug") or ""), str(payload.get("market_question") or "")
        if not slug:
            return False
        shares, price = float(payload.get("size_shares") or 0.0), float(payload.get("price") or 0.0)
        recent = self._recent.setdefault((slug, question), deque())
        while recent and (at - recent[0][0]).total_seconds() > MIRROR_SEC:
            recent.popleft()
        twin = next((r for r in recent if r[1] != asset and abs(r[2] - shares) < 0.01 and abs(r[3] + price - 1.0) < 0.0101), None)
        if twin is not None:
            recent.remove(twin)
            return True
        recent.append((at, asset, shares, price))
        return False

    def due(self, now: datetime) -> List[Order]:
        for key in [k for k, o in self._open.items() if (now - o.last).total_seconds() > JOIN_GAP_SEC]:
            self._done.append(self._open.pop(key))
        for market in [m for m, r in self._recent.items() if not r or (now - r[-1][0]).total_seconds() > MIRROR_SEC]:
            del self._recent[market]
        done, self._done = self._done, []
        return [o for o in done if o.big()]


def single_trade(slug: str, question: str, ends: Any, now: datetime, delta_p: float, market_volume: float, score: float,
                 z_prob: float) -> Tuple[float, float, float]:
    """(score, z_vol, z_prob) of one trade once orders carry the money: it counts only for a real move in the odds of a well-traded market."""
    moved = abs(delta_p) >= bet_words.REAL_SHIFT and market_volume >= market_odds.MIN_VOLUME
    if moved and not is_sports_match(slug) and not is_near_coin_bet(slug, question, ends, now):
        return score, 0.0, z_prob
    return min(score, bet_words.SMALL_BET_SCORE), 0.0, 0.0


# One reading of a market's flow, kept under the event's id so that a message read twice counts once: "epoch seconds|dollars|odds".
def flow_entry(at: datetime, usd: float, odds: float) -> str:
    return f"{at.timestamp():.0f}|{usd:.2f}|{odds:.4f}"


@dataclass(frozen=True)
class Flow:
    usd: float
    entries: int
    first_odds: float
    last_odds: float


def flow_of(entries: Mapping[Any, Any], now: datetime) -> Tuple[Optional[Flow], List[str]]:
    """The last FLOW_HOURS of one market's entries, and the ids of those too old or unreadable to keep."""
    since, kept, stale = now.timestamp() - FLOW_HOURS * 3600, [], []
    for raw_id, raw in entries.items():
        entry_id = raw_id.decode() if isinstance(raw_id, bytes) else str(raw_id)
        try:
            at, usd, price = (float(x) for x in (raw.decode() if isinstance(raw, bytes) else str(raw)).split("|"))
        except ValueError:
            stale.append(entry_id)
            continue
        if at >= since:
            kept.append((at, usd, price))
        else:
            stale.append(entry_id)
    if not kept:
        return None, stale
    kept.sort()
    return Flow(sum(k[1] for k in kept), len(kept), kept[0][2], kept[-1][2]), stale


def odds_path(flow: Flow) -> str:
    first, last = bet_words.odds(flow.first_odds), bet_words.odds(flow.last_odds)
    return f"odds {first} to {last}" if first != last else f"odds steady at {last}"


def order_headline(backed: str, contract: str, side: Optional[str], usd: float, trades: int, price: float, flow: Optional[Flow]) -> str:
    what = {"BUY": "bet on", "SELL": "sale of"}.get(side or "", "trade in")
    pieces = f" in {trades} trades" if trades > 1 else ""
    day = f"; ${flow.usd:,.0f} in {flow.entries} orders over {FLOW_HOURS} hours, {odds_path(flow)}" if flow and flow.entries > 1 else ""
    return f"🐋 Big {what} {backed} for {contract}: ${usd:,.0f}{pieces} at {bet_words.odds(price)} odds{day} (Polymarket)"


def volume_headline(title: str, usd: float, flow: Optional[Flow]) -> str:
    day = f"; ${flow.usd:,.0f} over {FLOW_HOURS} hours, {odds_path(flow)}" if flow and flow.entries > 1 else ""
    return f"🐋 Large new volume on \"{title}\": ${usd:,.0f}{day} (Kalshi)"


def flow_key(source: str, market: str, *parts: str) -> str:
    return ":".join(["sentinel:prediction:flow", source, market, *(str(p) for p in parts if p)])


__all__ = ["FLOW_TAG", "QUIET_TAG", "FLOW_HOURS", "Flow", "Order", "OrderJoiner", "flow_entry", "flow_key", "flow_of", "is_near_coin_bet", "is_open",
           "is_sports_match", "order_headline",
           "single_trade", "volume_headline"]
