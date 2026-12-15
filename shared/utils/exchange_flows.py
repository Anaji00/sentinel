"""
shared/utils/exchange_flows.py

Bitcoin moving into and out of all exchanges in a day, from Coin Metrics' free community data. Pure.

It covers far more than the few exchange addresses the block reader can name, but only once a day, and the figures are marked
provisional. The community data is licensed for non-commercial use (CC BY-NC 4.0): check that before anything is sold on it.
"""
from __future__ import annotations

from typing import Any, Dict, List, Mapping, NamedTuple, Optional, Sequence

URL = "https://community-api.coinmetrics.io/v4/timeseries/asset-metrics"
SOURCE = "exchange_flows"
TAG = "exchange_netflow"
UNUSUAL_QUANTILE = 0.95          # a day's net flow beyond this share of the year before it is worth a headline
MIN_HISTORY = 90
HISTORY_DAYS = 366


class Day(NamedTuple):
    day: str
    inflow: float
    outflow: float

    @property
    def net(self) -> float:
        return self.inflow - self.outflow


def params(start: str) -> Dict[str, str]:
    return {"assets": "btc", "metrics": "FlowInExNtv,FlowOutExNtv", "frequency": "1d", "page_size": "1000", "start_time": start}


def parse(payload: Mapping[str, Any]) -> List[Day]:
    """The days that carry both figures, oldest first."""
    days: List[Day] = []
    for row in payload.get("data") or []:
        try:
            days.append(Day(str(row["time"])[:10], float(row["FlowInExNtv"]), float(row["FlowOutExNtv"])))
        except (KeyError, TypeError, ValueError):
            continue
    return sorted(days)


def threshold(days: Sequence[Day]) -> Optional[float]:
    """The net flow the newest day has to exceed, from the days before it; None with too little history."""
    before = sorted(abs(d.net) for d in days[:-1][-HISTORY_DAYS:])
    return before[int(len(before) * UNUSUAL_QUANTILE)] if len(before) >= MIN_HISTORY else None


def line(days: Sequence[Day]) -> str:
    d = days[-1]
    return (f"Bitcoin on all exchanges, {d.day}: {d.inflow:,.0f} BTC in, {d.outflow:,.0f} out, net {d.net:+,.0f} "
            "(Coin Metrics, provisional).")


def headline(days: Sequence[Day]) -> Optional[Dict[str, Any]]:
    """The newest day as an event, only when its net flow is unusual for the year before."""
    limit = threshold(days)
    if limit is None or abs(days[-1].net) <= limit:
        return None
    d = days[-1]
    way = "into" if d.net > 0 else "out of"
    return {
        "title": f"Unusually large Bitcoin flow {way} exchanges: net {abs(d.net):,.0f} BTC on {d.day}",
        "summary": f"{line(days)} Only one day in twenty moved more than {limit:,.0f} net in the year before. "
                   "It can be exchanges moving their own coins, so it is not by itself buying or selling.",
        "tags": ["crypto_news", "exposes:BTC", TAG, f"netflow_{'in' if d.net > 0 else 'out'}"],
    }
