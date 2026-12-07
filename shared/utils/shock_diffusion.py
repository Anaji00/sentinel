"""
shared/utils/shock_diffusion.py

Damped multi-hop propagation of a shock along measured links:

    S = sum_{k=1..3} (gamma W)^k dx

dx holds the shocked names' realised moves, W the directed link weights (source -> target, signed), gamma the damping
per hop. The result is what each linked name's price *should* have absorbed by now if the link carries information;
a catch-up signal is the part it has not yet absorbed.

Links come from three places and each keeps its provenance, so a signal can say where it came from and be audited:
  customer_link   a customer named in the supplier's 10-K (customer's move reaches the supplier; weight = share of
                  revenue, Cohen & Frazzini 2008)
  commodity_link  a commodity series the company's economics depend on (series move reaches the ticker; weight =
                  signed exposure)
  peer_of         a measured return co-movement edge from the Neo4j graph (services/correlation/peer_graph.py)

Incoming weight at a name is normalised to at most 1 before damping, so a name with many links cannot be pushed past
the sum of what it is linked to, and the three-term series is bounded by gamma + gamma^2 + gamma^3 of the largest
shock. Nothing here is calibrated: gamma and the thresholds are defaults for a record-only signal. No emitted signal
without a link, a source move and the name's own realised move; missing is skipped, never zero.

Pure: no I/O.
"""
from __future__ import annotations

import math
from dataclasses import dataclass
from datetime import date
from typing import Dict, Iterable, List, Mapping, Sequence, Tuple

DEFAULT_GAMMA = 0.5
MAX_HOPS = 3
MIN_IMPLIED = 0.005          # 0.5% implied move before a name is worth a signal
MIN_GAP = 0.003              # and at least this much of it still outstanding
MAX_PATHS = 3


@dataclass(frozen=True)
class Link:
    src: str
    dst: str
    weight: float                       # signed; |weight| in (0, 1] after construction
    kind: str                           # "customer_link" | "commodity_link" | "peer_of"
    provenance: str                     # a filing date, a series name, a measurement window


@dataclass(frozen=True)
class Contribution:
    path: Tuple[str, ...]               # source ... target, k+1 names
    value: float
    kinds: Tuple[str, ...]
    provenance: Tuple[str, ...]


@dataclass(frozen=True)
class CatchUp:
    ticker: str
    implied: float                      # S for the name
    realized: float                     # its own move over the same window
    gap: float                          # implied - realized: what is outstanding
    hops: int                           # hops of the strongest contribution
    contributions: Tuple[Contribution, ...]


def customer_links(links: Mapping[str, Sequence[Tuple[date, str, float]]], day: date) -> List[Link]:
    """Links from customer_links rows ({supplier: [(filed, customer, pct)]}), latest filing on or before `day`.
    A customer's move reaches its supplier, weighted by the share of revenue (percent, 10 when unstated)."""
    out: List[Link] = []
    for supplier, rows in links.items():
        filed = [f for f, _, _ in rows if f <= day]
        if not filed:
            continue
        latest = max(filed)
        for f, cust, pct in rows:
            if f == latest and cust and cust != supplier:
                w = (pct if pct and pct > 0 else 10.0) / 100.0
                out.append(Link(cust, supplier, min(1.0, w), "customer_link", f"10-K filed {latest.isoformat()}"))
    return out


def commodity_links(exposures: Mapping[str, Sequence[Tuple[str, float]]]) -> List[Link]:
    """Links from {ticker: [(series, signed exposure)]}; the series is the source node, named `cmdty:<series>`."""
    out: List[Link] = []
    for ticker, rows in exposures.items():
        for series, e in rows:
            if math.isfinite(e) and e != 0:
                out.append(Link(f"cmdty:{series}", ticker, max(-1.0, min(1.0, e)), "commodity_link",
                                f"series {series}"))
    return out


def peer_links(rows: Iterable[Tuple[str, str, float, str]]) -> List[Link]:
    """Links from (source, target, correlation, window) PEER_OF rows, both directions: a peer edge is symmetric."""
    out: List[Link] = []
    for a, b, rho, window in rows:
        if a and b and a != b and math.isfinite(rho) and rho != 0:
            w = max(-1.0, min(1.0, rho))
            out.append(Link(a, b, w, "peer_of", window))
            out.append(Link(b, a, w, "peer_of", window))
    return out


def _normalised(links: Sequence[Link]) -> Dict[str, List[Link]]:
    """Links grouped by target, with incoming |weight| scaled down to sum to at most 1."""
    by_dst: Dict[str, List[Link]] = {}
    for l in links:
        if math.isfinite(l.weight) and l.weight != 0 and l.src != l.dst:
            by_dst.setdefault(l.dst, []).append(l)
    out: Dict[str, List[Link]] = {}
    for dst, ls in by_dst.items():
        total = sum(abs(l.weight) for l in ls)
        scale = 1.0 / total if total > 1.0 else 1.0
        out[dst] = [Link(l.src, l.dst, l.weight * scale, l.kind, l.provenance) for l in ls]
    return out


def propagate(links: Sequence[Link], shock: Mapping[str, float], gamma: float = DEFAULT_GAMMA,
              hops: int = MAX_HOPS) -> Dict[str, Tuple[float, List[Contribution]]]:
    """S per name and the contributing paths, strongest first (at most MAX_PATHS). The shocked names themselves are
    included only if a path leads back to them (a loop); their own move is not an effect of the network."""
    g_raw = float(gamma) if (gamma is not None and math.isfinite(float(gamma))) else DEFAULT_GAMMA
    g = max(0.0, min(0.95, g_raw))
    hops = max(1, min(MAX_HOPS, int(hops)))
    inbound = _normalised(links)
    outbound: Dict[str, List[Link]] = {}
    for ls in inbound.values():
        for l in ls:
            outbound.setdefault(l.src, []).append(l)
    # frontier: node -> list of (value, path, kinds, provenance) arriving at that hop
    frontier: Dict[str, List[Contribution]] = {
        n: [Contribution((n,), float(v), (), ())] for n, v in shock.items() if isinstance(v, (int, float))
        and math.isfinite(v) and v != 0
    }
    total: Dict[str, float] = {}
    paths: Dict[str, List[Contribution]] = {}
    for _ in range(hops):
        nxt: Dict[str, List[Contribution]] = {}
        for node, cs in frontier.items():
            for l in outbound.get(node, ()):
                for c in cs:
                    v = g * l.weight * c.value
                    if v == 0.0:
                        continue
                    nxt.setdefault(l.dst, []).append(Contribution(c.path + (l.dst,), v, c.kinds + (l.kind,),
                                                                  c.provenance + (l.provenance,)))
        for node, cs in nxt.items():
            total[node] = total.get(node, 0.0) + sum(c.value for c in cs)
            paths.setdefault(node, []).extend(cs)
        # bound the frontier: keep the strongest few paths per node so loops cannot grow it without limit
        frontier = {n: sorted(cs, key=lambda c: abs(c.value), reverse=True)[:MAX_PATHS * 2] for n, cs in nxt.items()}
    return {n: (v, sorted(paths[n], key=lambda c: abs(c.value), reverse=True)[:MAX_PATHS]) for n, v in total.items()}


def catch_up_signals(links: Sequence[Link], shock: Mapping[str, float], realized: Mapping[str, float],
                     gamma: float = DEFAULT_GAMMA, min_implied: float = MIN_IMPLIED,
                     min_gap: float = MIN_GAP) -> List[CatchUp]:
    """Names whose implied move is large, whose own move since is known, and who have absorbed less than it implies
    in the same direction. Largest outstanding gap first. Names without a realised move are skipped."""
    out: List[CatchUp] = []
    for name, (implied, contribs) in propagate(links, shock, gamma).items():
        if name.startswith("cmdty:") or name in shock:
            continue
        r = realized.get(name)
        if r is None or not math.isfinite(r) or abs(implied) < min_implied:
            continue
        gap = implied - r
        if gap * implied <= 0 or abs(gap) < min_gap:
            continue
        out.append(CatchUp(name, implied, r, gap, len(contribs[0].path) - 1 if contribs else 0, tuple(contribs)))
    return sorted(out, key=lambda s: abs(s.gap), reverse=True)


def provenance_record(s: CatchUp) -> Dict[str, object]:
    """A JSON-able record of a signal with every path, link kind and source, for the shadow ledger or an alert body."""
    return {
        "ticker": s.ticker, "implied": round(s.implied, 6), "realized": round(s.realized, 6),
        "gap": round(s.gap, 6), "hops": s.hops,
        "paths": [{"path": list(c.path), "value": round(c.value, 6), "kinds": list(c.kinds),
                   "provenance": list(c.provenance)} for c in s.contributions],
    }


__all__ = ["CatchUp", "Contribution", "DEFAULT_GAMMA", "Link", "catch_up_signals", "commodity_links",
           "customer_links", "peer_links", "propagate", "provenance_record"]
