"""
shared/utils/corpjet_osint.py

Corporate-Jet M&A, Activist & HQ Convergence Detector.

Tracks arrival/departure transitions (altitude < 1,500 ft + ground speed < 60 kts
inside airport polygons) STRICTLY for ticker-mapped corporate jets and flags:
  1. HQ-to-Target Convergence: Company A's corporate jet landing within 30 km of
     Company B's HQ (excluding A's own hubs and any routine destination seen >= 3
     times in the prior 180 days), elevated when >= 2 visits occur within 21 days
     or alongside a financial-hub / activist visit (Omaha, Teterboro, San Jose,
     Bentonville).
  2. Multi-Bidder Airport Cluster: >= 2 unrelated acquirer/PE corporate jets
     converging at the same small regional airport near a listed target within 72h.

Every anomaly carries immutable provenance (ICAO24, tail, airport ICAO, arrival
timestamp, owner-resolution confidence, Admiralty C3 provenance, and SHA-256
EvidenceChain) and feeds the daily trial feature `osint_corpjet_cluster_21d`.
"""
from __future__ import annotations

import math
from collections import defaultdict
from dataclasses import asdict, dataclass
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

from shared.utils.equities import asset_class
from shared.utils.osint_provenance import EvidenceChain, grade_osint_event

ARRIVAL_MAX_ALT_FT = 1500.0
ARRIVAL_MAX_ALT_M = ARRIVAL_MAX_ALT_FT * 0.3048  # 457.2 m
ARRIVAL_MAX_SPEED_KTS = 60.0
ARRIVAL_MAX_SPEED_MS = ARRIVAL_MAX_SPEED_KTS * 0.514444  # 30.8667 m/s
AIRPORT_RADIUS_KM = 8.0
HQ_PROXIMITY_KM = 30.0
ROUTINE_LOOKBACK_DAYS = 180
ROUTINE_MIN_VISITS = 3
CONVERGENCE_WINDOW_DAYS = 21
MULTI_BIDDER_WINDOW_HOURS = 72


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    r = 6371.0088
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp = math.radians(lat2 - lat1)
    dl = math.radians(lon2 - lon1)
    a = math.sin(dp / 2.0) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2.0) ** 2
    return 2.0 * r * math.asin(min(1.0, math.sqrt(a)))


@dataclass(frozen=True)
class AirportNode:
    icao: str
    name: str
    lat: float
    lon: float
    is_financial_hub: bool = False
    is_small_regional: bool = False
    radius_km: float = AIRPORT_RADIUS_KM


@dataclass(frozen=True)
class CompanyHQ:
    ticker: str
    company: str
    lat: float
    lon: float
    hub_airports: Tuple[str, ...] = ()


# Curated airports (financial hubs + major regional corporate-jet fields)
DEFAULT_AIRPORTS: Dict[str, AirportNode] = {
    "KOMA": AirportNode("KOMA", "Eppley Airfield (Omaha)", 41.3032, -95.8941, is_financial_hub=True),
    "KTEB": AirportNode("KTEB", "Teterboro (NYC Financial Hub)", 40.8501, -74.0608, is_financial_hub=True),
    "KSJC": AirportNode("KSJC", "San Jose (Silicon Valley / Menlo Park)", 37.3626, -121.9290, is_financial_hub=True),
    "KXNA": AirportNode("KXNA", "Northwest Arkansas (Bentonville)", 36.2819, -94.3068, is_financial_hub=True, is_small_regional=True),
    "KHPN": AirportNode("KHPN", "Westchester County (Greenwich/CT)", 41.0670, -73.7076, is_financial_hub=True),
    "KAUS": AirportNode("KAUS", "Austin-Bergstrom", 30.1945, -97.6699),
    "KHOU": AirportNode("KHOU", "Houston Hobby", 29.6454, -95.2789),
    "KIAH": AirportNode("KIAH", "Houston Intercontinental", 29.9844, -95.3414),
    "KMAF": AirportNode("KMAF", "Midland International (Permian Basin)", 31.9425, -102.2019, is_small_regional=True),
    "KSNA": AirportNode("KSNA", "John Wayne / Orange County", 33.6757, -117.8682),
    "KBED": AirportNode("KBED", "Hanscom Field (Boston Biotech)", 42.4700, -71.2890, is_small_regional=True),
    "KIND": AirportNode("KIND", "Indianapolis (Eli Lilly HQ)", 39.7173, -86.2944),
    "KILG": AirportNode("KILG", "Wilmington DE (Corporate/M&A)", 39.6787, -75.6065, is_small_regional=True),
    "KPAO": AirportNode("KPAO", "Palo Alto", 37.4611, -122.1150, is_small_regional=True),
    "KSDL": AirportNode("KSDL", "Scottsdale Regional", 33.6229, -111.9105, is_small_regional=True),
}

DEFAULT_COMPANY_HQS: Dict[str, CompanyHQ] = {
    "NVDA": CompanyHQ("NVDA", "NVIDIA", 37.3708, -121.9675, hub_airports=("KSJC", "KPAO")),
    "AAPL": CompanyHQ("AAPL", "Apple", 37.3346, -122.0090, hub_airports=("KSJC",)),
    "TSLA": CompanyHQ("TSLA", "Tesla", 30.2223, -97.6171, hub_airports=("KAUS",)),
    "XOM": CompanyHQ("XOM", "Exxon Mobil", 30.0897, -95.4426, hub_airports=("KIAH", "KHOU")),
    "CVX": CompanyHQ("CVX", "Chevron", 29.7574, -95.3651, hub_airports=("KHOU", "KIAH")),
    "OXY": CompanyHQ("OXY", "Occidental Petroleum", 29.7330, -95.4290, hub_airports=("KHOU", "KIAH")),
    "PXD": CompanyHQ("PXD", "Permian Target Corp", 31.9973, -102.0779, hub_airports=("KMAF",)),
    "FANG": CompanyHQ("FANG", "Diamondback Energy", 31.9973, -102.0779, hub_airports=("KMAF",)),
    "WMT": CompanyHQ("WMT", "Walmart", 36.3659, -94.2178, hub_airports=("KXNA",)),
    "BRK.B": CompanyHQ("BRK.B", "Berkshire Hathaway", 41.2572, -95.9656, hub_airports=("KOMA",)),
    "LLY": CompanyHQ("LLY", "Eli Lilly", 39.7568, -86.1538, hub_airports=("KIND",)),
    "VRTX": CompanyHQ("VRTX", "Vertex Pharmaceuticals", 42.3490, -71.0458, hub_airports=("KBED",)),
    "MRNA": CompanyHQ("MRNA", "Moderna", 42.3656, -71.0846, hub_airports=("KBED",)),
}


@dataclass(frozen=True)
class JetArrivalEvent:
    icao24: str
    tail: str
    owner_ticker: str
    owner_confidence: float
    airport_icao: str
    arrived_at: datetime
    lat: float
    lon: float
    altitude_ft: float
    speed_kts: float


@dataclass(frozen=True)
class CorpJetAnomaly:
    anomaly_type: str  # "hq_to_target_convergence" | "multi_bidder_cluster"
    owner_tickers: Tuple[str, ...]
    target_ticker: str
    airport_icao: str
    arrived_at: str
    icao24s: Tuple[str, ...]
    tails: Tuple[str, ...]
    owner_confidence: float
    visit_count_21d: int
    financial_hub_correlated: bool
    convergence_score: float
    summary: str
    admiralty_provenance: Dict[str, Any]
    evidence_chain: Dict[str, Any]

    def as_dict(self) -> Dict[str, Any]:
        return asdict(self)


def _to_utc(ts: Any) -> datetime:
    if isinstance(ts, datetime):
        return ts if ts.tzinfo is not None else ts.replace(tzinfo=timezone.utc)
    if isinstance(ts, (int, float)):
        return datetime.fromtimestamp(float(ts), tz=timezone.utc)
    text = str(ts).strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    dt = datetime.fromisoformat(text)
    return dt if dt.tzinfo is not None else dt.replace(tzinfo=timezone.utc)


class CorporateJetTracker:
    """Stateful arrival/departure detector + non-routine M&A / activist convergence engine."""

    def __init__(
        self,
        *,
        airports: Optional[Mapping[str, AirportNode]] = None,
        company_hqs: Optional[Mapping[str, CompanyHQ]] = None,
    ) -> None:
        self.airports: Dict[str, AirportNode] = dict(DEFAULT_AIRPORTS)
        if airports:
            self.airports.update(airports)
        self.company_hqs: Dict[str, CompanyHQ] = dict(DEFAULT_COMPANY_HQS)
        if company_hqs:
            self.company_hqs.update(company_hqs)

        # icao24 -> was_airborne bool
        self._airborne_state: Dict[str, bool] = {}
        # owner_ticker -> list of JetArrivalEvent
        self._owner_history: Dict[str, List[JetArrivalEvent]] = defaultdict(list)
        # airport_icao -> list of JetArrivalEvent
        self._airport_history: Dict[str, List[JetArrivalEvent]] = defaultdict(list)

    def nearest_airport(self, lat: float, lon: float) -> Optional[AirportNode]:
        best: Optional[AirportNode] = None
        best_dist = float("inf")
        for ap in self.airports.values():
            d = haversine_km(lat, lon, ap.lat, ap.lon)
            if d <= ap.radius_km and d < best_dist:
                best = ap
                best_dist = d
        return best

    def nearby_targets(self, airport: AirportNode, *, exclude_ticker: str = "") -> List[CompanyHQ]:
        out: List[CompanyHQ] = []
        for hq in self.company_hqs.values():
            if hq.ticker == exclude_ticker:
                continue
            if asset_class(hq.ticker) is None:
                continue
            if haversine_km(airport.lat, airport.lon, hq.lat, hq.lon) <= HQ_PROXIMITY_KM:
                out.append(hq)
        return out

    def is_routine_destination(self, owner_ticker: str, airport_icao: str, as_of: datetime) -> bool:
        """True if `airport_icao` is owner's own hub or visited >= 3 times in prior 180 days."""
        hq = self.company_hqs.get(owner_ticker)
        if hq and airport_icao in hq.hub_airports:
            return True
        lo = as_of - timedelta(days=ROUTINE_LOOKBACK_DAYS)
        prior_visits = [
            ev for ev in self._owner_history.get(owner_ticker, ())
            if ev.airport_icao == airport_icao and lo <= ev.arrived_at < as_of
        ]
        return len(prior_visits) >= ROUTINE_MIN_VISITS

    def record_historical_visit(self, arrival: JetArrivalEvent) -> None:
        """Seed prior visit history (for 180d routine-destination filtering or replay)."""
        self._owner_history[arrival.owner_ticker].append(arrival)
        self._airport_history[arrival.airport_icao].append(arrival)

    def observe_fix(
        self,
        *,
        icao24: str,
        tail: str,
        owner_ticker: Optional[str],
        owner_confidence: float,
        lat: float,
        lon: float,
        altitude_m: Optional[float],
        velocity_ms: Optional[float],
        timestamp: Any,
        on_ground: bool = False,
    ) -> List[CorpJetAnomaly]:
        """Process one ADS-B fix for a ticker-mapped corporate jet; return anomalies on arrival transitions."""
        if not owner_ticker or asset_class(owner_ticker) is None:
            return []
        ticker = owner_ticker.strip().upper()
        hex_id = str(icao24 or "").strip().lower()
        ts = _to_utc(timestamp)

        alt_m = float(altitude_m) if altitude_m is not None else (0.0 if on_ground else 10_000.0)
        spd_ms = float(velocity_ms) if velocity_ms is not None else (0.0 if on_ground else 200.0)
        is_low_and_slow = on_ground or (alt_m < ARRIVAL_MAX_ALT_M and spd_ms < ARRIVAL_MAX_SPEED_MS)

        # A jet first seen already on the ground (a restart, a gap) was not seen to arrive.
        was_airborne = self._airborne_state.get(hex_id, False)
        if not is_low_and_slow:
            self._airborne_state[hex_id] = True
            return []

        # Transition from airborne -> low & slow near an airport = verified arrival
        if not was_airborne:
            self._airborne_state[hex_id] = False
            return []

        airport = self.nearest_airport(lat, lon)
        if airport is None:
            return []

        self._airborne_state[hex_id] = False
        arrival = JetArrivalEvent(
            icao24=hex_id,
            tail=str(tail or hex_id).upper(),
            owner_ticker=ticker,
            owner_confidence=round(float(owner_confidence), 3),
            airport_icao=airport.icao,
            arrived_at=ts,
            lat=lat,
            lon=lon,
            altitude_ft=round(alt_m / 0.3048, 1),
            speed_kts=round(spd_ms / 0.514444, 1),
        )
        return self.evaluate_arrival(arrival)

    def evaluate_arrival(self, arrival: JetArrivalEvent) -> List[CorpJetAnomaly]:
        """Evaluate a verified arrival transition for HQ-to-target and multi-bidder anomalies."""
        airport = self.airports.get(arrival.airport_icao)
        if airport is None:
            return []

        routine = self.is_routine_destination(arrival.owner_ticker, arrival.airport_icao, arrival.arrived_at)

        # Record arrival AFTER computing prior-180d routine check; nothing reads a visit older than that lookback
        self.record_historical_visit(arrival)
        oldest = arrival.arrived_at - timedelta(days=ROUTINE_LOOKBACK_DAYS)
        for history, key in ((self._owner_history, arrival.owner_ticker), (self._airport_history, arrival.airport_icao)):
            history[key] = [ev for ev in history[key] if ev.arrived_at >= oldest]

        if routine:
            return []

        anomalies: List[CorpJetAnomaly] = []
        targets = self.nearby_targets(airport, exclude_ticker=arrival.owner_ticker)
        if not targets:
            return []

        win_21d = arrival.arrived_at - timedelta(days=CONVERGENCE_WINDOW_DAYS)
        recent_owner_visits = [
            ev for ev in self._owner_history[arrival.owner_ticker]
            if win_21d <= ev.arrived_at <= arrival.arrived_at
        ]
        visits_here_21d = sum(1 for ev in recent_owner_visits if ev.airport_icao == arrival.airport_icao)
        fin_hub_correlated = any(
            self.airports.get(ev.airport_icao) and self.airports[ev.airport_icao].is_financial_hub
            for ev in recent_owner_visits
        )

        # 1. HQ-to-Target Convergence
        for tgt in targets:
            score = 1.0
            if visits_here_21d >= 2:
                score += 1.0 + 0.5 * (visits_here_21d - 2)
            if fin_hub_correlated:
                score += 0.75
            grade = grade_osint_event(
                "adsb_corpjet",
                observed_at=arrival.arrived_at,
                primary_ref=f"corpjet:{arrival.icao24}:{arrival.airport_icao}:{arrival.arrived_at.date().isoformat()}",
            )
            chain = EvidenceChain(alert_id=f"corpjet-hq-{arrival.owner_ticker}-{tgt.ticker}-{arrival.arrived_at.strftime('%Y%m%d')}")
            chain.append(
                kind="primary_source",
                source="adsb_corpjet",
                ref_id=f"{arrival.icao24}/{arrival.tail}@{arrival.airport_icao}",
                summary=f"{arrival.owner_ticker} corporate jet ({arrival.tail}) landed at {arrival.airport_icao} within 30km of {tgt.ticker} HQ",
                grade=grade,
                observed_at=arrival.arrived_at,
                metadata={"owner_confidence": arrival.owner_confidence, "visits_21d": visits_here_21d, "fin_hub": fin_hub_correlated},
            )
            anomalies.append(
                CorpJetAnomaly(
                    anomaly_type="hq_to_target_convergence",
                    owner_tickers=(arrival.owner_ticker,),
                    target_ticker=tgt.ticker,
                    airport_icao=arrival.airport_icao,
                    arrived_at=arrival.arrived_at.isoformat(),
                    icao24s=(arrival.icao24,),
                    tails=(arrival.tail,),
                    owner_confidence=arrival.owner_confidence,
                    visit_count_21d=visits_here_21d,
                    financial_hub_correlated=fin_hub_correlated,
                    convergence_score=round(score, 3),
                    summary=(
                        f"{arrival.owner_ticker} jet ({arrival.tail}) non-routine arrival at {arrival.airport_icao} "
                        f"near {tgt.ticker} HQ ({visits_here_21d} visit(s)/21d"
                        f"{', fin-hub linked' if fin_hub_correlated else ''})"
                    ),
                    admiralty_provenance=grade.as_dict(),
                    evidence_chain=chain.as_explainability_payload(),
                )
            )

        # 2. Multi-Bidder Airport Cluster (>= 2 unrelated acquirer/PE jets at small regional airport within 72h)
        if airport.is_small_regional:
            win_72h = arrival.arrived_at - timedelta(hours=MULTI_BIDDER_WINDOW_HOURS)
            recent_here = [
                ev for ev in self._airport_history[arrival.airport_icao]
                if win_72h <= ev.arrived_at <= arrival.arrived_at
                and not self.is_routine_destination(ev.owner_ticker, arrival.airport_icao, ev.arrived_at)
            ]
            distinct_owners = sorted({ev.owner_ticker for ev in recent_here})
            if len(distinct_owners) >= 2:
                distinct_icaos = tuple(sorted({ev.icao24 for ev in recent_here}))
                distinct_tails = tuple(sorted({ev.tail for ev in recent_here}))
                avg_conf = sum(ev.owner_confidence for ev in recent_here) / len(recent_here)
                for tgt in targets:
                    if tgt.ticker in distinct_owners:
                        continue
                    grade = grade_osint_event(
                        "adsb_corpjet",
                        observed_at=arrival.arrived_at,
                        corroborating_sources=[f"owner:{o}" for o in distinct_owners[1:]],
                        primary_ref=f"cluster:{arrival.airport_icao}:{arrival.arrived_at.date().isoformat()}",
                    )
                    chain = EvidenceChain(alert_id=f"corpjet-cluster-{tgt.ticker}-{arrival.airport_icao}-{arrival.arrived_at.strftime('%Y%m%d')}")
                    chain.append(
                        kind="primary_source",
                        source="adsb_corpjet",
                        ref_id=f"{arrival.airport_icao}:{'+'.join(distinct_owners)}",
                        summary=f"{len(distinct_owners)} unrelated corporate jets ({', '.join(distinct_owners)}) converged at {arrival.airport_icao} near {tgt.ticker} within 72h",
                        grade=grade,
                        observed_at=arrival.arrived_at,
                    )
                    anomalies.append(
                        CorpJetAnomaly(
                            anomaly_type="multi_bidder_cluster",
                            owner_tickers=tuple(distinct_owners),
                            target_ticker=tgt.ticker,
                            airport_icao=arrival.airport_icao,
                            arrived_at=arrival.arrived_at.isoformat(),
                            icao24s=distinct_icaos,
                            tails=distinct_tails,
                            owner_confidence=round(avg_conf, 3),
                            visit_count_21d=len(distinct_owners),
                            financial_hub_correlated=fin_hub_correlated,
                            convergence_score=round(1.5 * len(distinct_owners), 3),
                            summary=(
                                f"Multi-bidder cluster at {arrival.airport_icao} near {tgt.ticker}: "
                                f"{', '.join(distinct_owners)} within 72h"
                            ),
                            admiralty_provenance=grade.as_dict(),
                            evidence_chain=chain.as_explainability_payload(),
                        )
                    )

        return anomalies


def corpjet_feature_rows(
    anomalies: Sequence[CorpJetAnomaly],
    grid: Sequence[date],
) -> List[Tuple[str, date, str, float]]:
    """Convert corporate-jet anomalies into point-in-time `osint_corpjet_cluster_21d` rows for `stock_features_daily`."""
    from shared.utils.osint_features import build_osint_feature_rows

    events = [
        {
            "family": "corpjet_cluster",
            "ticker": a.target_ticker,
            "convergence_score": a.convergence_score,
            "routine": False,
            "occurred_at": a.arrived_at,
        }
        for a in anomalies
        if asset_class(a.target_ticker) is not None
    ]
    return build_osint_feature_rows(events, grid)


__all__ = [
    "AIRPORT_RADIUS_KM",
    "ARRIVAL_MAX_ALT_FT",
    "ARRIVAL_MAX_SPEED_KTS",
    "AirportNode",
    "CONVERGENCE_WINDOW_DAYS",
    "CompanyHQ",
    "CorpJetAnomaly",
    "CorporateJetTracker",
    "DEFAULT_AIRPORTS",
    "DEFAULT_COMPANY_HQS",
    "HQ_PROXIMITY_KM",
    "JetArrivalEvent",
    "MULTI_BIDDER_WINDOW_HOURS",
    "ROUTINE_LOOKBACK_DAYS",
    "ROUTINE_MIN_VISITS",
    "corpjet_feature_rows",
    "haversine_km",
]
