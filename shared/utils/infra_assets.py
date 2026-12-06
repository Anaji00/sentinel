"""
shared/utils/infra_assets.py

Geo-Fenced Industrial Infrastructure & Chokepoint Asset Registry with
sub-millisecond spatial indexing (grid-cell hash buckets + bounding-box
prefilter + Haversine exact radius match).

Maps high-impact physical nodes (refineries, LNG terminals, Tier-1 mines,
semiconductor fab clusters, container ports, energy chokepoints) to:
  {asset_id, category, lat, lon, radius_km, iso3, operator_tickers,
   commodity_exposure, global_capacity_share_pct}

Every incoming NASA FIRMS thermal spike, USGS earthquake, ACLED strike, or
maritime chokepoint alert resolves deterministically to impacted equities,
commodities, and verified Phase 6 `OSINTExposure` weights.
"""
from __future__ import annotations

import json
import math
from collections import defaultdict
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

from shared.utils.corpjet_osint import haversine_km
from shared.utils.equities import asset_class

ASSETS_PATH = Path(__file__).resolve().parents[1] / "data" / "infra_assets.json"
DEFAULT_CELL_DEG = 2.0  # ~220 km spatial hash bucket


@dataclass(frozen=True)
class InfraAsset:
    asset_id: str
    name: str
    category: str  # refinery | lng_terminal | mine | semiconductor_fab | container_port | chokepoint
    lat: float
    lon: float
    radius_km: float
    iso3: str
    operator_tickers: Tuple[str, ...]
    commodity_exposure: Tuple[str, ...]
    global_capacity_share_pct: float

    def as_dict(self) -> Dict[str, Any]:
        return asdict(self)

    def to_osint_exposures(self, horizon: str = "5d") -> List[Dict[str, Any]]:
        """Emit Phase 6 verified exposure dicts (`capacity_share`, real listed tickers, valid horizon)."""
        share = min(1.0, max(0.01, self.global_capacity_share_pct / 100.0))
        out: List[Dict[str, Any]] = []
        for t in self.operator_tickers:
            sym = str(t).upper()
            if asset_class(sym) is not None:
                out.append({
                    "ticker": sym,
                    "capacity_share": round(share, 4),
                    "horizon": horizon,
                    "basis": f"infra_asset:{self.asset_id}",
                    "source_entity": self.asset_id,
                    "verified": True,
                })
        return out


@dataclass(frozen=True)
class AssetMatch:
    asset: InfraAsset
    distance_km: float

    def as_dict(self) -> Dict[str, Any]:
        return {
            **self.asset.as_dict(),
            "distance_km": round(self.distance_km, 2),
        }


def load_infra_assets(path: Optional[Path] = None) -> List[InfraAsset]:
    p = path or ASSETS_PATH
    if not p.exists():
        return []
    blob = json.loads(p.read_text(encoding="utf-8"))
    assets: List[InfraAsset] = []
    for raw in blob.get("assets") or []:
        assets.append(
            InfraAsset(
                asset_id=str(raw["asset_id"]),
                name=str(raw.get("name") or raw["asset_id"]),
                category=str(raw["category"]),
                lat=float(raw["lat"]),
                lon=float(raw["lon"]),
                radius_km=float(raw["radius_km"]),
                iso3=str(raw["iso3"]).upper(),
                operator_tickers=tuple(str(t).upper() for t in (raw.get("operator_tickers") or ())),
                commodity_exposure=tuple(str(c).upper() for c in (raw.get("commodity_exposure") or ())),
                global_capacity_share_pct=float(raw.get("global_capacity_share_pct", 0.0)),
            )
        )
    return assets


class SpatialAssetIndex:
    """Fast grid-cell spatial index for sub-millisecond point-to-infrastructure lookups."""

    def __init__(self, assets: Optional[Sequence[InfraAsset]] = None, *, cell_deg: float = DEFAULT_CELL_DEG) -> None:
        self.cell_deg = max(0.25, float(cell_deg))
        self.assets: List[InfraAsset] = list(assets) if assets is not None else load_infra_assets()
        self.by_id: Dict[str, InfraAsset] = {a.asset_id: a for a in self.assets}
        self._grid: Dict[Tuple[int, int], List[InfraAsset]] = defaultdict(list)
        for asset in self.assets:
            for cell in self._cells_for_circle(asset.lat, asset.lon, asset.radius_km):
                self._grid[cell].append(asset)

    def _cells_for_circle(self, lat: float, lon: float, radius_km: float) -> List[Tuple[int, int]]:
        dlat = radius_km / 111.0
        cos_lat = max(0.15, math.cos(math.radians(lat)))
        dlon = radius_km / (111.0 * cos_lat)
        lat_lo = math.floor((lat - dlat) / self.cell_deg)
        lat_hi = math.floor((lat + dlat) / self.cell_deg)
        lon_lo = math.floor((lon - dlon) / self.cell_deg)
        lon_hi = math.floor((lon + dlon) / self.cell_deg)
        return [
            (la, lo)
            for la in range(lat_lo, lat_hi + 1)
            for lo in range(lon_lo, lon_hi + 1)
        ]

    def query_point(
        self,
        lat: float,
        lon: float,
        *,
        extra_radius_km: float = 0.0,
        categories: Optional[Iterable[str]] = None,
    ) -> List[AssetMatch]:
        """Return all infrastructure assets covering `(lat, lon)` within `asset.radius_km + extra_radius_km`."""
        cat_set = {str(c).lower() for c in categories} if categories else None
        extra = max(0.0, float(extra_radius_km))
        search_cells = self._cells_for_circle(lat, lon, max(1.0, extra))
        candidates: Dict[str, InfraAsset] = {}
        for cell in search_cells:
            for asset in self._grid.get(cell, ()):
                candidates[asset.asset_id] = asset

        matches: List[AssetMatch] = []
        for asset in candidates.values():
            if cat_set and asset.category.lower() not in cat_set:
                continue
            dist = haversine_km(lat, lon, asset.lat, asset.lon)
            if dist <= (asset.radius_km + extra):
                matches.append(AssetMatch(asset=asset, distance_km=dist))
        matches.sort(key=lambda m: m.distance_km)
        return matches

    def resolve_impacts(
        self,
        lat: float,
        lon: float,
        *,
        extra_radius_km: float = 0.0,
        categories: Optional[Iterable[str]] = None,
        horizon: str = "5d",
    ) -> Dict[str, Any]:
        """Resolve a geographic event into impacted assets, equities, commodities, and verified OSINT exposures."""
        matches = self.query_point(lat, lon, extra_radius_km=extra_radius_km, categories=categories)
        tickers = sorted({t for m in matches for t in m.asset.operator_tickers if asset_class(t) is not None})
        commodities = sorted({c for m in matches for c in m.asset.commodity_exposure})
        exposures: List[Dict[str, Any]] = []
        for m in matches:
            exposures.extend(m.asset.to_osint_exposures(horizon=horizon))
        return {
            "assets": [m.as_dict() for m in matches],
            "impacted_tickers": tickers,
            "impacted_commodities": commodities,
            "osint_exposures": exposures,
            "max_capacity_share_pct": max((m.asset.global_capacity_share_pct for m in matches), default=0.0),
        }

    def assets_by_iso3(self, iso3: str) -> List[InfraAsset]:
        code = str(iso3 or "").strip().upper()
        return [a for a in self.assets if a.iso3 == code]


_DEFAULT_INDEX: Optional[SpatialAssetIndex] = None


def get_asset_index() -> SpatialAssetIndex:
    global _DEFAULT_INDEX
    if _DEFAULT_INDEX is None:
        _DEFAULT_INDEX = SpatialAssetIndex()
    return _DEFAULT_INDEX


__all__ = [
    "ASSETS_PATH",
    "AssetMatch",
    "InfraAsset",
    "SpatialAssetIndex",
    "get_asset_index",
    "load_infra_assets",
]
