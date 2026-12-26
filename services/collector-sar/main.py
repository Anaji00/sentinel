"""
services/collector-sar/main.py

Radar coverage for the chokepoints AIS cannot see.

Four of nine watched chokepoints have never returned an AIS message: Strait of
Hormuz, Bab-el-Mandeb, Suez Canal and the Gulf of Guinea. That is a property of
the data source rather than the configuration -- AISStream aggregates volunteer
terrestrial receivers, and the Persian Gulf and West Africa have none. Widening
the Hormuz box to include Bandar Abbas, Jebel Ali, Abu Dhabi and Fujairah
returned zero over twelve minutes, which disposes of the alternative theory.

Sentinel-1 is a radar satellite and does not care whether a vessel is
transmitting, so a ship running dark is visible to it and invisible to every AIS
source in existence. It augments AIS where AIS is blind and replaces it nowhere:
the constellation flies a six-day nominal revisit, so this is a periodic look
rather than a live feed.

Without CDSE credentials this service says what is missing and exits. That is a
supported state -- the platform ran without radar before and still does.
"""

import asyncio
import json
import logging
import os
import sys
from dataclasses import dataclass, replace
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Dict, List, Optional

import aiohttp
from dotenv import load_dotenv

# Same bootstrap as the sibling collectors, so this runs identically whether it
# is started by compose or by hand.
ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(Path(__file__).resolve().parent))
load_dotenv(ROOT / ".env")

from shared.kafka import SentinelProducer, Topics           # noqa: E402
from shared.models import RawEvent                          # noqa: E402
from shared.db import get_redis                             # noqa: E402
from shared.utils.chokepoints import (  # noqa: E402
    AIS_CELL_INDEX_SINCE_KEY, AIS_CELL_KEY, SAR_AIS_CHECK_AREAS,
    FIXED_STRUCTURE_MIN_PASSES,
    SAR_CELL_HISTORY_KEY, SAR_CELL_HISTORY_LEN, SAR_PASS_HISTORY_KEY, SAR_TERMINALS,
    TrafficReading, ais_cells_in_box, grid_key, likely_fixed_structure,
    record_and_assess,
)
from shared.utils.heartbeat import start_heartbeat_task     # noqa: E402
from shared.utils.collector_metrics import for_service as _collector_metrics  # noqa: E402
from shared.utils.shutdown import in_daemon_thread  # noqa: E402

from shared.utils.tasks import safe_create_task            # noqa: E402
from shared.utils.logging import setup_sentinel_logging
from shared.utils.port_zones import port_of                # noqa: E402
from shared.utils import collection_switches             # noqa: E402
from shared.utils.quiet_failures import dropped, swallowed          # noqa: E402
from shared.utils.radar_passes import RadarLogin, list_passes  # noqa: E402
from shared.utils.switches import set_on                   # noqa: E402
from feeds import GFW_EVENTS_SWITCH, fetch_gfw_infrastructure_mask, run_vessel_feeds  # noqa: E402
from sar_fusion import (                                    # noqa: E402
    FixedStructureMask,
    MIN_CELL_AIS_VESSELS_7D,
    evaluate_area_ais_coverage,
)
from sar_detection import (                                 # noqa: E402
    BLIND_CHOKEPOINTS, OPENEO_URL, VV_TARGET_THRESHOLD_DB,
    VV_TARGET_THRESHOLD_LINEAR, ChokepointReading,
    build_datacube, credentials, observation_window,
)

# Credential redaction rides on the shared handler.
#
# This called logging.basicConfig(), which installs a plain StreamHandler
# with no RedactingFilter -- so any credential appearing in an exception
# message reached stdout in clear. asyncpg and aioredis raise connection
# errors whose text embeds the full DSN, password included, and this
# service connects to both.
logger = setup_sentinel_logging("collector.sar", level=getattr(logging, os.getenv("LOG_LEVEL", "INFO")))

# One pass a day. The constellation revisits every six days, so polling faster
# spends credits re-reading the same acquisition.
POLL_INTERVAL_SEC = int(os.getenv("SAR_POLL_SECONDS", str(24 * 3600)))


def _connect():
    """An authenticated openEO connection, or None when unconfigured."""
    creds = credentials()
    if not creds:
        logger.warning(
            "CDSE credentials absent (CDSE_CLIENT_ID / CDSE_CLIENT_SECRET). "
            "Radar augmentation is off, so %s chokepoints stay AIS-blind: %s",
            len(BLIND_CHOKEPOINTS), ", ".join(BLIND_CHOKEPOINTS),
        )
        return None

    try:
        import openeo
    except ImportError:
        logger.error("openeo is not installed; radar augmentation cannot run.")
        return None

    client_id, client_secret = creds
    try:
        connection = openeo.connect(OPENEO_URL)
        connection.authenticate_oidc_client_credentials(
            client_id=client_id,
            client_secret=client_secret,
        )
        logger.info("Authenticated to Copernicus openEO at %s", OPENEO_URL)
        return connection
    except Exception as e:
        logger.error(f"Copernicus authentication failed: {e}")
        return None


def _polygon(bbox: dict) -> dict:
    return {
        "type": "Polygon",
        "coordinates": [[
            [bbox["west"], bbox["south"]],
            [bbox["east"], bbox["south"]],
            [bbox["east"], bbox["north"]],
            [bbox["west"], bbox["north"]],
            [bbox["west"], bbox["south"]],
        ]],
    }


# How many cells a chokepoint box is divided into, per axis.
#
# 6 gives 36 cells, and the cost of that is measured rather than assumed.
#
# Measured on Bab-el-Mandeb, one openEO execution each: 1 polygon 176.5s,
# 9 cells 113.2s, 36 cells 109.7s. Cost does not scale with geometry count --
# thirty-six cells came back faster than one polygon. Validated on the Strait
# of Hormuz, which is about seven times the area and is the one that matters:
#
#   gridded sum + count   1046.6s
#   today's ungridded     846.0s
#
# 24% more for a located answer, on a sweep that runs once a day. The grid
# found 35 of 36 cells carrying a return, with the densest at 0.320 against a
# box mean of 0.0179 -- a 25x spread, which is the whole point: one number for
# the box cannot tell the shipping lane from the empty water beside it.
#
# 0 disables it and restores the pre-grid behaviour exactly.
#
# An earlier revision of this comment said the grid had failed a 900-second
# budget and was probably unaffordable. That budget was set against a baseline
# of "about five minutes" inferred from the gaps between chokepoint timestamps
# in an old sweep -- which measure the second and third chokepoint, not the
# first -- so the grid was cut off seven per cent past the cost of the thing it
# replaces. The measurement above is what settled it, and it took one throwaway
# container: never this one, which is capped at 192MB and was OOM-killed
# mid-sweep by a probe loading a second copy of this module.
#
# At 6, a cell over Hormuz is roughly 65km: coarse for a ship, useful for a
# strait, since it separates the shipping lane from the anchorage from the
# empty water in a way one number for a 390km box cannot.
SAR_GRID_STEPS = int(os.getenv("SAR_GRID_STEPS", "6"))

# How long the gridded read may take before the scalar path takes over.
#
# The exception fallback below catches a backend that refuses the request. It
# does not catch one that accepts it and never answers, and that is the failure
# that matters here: this collector sweeps once a day, so a hung call does not
# retry -- it simply means no radar reading until someone restarts the service.
# Measured: the scalar pair takes 846s on Hormuz and the gridded pair 1046.6s,
# so 2700 is about two and a half times the observed cost -- room for a loaded
# backend without letting a hung request cost a day's reading.
SAR_GRID_TIMEOUT_SEC = int(os.getenv("SAR_GRID_TIMEOUT_SEC", "2700"))


class _GridDisabled(Exception):
    """SAR_GRID_STEPS is 0 or less: skip the grid, keep the scalar reading."""

# How long a cached grid stays current.
#
# Twelve days is twice the six-day nominal revisit, so a strait imaged at all in
# two cycles has an answer and one that has not expires instead of showing a
# fortnight-old pass as though it were now. The key itself is imported from
# shared.utils.chokepoints, beside the baseline key, so the writer here and the
# reader in the API cannot drift apart.
CHOKEPOINT_GRID_TTL_SEC = int(os.getenv("SAR_GRID_TTL_SEC", str(12 * 24 * 3600)))


def _grid_cells(bbox: dict, steps: int = None) -> list:
    """The box split into (steps x steps) cells, each with its centre.

    Returned as (centre_lat, centre_lon, polygon) so the caller can attach a
    position to each count without recomputing the geometry.
    """
    steps = steps or SAR_GRID_STEPS
    south, north = float(bbox["south"]), float(bbox["north"])
    west, east = float(bbox["west"]), float(bbox["east"])
    dlat = (north - south) / steps
    dlon = (east - west) / steps
    cells = []
    for i in range(steps):
        for j in range(steps):
            s0, n0 = south + i * dlat, south + (i + 1) * dlat
            w0, e0 = west + j * dlon, west + (j + 1) * dlon
            cells.append((
                round((s0 + n0) / 2.0, 5),
                round((w0 + e0) / 2.0, 5),
                {
                    "type": "Polygon",
                    "coordinates": [[
                        [w0, s0], [e0, s0], [e0, n0], [w0, n0], [w0, s0],
                    ]],
                },
            ))
    return cells


def _feature_collection(cells: list) -> dict:
    return {
        "type": "FeatureCollection",
        "features": [
            {"type": "Feature", "properties": {"cell": idx}, "geometry": geom}
            for idx, (_lat, _lon, geom) in enumerate(cells)
        ],
    }


def _as_count_list(raw) -> list:
    """One integer per geometry, from whatever shape the backend returned.

    The single-geometry helper below collapses to one number; this keeps the
    per-feature structure. Backends wrap it as a list, a list of lists (one per
    band) or a dict keyed by feature index, and a wrong guess would silently
    read an empty grid rather than fail.
    """
    if raw is None:
        return []
    if isinstance(raw, dict):
        try:
            raw = [raw[k] for k in sorted(raw, key=lambda x: int(x))]
        except (TypeError, ValueError):
            raw = list(raw.values())
    if not isinstance(raw, (list, tuple)):
        return [_as_counts(raw)]
    return [_as_counts(item) for item in raw]


def _as_counts(raw) -> int:
    """One integer from whatever shape aggregate_spatial returned.

    Backends wrap the result differently -- a bare number, a list per geometry,
    or a list of lists per band -- and a wrong guess here would silently read
    zero targets rather than fail, which is the quietest way this collector
    could lie. Anything unrecognised returns 0 and the caller treats the read as
    no acquisition.
    """
    while isinstance(raw, (list, tuple)):
        if not raw:
            return 0
        raw = raw[0]
    if raw is None:
        return 0
    try:
        value = float(raw)
    except (TypeError, ValueError):
        return 0
    if value != value:            # NaN
        return 0
    return int(round(value))


async def _measure(connection, name: str, bbox: dict) -> ChokepointReading:
    """One radar look at one chokepoint, run off the event loop.

    The openEO client is synchronous and a job blocks for minutes, so it goes to
    a thread rather than stalling the heartbeat.
    """
    window = observation_window()

    def _run():
        cube = build_datacube(connection, bbox, window)
        # Reduce time first: a chokepoint may be imaged more than once in the
        # window, and the maximum return keeps the pass that saw most.
        reduced = cube.reduce_dimension(dimension="t", reducer="max")
        geometry = _polygon(bbox)

        # Threshold on the server, then aggregate the mask.
        #
        # This asked aggregate_spatial for "array_element", intending to pull
        # the raw pixels back and threshold them here. The backend refuses it:
        #
        #   [500] Internal: Unexpected error during 'aggregate_spatial'
        #   java.lang.IllegalArgumentException: Unsupported reducer for
        #   aggregate_spatial: array_element
        #
        # which is exactly the failure the audit flagged as unverifiable
        # without credentials -- a process graph the client accepts and the
        # server rejects. aggregate_spatial exists to collapse pixels, so
        # asking it to hand them back was always the wrong shape of request.
        #
        # sum over a 0/1 mask counts targets; count over the same mask counts
        # the valid pixels, because a masked pixel stays nodata through the
        # comparison and is excluded from both. That preserves the rule the
        # local counter enforced: nodata is not evidence of empty sea.
        mask = reduced > VV_TARGET_THRESHOLD_LINEAR
        target_sum = mask.aggregate_spatial(geometries=geometry, reducer="sum").execute()
        valid_count = mask.aggregate_spatial(geometries=geometry, reducer="count").execute()
        return target_sum, valid_count

    target_raw, water_raw = await in_daemon_thread(_run)          # a remote read of several minutes: a stop must not wait for it
    targets, water = _as_counts(target_raw), _as_counts(water_raw)
    return ChokepointReading(
        chokepoint=name,
        observed_on=window[1],
        target_pixels=targets,
        water_pixels=water,
        bbox=bbox,
    )


async def _measure_grid(connection, bbox: dict) -> list:
    """Per-cell target counts for one chokepoint, or [] if the backend refuses.

    Deliberately separate from _measure and deliberately allowed to fail: the
    whole-box reading is the one Bab-el-Mandeb has depended on, and a new query
    shape must not be able to take it down. A grid that errors logs and yields
    nothing; the scalar reading still publishes.
    """
    window = observation_window()
    cells = _grid_cells(bbox)

    def _run():
        cube = build_datacube(connection, bbox, window)
        reduced = cube.reduce_dimension(dimension="t", reducer="max")
        mask = reduced > VV_TARGET_THRESHOLD_LINEAR
        fc = _feature_collection(cells)
        targets = mask.aggregate_spatial(geometries=fc, reducer="sum").execute()
        valid = mask.aggregate_spatial(geometries=fc, reducer="count").execute()
        return targets, valid

    t_raw, v_raw = await in_daemon_thread(_run)
    t_list, v_list = _as_count_list(t_raw), _as_count_list(v_raw)
    out = []
    for idx, (lat, lon, _geom) in enumerate(cells):
        if idx >= len(t_list) or idx >= len(v_list):
            break
        water = v_list[idx]
        if water <= 0:
            # Not imaged in this pass. Not an empty cell.
            continue
        out.append({
            "latitude": lat,
            "longitude": lon,
            "target_pixels": t_list[idx],
            "water_pixels": water,
            "target_density": round(t_list[idx] / water, 8),
        })
    return out


# Every area imaged: the AIS-blind chokepoints, the oil terminals and STS
# anchorages, and the areas where radar is checked against AIS.
SAR_AREAS = {**BLIND_CHOKEPOINTS, **SAR_TERMINALS, **SAR_AIS_CHECK_AREAS}


def platforms_by_pass() -> bool:
    return os.getenv("SAR_PLATFORMS_BY_PASS", "").strip() == "1"


@dataclass
class _CellHistory:
    """Which cells of one area returned on earlier looks, newest first; `look` is the day that tells one look from the next."""
    key: str
    look: Optional[str]
    seen_before: bool
    past: Dict[str, List[int]]
    now: Dict[str, List[int]]

    @classmethod
    async def load(cls, raw, key: str, look: Optional[str]) -> "_CellHistory":
        blob = await raw.get(key)
        stored = json.loads(blob) if blob else {}
        cells = stored.get("cells", {})
        return cls(key, look, look is not None and stored.get("observed_on") == look, cells, dict(cells))

    def before(self, cell: str) -> List[int]:
        """The looks before this one: the same look read again is judged against the ones it was judged against first."""
        past = self.past.get(cell, [])
        return past[1:] if self.seen_before else past

    def is_platform(self, cell: str, by_day: "_CellHistory") -> bool:
        """The history by pass starts empty, so until it holds enough passes the history by day answers for it."""
        past = self.before(cell)
        if self is not by_day and len(past) < FIXED_STRUCTURE_MIN_PASSES:
            past = by_day.before(cell)
        return likely_fixed_structure(past)

    def add(self, cell: str, present: bool) -> None:
        self.now[cell] = ([1 if present else 0] + self.before(cell))[:SAR_CELL_HISTORY_LEN]

    async def save(self, raw) -> None:
        if self.look is not None:
            await raw.set(self.key, json.dumps({"observed_on": self.look, "cells": self.now}), ex=90 * 86400)


async def _days_without_ais(raw, bbox: dict, days: list) -> list:
    """The days on which AIS saw no hull anywhere in the check area."""
    cells = ais_cells_in_box(float(bbox["south"]), float(bbox["west"]), float(bbox["north"]), float(bbox["east"]))
    return [d for d in days if not await raw.sunion([AIS_CELL_KEY.format(day=d, i=i, j=j) for i, j in cells])]


async def _cross_check_ais(redis_client, name: str, bbox: dict, grid: list, observed_on: str,
                           passed_on: Optional[str] = None) -> dict:
    """Mark radar returns with no AIS vessel in the same cell over the window.

    A return in a cell where AIS, which receives well here, saw no hull on any
    day of the radar window is a vessel not transmitting -- unless the cell
    returns on nearly every pass, which is a platform, buoy or pier. Mutates
    the grid cells in place (`ais_vessels`, `no_ais`, `fixed_structure`).

    Platforms are told from ships twice. By the day asked (`observed_on`), which is
    the count enrichment scores. And by the satellite pass (`passed_on`, None when
    it is not known, which adds no entry), reported as `by_pass` for comparison and
    put in the first one's place only by SAR_PLATFORMS_BY_PASS=1.
    """
    raw = redis_client.raw
    window = observation_window()
    start, end = date.fromisoformat(window[0]), date.fromisoformat(window[1])
    since = await raw.get(AIS_CELL_INDEX_SINCE_KEY)
    window_start_ts = datetime(start.year, start.month, start.day, tzinfo=timezone.utc).timestamp()
    if not since or float(since) > window_start_ts:
        # The index does not yet cover the radar window; absence of AIS there
        # would be absence of records, not of transmissions.
        return {"status": "warming_up"}

    steps = SAR_GRID_STEPS
    dlat = (float(bbox["north"]) - float(bbox["south"])) / steps
    dlon = (float(bbox["east"]) - float(bbox["west"])) / steps
    days = [(start + timedelta(days=d)).isoformat() for d in range((end - start).days + 1)]

    area = grid_key(name).rsplit(":", 1)[1]
    by_day = await _CellHistory.load(raw, SAR_CELL_HISTORY_KEY.format(area=area), observed_on)
    by_pass = await _CellHistory.load(raw, SAR_PASS_HISTORY_KEY.format(area=area), passed_on)
    scored, other = (by_pass, by_day) if platforms_by_pass() else (by_day, by_pass)

    unidentified = fixed = other_unidentified = other_fixed = in_port_suppressed = with_returns = 0
    cell_members: list = []
    # Pass 1: fetch AIS vessel sets for every cell with radar returns so we can
    # enforce the area-level AIS reception gate before flagging any dark cell.
    for c in grid:
        present = (c.get("target_pixels") or 0) > 0
        if present:
            with_returns += 1
            lat, lon = c["latitude"], c["longitude"]
            keys = [
                AIS_CELL_KEY.format(day=d, i=i, j=j)
                for d in days
                for (i, j) in ais_cells_in_box(lat - dlat / 2, lon - dlon / 2, lat + dlat / 2, lon + dlon / 2)
            ]
            members = set(await raw.sunion(keys) or ()) if keys else set()
            c["ais_vessels"] = len(members)
            cell_members.append(members)

    cov = evaluate_area_ais_coverage(cell_members, min_area_vessels=MIN_CELL_AIS_VESSELS_7D)
    reception_ok = cov["passes_reception_gate"]
    # Hulls heard earlier in the window say nothing about the day the satellite looked: if AIS was down that day, every ship reads as hiding.
    unheard_days = await _days_without_ais(raw, bbox, [passed_on] if passed_on else days) if reception_ok else []
    by_area = collection_switches.on(collection_switches.AREA_SILENCE)
    if unheard_days:
        dropped("collector_sar.ais_down_on_pass_day", "no AIS hull in the whole check area on the day the radar looked", logger,
                detail=f"{name}, {', '.join(unheard_days)}; {'contacts not judged' if by_area else 'only noted, AREA_SILENCE_CHECK is off'}")
        reception_ok = not by_area

    # Pass 2: update repeat-pass history and apply fixed-structure, port, and reception gates.
    for c in grid:
        ck = "%.4f,%.4f" % (c["latitude"], c["longitude"])
        present = (c.get("target_pixels") or 0) > 0
        if present:
            lat, lon = c["latitude"], c["longitude"]
            is_gfw_fixed = FIXED_STRUCTURE_MASK.has_structure_in_box(
                lat - dlat / 2, lon - dlon / 2, lat + dlat / 2, lon + dlon / 2
            ) or FIXED_STRUCTURE_MASK.is_fixed_structure(lat, lon)[0]
            in_port = port_of(lat, lon) is not None
            unheard = reception_ok and c.get("ais_vessels", 0) == 0
            if scored.is_platform(ck, by_day) or is_gfw_fixed:
                c["fixed_structure"] = True
                fixed += 1
            elif in_port:
                c["in_port"] = True
                in_port_suppressed += 1
            elif unheard:
                c["no_ais"] = True
                c["repeat_pass_count"] = sum(1 for h in scored.before(ck) if h)
                unidentified += 1
            if other.is_platform(ck, by_day) or is_gfw_fixed:
                other_fixed += 1
            elif not in_port and unheard:
                other_unidentified += 1
        by_day.add(ck, present)
        by_pass.add(ck, present)

    await by_day.save(raw)
    await by_pass.save(raw)
    counts = {"unidentified_contacts": unidentified, "fixed_structures": fixed}
    others = {"unidentified_contacts": other_unidentified, "fixed_structures": other_fixed}
    return {
        "status": "checked" if reception_ok else ("ais_silent_on_pass_day" if unheard_days else "insufficient_ais_coverage"),
        "cells_with_returns": with_returns,
        "unidentified_contacts": unidentified,
        "fixed_structures": fixed,
        "in_port_suppressed": in_port_suppressed,
        "distinct_ais_vessels": cov["distinct_ais_vessels"],
        "cells_with_ais": cov["cells_with_ais"],
        "by_day": others if scored is by_pass else counts,
        "by_pass": counts if scored is by_pass else others,
    }


async def pass_day(session, login: Optional[RadarLogin], bbox: dict) -> Optional[str]:
    """The day the satellite last looked at this box inside the window, or None when the catalogue does not say.

    Until 25 Dec 2026 every reading carried the day it was asked for: a look six days old read as today's, and the repeat-pass history
    counted the same look as a new pass every morning.
    """
    window = observation_window()
    if login is None:
        return None
    try:
        now = datetime.now(timezone.utc)
        since = datetime.fromisoformat(window[0]).replace(tzinfo=timezone.utc)
        passes = await list_passes(session, login, (bbox["south"], bbox["west"], bbox["north"], bbox["east"]), since, now)
        return passes[-1].seen_at.date().isoformat() if passes else None
    except Exception as exc:
        swallowed("collector.sar.pass_day", exc, logger)
        return None


async def pass_days() -> dict:
    """{area: day of its newest pass, or None}."""
    creds = credentials()
    login = RadarLogin(*creds) if creds else None
    async with aiohttp.ClientSession(trust_env=True) as session:
        return {name: await pass_day(session, login, bbox) for name, bbox in SAR_AREAS.items()}


async def sweep(connection, producer: SentinelProducer, redis_client) -> int:
    """One pass over every imaged area."""
    published = 0
    pass_on = await pass_days()
    asked = observation_window()[1]
    seen_on = {name: day or asked for name, day in pass_on.items()}
    for name, bbox in SAR_AREAS.items():
        # The grid first, because the whole-box numbers are its column sums.
        #
        # Two executions either way: this asks for per-cell counts and adds
        # them up, rather than asking once for the box and again for the cells.
        # If the backend will not take a FeatureCollection, the scalar path
        # below runs exactly as it always has.
        grid = []
        reading = None
        try:
            if SAR_GRID_STEPS <= 0:
                # Off. The collector then behaves exactly as it did before the
                # grid existed, which is the state to fall back to while the
                # cost of the gridded query is unproven on this backend.
                raise _GridDisabled()
            grid = await asyncio.wait_for(
                _measure_grid(connection, bbox), timeout=SAR_GRID_TIMEOUT_SEC
            )
        except _GridDisabled:
            # Not a failure: the operator has set SAR_GRID_STEPS to 0 and the
            # scalar path below is the whole intent. Said once per sweep rather
            # than silently, so "no grid in the payload" has a stated reason
            # rather than looking like a query that quietly returned nothing.
            if name == next(iter(BLIND_CHOKEPOINTS)):
                logger.info(
                    "Radar grid disabled (SAR_GRID_STEPS=0); "
                    "publishing whole-chokepoint readings only."
                )
        except asyncio.TimeoutError:
            logger.warning(
                "Radar grid for %s exceeded %ss (scalar reading kept). "
                "Lower SAR_GRID_STEPS or raise SAR_GRID_TIMEOUT_SEC.",
                name, SAR_GRID_TIMEOUT_SEC,
            )
        except Exception as e:
            logger.warning("Radar grid failed for %s (scalar reading kept): %s", name, e)

        if grid:
            reading = ChokepointReading(
                chokepoint=name,
                observed_on=seen_on[name],
                target_pixels=sum(c["target_pixels"] for c in grid),
                water_pixels=sum(c["water_pixels"] for c in grid),
                bbox=bbox,
            )
        else:
            try:
                reading = await _measure(connection, name, bbox)
                reading = replace(reading, observed_on=seen_on[name])
            except Exception as e:
                logger.error(f"Radar read failed for {name}: {e}")
                continue

        if reading.water_pixels <= 0:
            # No usable pixels means no acquisition in the window, which is the
            # ordinary state between passes and is not an empty strait.
            logger.info("%s: no Sentinel-1 acquisition in the window.", name)
            continue

        ais_check = None
        if name in SAR_AIS_CHECK_AREAS and grid:
            try:
                ais_check = await _cross_check_ais(redis_client, name, bbox, grid, asked, pass_on[name])
                logger.info("%s: AIS cross-check %s", name, ais_check)
            except Exception as e:
                logger.warning("AIS cross-check failed for %s: %s", name, e)

        assessment = await record_and_assess(
            redis_client,
            TrafficReading(
                chokepoint=name,
                source="sar",
                value=reading.target_density,
                observed_at=datetime.now(timezone.utc).isoformat(),
                # The threshold is the whole calibration here. Changing it
                # changes what the density means, so it starts a new series
                # rather than being compared against the old one.
                calibration=f"vv{VV_TARGET_THRESHOLD_DB:g}db",
            ),
        )

        payload = reading.as_event_payload()
        # Readings without this field, all before 25 Dec 2026, carry the day asked.
        payload["observed_on_is"] = "satellite_pass" if pass_on[name] else "day_asked"
        payload["grid"] = grid
        payload["grid_steps"] = SAR_GRID_STEPS if grid else 0
        if ais_check is not None:
            payload["ais_cross_check"] = ais_check
        if grid:
            occupied = [c for c in grid if c["target_pixels"] > 0]
            logger.info(
                "%s: %d of %d imaged cells carry a radar return.",
                name, len(occupied), len(grid),
            )
            # Kept where the API can read it. Failure is logged, not raised:
            # a Redis that will not take the grid must not stop the reading
            # reaching Kafka.
            try:
                await redis_client.raw.set(
                    grid_key(name),
                    json.dumps({
                        "chokepoint": name,
                        "observed_on": reading.observed_on,
                        "grid_steps": SAR_GRID_STEPS,
                        "cells": grid,
                    }),
                    ex=CHOKEPOINT_GRID_TTL_SEC,
                )
            except Exception as e:
                logger.warning("Could not cache radar grid for %s: %s", name, e)

        if assessment:
            payload["traffic_assessment"] = assessment.as_payload()
            if assessment.is_notable:
                logger.warning(
                    "%s is %s on radar: z=%.2f against %s prior observations.",
                    name, assessment.direction, assessment.z_score,
                    assessment.observations,
                )
        else:
            # Said plainly. A chokepoint with too little history has not been
            # quiet; it has not been measured, and the two must not read alike.
            payload["traffic_assessment"] = None
            logger.info("%s: recorded, no baseline yet to judge it against.", name)

        await producer.send(
            Topics.RAW_MARITIME,
            RawEvent(
                source="copernicus_sentinel1",
                occurred_at=datetime.now(timezone.utc),
                raw_payload=payload,
            ).model_dump(mode="json"),
            key=name,
        )
        published += 1
        _collector_metrics("collector-sar").ingested()

    return published


# Persistent offshore fixed-structure mask seeded from repeat SAR passes and optional GFW Sentinel-1/2 masks
FIXED_STRUCTURE_MASK = FixedStructureMask()
FIXED_STRUCTURE_REDIS_KEY = "sentinel:sar:fixed_structures"
FIXED_STRUCTURE_REDIS_TTL_SEC = 30 * 86400


async def _load_persisted_fixed_structures(redis_client) -> int:
    """Restore persisted fixed-structure mask from Redis on startup so restarts keep history."""
    if redis_client is None:
        return 0
    raw = getattr(redis_client, "raw", redis_client)
    try:
        blob = await raw.get(FIXED_STRUCTURE_REDIS_KEY)
        if not blob:
            return 0
        data = json.loads(blob.decode() if isinstance(blob, bytes) else blob)
        restored = FixedStructureMask.from_dict(data)
        added = FIXED_STRUCTURE_MASK.add_external_structures(restored._external)
        for p in restored._passes:
            FIXED_STRUCTURE_MASK.record_pass(p)
        return added
    except Exception as exc:
        swallowed("collector.sar.load_fixed_structures", exc, logger)
        return 0


async def seed_gfw_fixed_structures(token: Optional[str] = None, redis_client=None) -> int:
    """Seed FIXED_STRUCTURE_MASK with Global Fishing Watch offshore infrastructure when GFW_API_TOKEN and GFW_EVENTS_LIVE=1 are set."""
    if token is None and not set_on(GFW_EVENTS_SWITCH):
        return 0
    api_token = (token if token is not None else os.getenv("GFW_API_TOKEN", "")).strip()
    if not api_token:
        return 0
    import aiohttp

    try:
        async with aiohttp.ClientSession() as session:
            structures = await fetch_gfw_infrastructure_mask(session, api_token)
        if structures:
            added = FIXED_STRUCTURE_MASK.add_external_structures(structures)
            if redis_client is not None:
                raw = getattr(redis_client, "raw", redis_client)
                try:
                    await raw.set(
                        FIXED_STRUCTURE_REDIS_KEY,
                        json.dumps(FIXED_STRUCTURE_MASK.to_dict()),
                        ex=FIXED_STRUCTURE_REDIS_TTL_SEC,
                    )
                except Exception as exc:
                    swallowed("collector.sar.persist_fixed_structures", exc, logger)
            return added
    except Exception as exc:
        swallowed("collector.sar.seed_gfw_fixed_structures", exc, logger)
        _collector_metrics("collector-sar").rejected("gfw_mask_seed")
    return 0


async def main():
    logger.info("Starting SAR Chokepoint Collector (Copernicus Sentinel-1)")
    redis_client = await get_redis()
    producer = SentinelProducer(service_name="collector-sar")
    await producer.start()
    # Bound so the counters below reach the gateway's /metrics. The seeded
    # gauges also make a collector that has ingested nothing visible as 0
    # rather than absent, which is the difference between "quiet" and "not
    # running at all".
    await _collector_metrics("collector-sar").start(redis_client)
    safe_create_task(start_heartbeat_task(redis_client, "collector-sar"))
    await _load_persisted_fixed_structures(redis_client)
    await seed_gfw_fixed_structures(redis_client=redis_client)
    # Global Fishing Watch and VIIRS boat detection, each idle until its
    # credentials are set in .env; see feeds.py. Neither needs the radar's.
    safe_create_task(run_vessel_feeds(producer, redis_client), name="vessel-feeds")

    connection = await asyncio.to_thread(_connect)
    if connection is None:
        # Idle rather than exit.
        #
        # The service is declared `restart: always`, so returning here produces
        # a crash loop that repeats the same warning every few seconds and
        # buries everything else in the log. Credentials arrive by someone
        # editing .env and restarting, which this waits for quietly.
        logger.info(
            "Idling. Add CDSE_CLIENT_ID and CDSE_CLIENT_SECRET to .env and "
            "restart this service to enable radar augmentation."
        )
        while True:
            await asyncio.sleep(3600)

    sweep_count = 0
    while True:
        try:
            # Refresh OIDC connection on subsequent daily sweeps (tokens expire in <24h)
            if sweep_count > 0:
                refreshed = await asyncio.to_thread(_connect)
                if refreshed is not None:
                    connection = refreshed
                # Weekly GFW infrastructure mask refresh
                if sweep_count % 7 == 0:
                    await seed_gfw_fixed_structures(redis_client=redis_client)
            n = await sweep(connection, producer, redis_client)
            sweep_count += 1
            logger.info(
                "Radar sweep complete: %s of %s chokepoints reported.",
                n, len(SAR_AREAS),
            )
        except Exception as e:
            swallowed("collector.sar.sweep", e, logger)
            _collector_metrics("collector-sar").rejected("sweep_error")
            # Re-authenticate before next pass in case of expired OIDC token
            refreshed = await asyncio.to_thread(_connect)
            if refreshed is not None:
                connection = refreshed
        await asyncio.sleep(POLL_INTERVAL_SEC)


if __name__ == "__main__":
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    from shared.utils.shutdown import run_service
    run_service(main())
