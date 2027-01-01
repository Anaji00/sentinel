"""Find ships in a satellite picture. Pure; arrays in, hulls out.

Two instruments, one measurement. In a Sentinel-2 photo (near infrared, 10 m) the sea is almost black and a hull is bright. In
Sentinel-1 radar (20 m) calm water sends little back and steel sends a lot, through cloud and at night. Both come down to the
same steps: take away the local background, keep what stands far above the local noise, and measure each connected patch.

What was learned on real scenes in December 2026, and why each test is here:
  - a land mask alone is not enough: the scene's own class map calls bright ships "cloud", so only LARGE non-water patches are removed;
  - broken cloud throws dozens of ship-shaped flecks, and a fleck has bright neighbours where a ship has dark sea (the ring test);
  - that test let 78 of 84 through on a half-cloudy pass over Bab el-Mandeb. A hull stops dead at its edge (two to four pixels out, the
    sea is under 4% as bright) and its surroundings are dark; cloud fades out and has more cloud around it (the edge test);
  - where two currents meet, foam gathers in bright lines: 29 of 57 patches in the middle of the Taiwan Strait. A hull ends, and a wake
    leaves it at one end only; a line of foam goes on past both ends or wanders off to the side (the foam test);
  - a wake is bright too: of 60 patches over 100 m long in the strait on 23 December nearly all were speedboats with a comet tail. The
    hull is the part that stays bright along the patch, and a fading tail says which way the ship is heading;
  - jetties and loading platforms look like ships and only repetition tells them apart (shared/utils/ship_identity.py).

A hull has a position, a length, a width and an axis. It has no name. Without a wake the axis does not say which end is the bow.
"""
from __future__ import annotations

import struct
import zlib
from dataclasses import dataclass, replace
from typing import List, Optional, Tuple

import numpy as np
from scipy import ndimage

SCL_WATER = 6
SCL_NO_DATA = 0
# Sentinel-2's class map at 10 m: a non-water patch larger than this is coast or cloud; anything smaller may be a ship.
LARGE_PATCH_M2 = 120_000
SHORE_M = 80
PHOTO_SIGMA = 8.0
PHOTO_MIN_RISE = 250.0
RADAR_SIGMA = 10.0
# Radar brightness (linear) that calm-to-rough water does not reach over several pixels: -7 dB.
RADAR_MIN_RISE = 0.2
MIN_LENGTH_M = 80.0
MAX_LENGTH_M = 450.0
MAX_WIDTH_M = 130.0
# Radar smears a hull over neighbouring pixels, so the whole bright patch is wider and longer than the ship. These limits are for the patch.
RADAR_MAX_LENGTH_M = 520.0
RADAR_MAX_WIDTH_M = 200.0
# The ship itself is the part of the patch at least this share as bright as its body, less two pixels of blur. Set on 68 ships at anchor off
# Los Angeles and Houston that a photo saw the same day in 2020 and 2021. The whole patch read 50 m too long on average, and glare streaking
# out from strong steel made single ships read 500 m. Measured so, half are within 14 m of the photo's length and nine in ten within 37 m.
RADAR_HULL_SHARE = 0.15
RADAR_BLUR_PIXELS = 2
# Glare also makes the patch of a big ship too wide, too long or too ragged for the limits above, and one ship in nine was lost so. Such a patch
# is judged by the ship inside it, cutting deeper until the glare is gone. Only steel this bright throws glare (linear): the artificial islands off
# Long Beach, large and dim, peak at 11. The width of the ship on average, blur included, was under 105 m for each of 289 single ships a photo
# confirmed and grew with length; two large ships side by side come out over the line below (simulated, none lay in the test pictures).
RADAR_GLARE_PEAK = 30.0
RADAR_GLARE_SHARES = (0.15, 0.3, 0.6)
RADAR_GLARE_MIN_LENGTH_M = 100.0
RADAR_GLARE_MAX_LENGTH_M = 430.0
RADAR_ONE_SHIP_WIDTH_M = 70.0
RADAR_ONE_SHIP_WIDER = 1 / 8
# A patch with this much of itself on a known structure is the structure, with or without ships tied to it.
STRUCTURE_SHARE = 0.5
# A hull reading this long or longer is counted in the hidden-ship check: about 100 m of ship. Smaller craft need not broadcast.
COUNTED_LENGTH_M = 120.0
# With a wake and no wider than this, it is a speedboat however long the bright part reads.
CRAFT_WIDTH_M = 50.0
CRAFT_LENGTH_M = 180.0
PICTURE_HALF = 32
# Measured on 25 December 2026: 95% of ships at Fujairah and Hormuz read under 0.038 and 0.095; three quarters of cloud flecks read over
# 0.038 at the edge or 0.08 around.
EDGE_SHARE = 0.05
AROUND_SHARE = 0.15
AROUND_HALF = 60
# Measured on 1 January 2027 on 738 patches in seven waters. Followed down to this share of its brightness, a line of foam runs this far past both
# ends of the "hull" or strays this far from its axis: 24 of 29 did, and no ship. On 343 patches
# from other days and waters it took out four: three were cloud or a jetty, one may have been a small boat.
FOAM_SHARE = 0.16
FOAM_PAST_ENDS_M = 80.0
FOAM_ASIDE_M = 90.0
# Along the patch, the hull is where the brightest pixel across it is at least this share of the hull's own brightness.
BODY_SHARE = 0.6
# A tail longer than this, on one side only, is a wake.
WAKE_MIN_M = 40.0


@dataclass(frozen=True)
class Hull:
    row: float
    col: float
    length_m: float
    width_m: float
    axis_deg: float
    strength: float
    # The way it is heading, when a wake shows it.
    heading_deg: Optional[float] = None

    @property
    def fast_craft(self) -> bool:
        return self.heading_deg is not None and self.width_m <= CRAFT_WIDTH_M and self.length_m < CRAFT_LENGTH_M

    @property
    def counted(self) -> bool:
        return self.length_m >= COUNTED_LENGTH_M and not self.fast_craft


@dataclass(frozen=True)
class Scan:
    hulls: Tuple[Hull, ...]
    # Pixels that could be searched.
    searched: int
    # Bright patches that are jetties, breakwaters, islands or platforms.
    structures: Tuple[Hull, ...] = ()


def _large_patches(mask: np.ndarray, pixel_m: float) -> np.ndarray:
    labels, _ = ndimage.label(mask)
    sizes = np.bincount(labels.ravel())
    large = sizes > LARGE_PATCH_M2 / pixel_m**2
    large[0] = False
    return large[labels]


def photo_water(scl: np.ndarray, land: Optional[np.ndarray] = None, pixel_m: float = 10.0) -> np.ndarray:
    """Where a photo can be searched: sea, away from the coast and from cloud."""
    blocked = _large_patches(scl != SCL_WATER, pixel_m)
    if land is not None:
        blocked |= _large_patches(land, pixel_m)
    return ~ndimage.binary_dilation(blocked, iterations=int(SHORE_M // pixel_m)) & (scl != SCL_NO_DATA)


def radar_water(land: np.ndarray, valid: np.ndarray, pixel_m: float = 20.0) -> np.ndarray:
    """Where a radar pass can be searched. Radar places land slightly off its map position, so the margin is wider."""
    return ~ndimage.binary_dilation(_large_patches(land, pixel_m), iterations=int(3 * SHORE_M // pixel_m)) & valid


def _background(values: np.ndarray, water: np.ndarray, clip: float, size: int) -> np.ndarray:
    """The mean of the water around each pixel, worked out at quarter size."""
    small, wet = values[::4, ::4], water[::4, ::4]
    total = ndimage.uniform_filter(np.where(wet, np.minimum(small, clip), 0).astype("f4"), size)
    share = ndimage.uniform_filter(wet.astype("f4"), size)
    coarse = total / np.maximum(share, 1e-3)
    return np.repeat(np.repeat(coarse, 4, 0), 4, 1)[:values.shape[0], :values.shape[1]]


def _body(along: np.ndarray, values: np.ndarray, pixel_m: float) -> Tuple[float, Optional[int]]:
    """(hull length without its wake, which end of the axis is the bow: 1, -1 or None)."""
    step = np.floor(along - along.min()).astype(int)
    profile = np.zeros(step.max() + 1)
    np.maximum.at(profile, step, values)
    profile = ndimage.maximum_filter1d(profile, 3)
    level = float(np.percentile(values, 90)) * BODY_SHARE
    runs, count = ndimage.label(profile >= level)
    if not count:
        return len(profile) * pixel_m, None
    run = int(np.argmax(np.bincount(runs, minlength=count + 1)[1:])) + 1
    where = np.nonzero(runs == run)[0]
    before, after = where[0] * pixel_m, (len(profile) - 1 - where[-1]) * pixel_m
    bow = None
    if max(before, after) >= WAKE_MIN_M and min(before, after) <= max(before, after) / 3:
        bow = 1 if before > after else -1
    return len(where) * pixel_m, bow


def _measure(rows: np.ndarray, cols: np.ndarray, values: np.ndarray, pixel_m: float) -> Tuple[float, float, float, float, Optional[float]]:
    """(length of the patch, its width, axis from north, length of the hull alone, heading) along its own long direction."""
    spread = np.cov(np.vstack([cols, rows])) + np.eye(2) * 1e-6
    _, vectors = np.linalg.eigh(spread)
    dx, dy = cols - cols.mean(), rows - rows.mean()
    along = dx * vectors[0, 1] + dy * vectors[1, 1]
    across = dx * vectors[0, 0] + dy * vectors[1, 0]
    axis = float(np.degrees(np.arctan2(vectors[0, 1], -vectors[1, 1])) % 180)
    body, bow = _body(along, values, pixel_m)
    heading = None if bow is None else float(np.degrees(np.arctan2(bow * vectors[0, 1], -bow * vectors[1, 1])) % 360)
    return (float(np.ptp(along)) + 1) * pixel_m, (float(np.ptp(across)) + 1) * pixel_m, axis, body, heading


def _ship_in_glare(rows: np.ndarray, cols: np.ndarray, values: np.ndarray, pixel_m: float, min_ratio: float, min_fill: float) -> Optional[Hull]:
    """The ship inside a radar patch that is too large or too ragged to be one, when it stands out from its glare and is one ship."""
    if float(values.max()) < RADAR_GLARE_PEAK:
        return None
    middle = float(np.percentile(values, 60))
    for share in RADAR_GLARE_SHARES:
        ship = values >= share * middle
        if int(ship.sum()) < 4:
            break
        r, c, v = rows[ship], cols[ship], values[ship]
        length, width, axis, *_ = _measure(r, c, v, pixel_m)
        area = len(r) * pixel_m**2
        shaped = width <= RADAR_MAX_WIDTH_M and length / width >= min_ratio and area / (length * width) >= min_fill
        blur = RADAR_BLUR_PIXELS * pixel_m
        if shaped and RADAR_GLARE_MIN_LENGTH_M <= length - blur <= RADAR_GLARE_MAX_LENGTH_M:
            one = area / length <= RADAR_ONE_SHIP_WIDTH_M + RADAR_ONE_SHIP_WIDER * (length - blur)
            return Hull(float(r.mean()), float(c.mean()), length - blur, max(width - blur, 2 * pixel_m), axis, 0.0) if one else None
    return None


def _radar_size(rows: np.ndarray, cols: np.ndarray, values: np.ndarray, pixel_m: float) -> Tuple[float, float]:
    """(length, width) of the ship inside a radar patch. Never less than two pixels: radar cannot tell anything smaller."""
    ship = values >= RADAR_HULL_SHARE * float(np.percentile(values, 60))
    length, width, *_ = _measure(rows[ship], cols[ship], values[ship], pixel_m)
    blur, least = RADAR_BLUR_PIXELS * pixel_m, 2 * pixel_m
    return max(length - blur, least), max(width - blur, least)


def _hulls(rise: np.ndarray, bright: np.ndarray, water: np.ndarray, noise: float, pixel_m: float, *, min_pixels: int, min_ratio: float,
           min_fill: float, ring_share: float, max_length: float = MAX_LENGTH_M, max_width: float = MAX_WIDTH_M,
           wakes: bool = True) -> List[Hull]:
    labels, _ = ndimage.label(bright, np.ones((3, 3)))
    out: List[Hull] = []
    margin = int(150 // pixel_m)
    for i, box in enumerate(ndimage.find_objects(labels), 1):
        rows, cols = np.nonzero(labels[box] == i)
        if len(rows) < min_pixels:
            continue
        rows, cols = rows + box[0].start, cols + box[1].start
        length, width, axis, hull, heading = _measure(rows, cols, rise[rows, cols], pixel_m)
        fits = MIN_LENGTH_M <= length <= max_length and width <= max_width and length / width >= min_ratio
        inside: Optional[Hull] = None
        if not fits or len(rows) * pixel_m**2 / (length * width) < min_fill:
            inside = None if wakes else _ship_in_glare(rows, cols, rise[rows, cols], pixel_m, min_ratio, min_fill)
            if inside is None:
                continue
        r0, r1 = max(0, rows.min() - margin), rows.max() + margin + 1
        c0, c1 = max(0, cols.min() - margin), cols.max() + margin + 1
        near = labels[r0:r1, c0:c1] == i
        ring = ~ndimage.binary_dilation(near, iterations=max(2, int(40 // pixel_m)))
        body = float(np.percentile(rise[rows, cols], 70))
        if water[r0:r1, c0:c1].mean() < 0.95 or np.percentile(rise[r0:r1, c0:c1][ring], 88) > max(5 * noise, ring_share * body):
            continue
        if inside is not None:
            out.append(replace(inside, strength=body / max(noise, 1e-9)))
            continue
        if not wakes:                        # radar shows a bright bridge and a dim deck, not a wake
            (hull, width), heading = _radar_size(rows, cols, rise[rows, cols], pixel_m), None
        out.append(Hull(float(rows.mean()), float(cols.mean()), hull, width, axis, body / max(noise, 1e-9), heading))
    return out


def _is_crisp(values: np.ndarray, hull: Hull) -> bool:
    """Whether a bright patch ends sharply and lies in dark water, as a hull does and a cloud does not."""
    r, c = int(hull.row), int(hull.col)
    if min(r, c, values.shape[0] - 1 - r, values.shape[1] - 1 - c) < 10:
        return False                             # cut off by the edge of the picture; its neighbour holds it whole
    r0, c0 = max(0, r - AROUND_HALF), max(0, c - AROUND_HALF)
    part = values[r0:r + AROUND_HALF, c0:c + AROUND_HALF].astype("f4")
    part = part - np.median(part)
    r, c = r - r0, c - c0
    peak = float(np.percentile(part[max(0, r - 4):r + 5, max(0, c - 4):c + 5], 90))
    if peak <= 0:
        return False
    labels, _ = ndimage.label(part > 0.4 * peak, np.ones((3, 3)))
    centre = labels[max(0, r - 3):r + 4, max(0, c - 3):c + 4]
    if not centre.any():
        return False
    body = labels == np.bincount(centre[centre > 0]).argmax()
    inner, outer = ndimage.binary_dilation(body, iterations=2), ndimage.binary_dilation(body, iterations=4)
    edge = float(np.percentile(part[outer & ~inner], 60)) / peak
    around = float(np.percentile(part[~ndimage.binary_dilation(outer, iterations=2)], 90)) / peak
    return edge <= EDGE_SHARE and around <= AROUND_SHARE


def _is_foam(values: np.ndarray, hull: Hull, pixel_m: float) -> bool:
    """Whether a bright patch is a piece of a longer line: it goes on past both ends, or wanders off its own axis."""
    r, c = int(hull.row), int(hull.col)
    r0, c0 = max(0, r - AROUND_HALF), max(0, c - AROUND_HALF)
    part = values[r0:r + AROUND_HALF, c0:c + AROUND_HALF].astype("f4")
    part = part - np.median(part)
    r, c = r - r0, c - c0
    peak = float(np.percentile(part[max(0, r - 4):r + 5, max(0, c - 4):c + 5], 90))
    labels, _ = ndimage.label(part > FOAM_SHARE * peak, np.ones((3, 3)))
    centre = labels[max(0, r - 3):r + 4, max(0, c - 3):c + 4]
    if not centre.any():
        return False
    rows, cols = np.nonzero(labels == np.bincount(centre[centre > 0]).argmax())
    a = np.radians(hull.axis_deg)
    along = ((cols - c) * np.sin(a) - (rows - r) * np.cos(a)) * pixel_m
    aside = np.abs((rows - r) * np.sin(a) + (cols - c) * np.cos(a)) * pixel_m
    past = min(along.max(), -along.min()) - hull.length_m / 2
    return bool(past >= FOAM_PAST_ENDS_M or aside.max() >= FOAM_ASIDE_M)


def scan_photo(nir: np.ndarray, scl: np.ndarray, land: Optional[np.ndarray] = None, pixel_m: float = 10.0) -> Scan:
    """Ships in one near-infrared picture. `scl` is the scene's class map on the same grid, `land` a map of dry ground."""
    water = photo_water(scl, land, pixel_m)
    searched = int(water.sum())
    if searched < 1000:
        return Scan((), searched)
    values = nir.astype("f4")
    rise = values - _background(values, water, 3 * float(np.median(values[water])), 41)
    noise = 1.4826 * float(np.median(np.abs(rise[water])))
    bright = (rise > max(PHOTO_SIGMA * noise, PHOTO_MIN_RISE)) & water
    hulls = _hulls(rise, bright, water, noise, pixel_m, min_pixels=12, min_ratio=2.2, min_fill=0.42, ring_share=0.06)
    return Scan(tuple(h for h in hulls if _is_crisp(values, h) and not _is_foam(values, h, pixel_m)), searched)


def _share_built(hull: Hull, built: np.ndarray, pixel_m: float) -> float:
    """How much of a hull's centre line lies on a structure."""
    half = hull.length_m / pixel_m / 2
    steps = np.linspace(-half, half, max(3, int(2 * half) + 1))
    a = np.radians(hull.axis_deg)
    r = np.clip(np.round(hull.row - steps * np.cos(a)).astype(int), 0, built.shape[0] - 1)
    c = np.clip(np.round(hull.col + steps * np.sin(a)).astype(int), 0, built.shape[1] - 1)
    return float(built[r, c].mean())


def scan_radar(power: np.ndarray, valid: np.ndarray, land: np.ndarray, pixel_m: float = 20.0, built: Optional[np.ndarray] = None) -> Scan:
    """Ships in one radar pass. `power` is linear backscatter, `valid` where the satellite looked, `built` where structures stand
    (shared/utils/sea_structures.py)."""
    water = radar_water(land, valid, pixel_m)
    searched = int(water.sum())
    if searched < 1000:
        return Scan((), searched)
    values = power.astype("f4")
    clip = 4 * float(np.median(values[water]))
    level = _background(values, water, clip, 21)
    rise = values - level
    # Speckle grows with the brightness of the water, so the noise is local too.
    spread = np.sqrt(np.maximum(_background(np.minimum(rise, clip) ** 2, water, clip * clip, 21), 1e-10))
    bright = (rise > np.maximum(RADAR_SIGMA * spread, RADAR_MIN_RISE)) & water
    hulls = _hulls(rise, bright, water, float(np.median(spread[water])), pixel_m, min_pixels=4, min_ratio=1.5, min_fill=0.35,
                   ring_share=0.1, max_length=RADAR_MAX_LENGTH_M, max_width=RADAR_MAX_WIDTH_M, wakes=False)
    if built is None or not built.any():
        return Scan(tuple(hulls), searched)
    on = [_share_built(h, built, pixel_m) >= STRUCTURE_SHARE for h in hulls]
    return Scan(tuple(h for h, b in zip(hulls, on) if not b), searched, tuple(h for h, b in zip(hulls, on) if b))


def picture(values: np.ndarray, row: float, col: float, half: int = PICTURE_HALF) -> bytes:
    """A small grey PNG centred on one hull, stretched so that the hull is white and the sea is dark."""
    r, c = int(round(row)), int(round(col))
    crop = np.zeros((2 * half, 2 * half), dtype="f4")
    r0, r1, c0, c1 = max(0, r - half), min(values.shape[0], r + half), max(0, c - half), min(values.shape[1], c + half)
    part = values[r0:r1, c0:c1].astype("f4")
    if part.size:
        low, high = float(np.percentile(part, 5)), float(np.percentile(part[max(0, r - r0 - 5):r - r0 + 6, max(0, c - c0 - 5):c - c0 + 6], 95))
        crop[r0 - r + half:r1 - r + half, c0 - c + half:c1 - c + half] = np.clip((part - low) / max(high - low, 1e-6), 0, 1)
    return grey_png((crop * 255).astype(np.uint8))


def grey_png(pixels: np.ndarray) -> bytes:
    def chunk(kind: bytes, body: bytes) -> bytes:
        return struct.pack(">I", len(body)) + kind + body + struct.pack(">I", zlib.crc32(kind + body))

    height, width = pixels.shape
    lines = np.hstack([np.zeros((height, 1), np.uint8), pixels.astype(np.uint8)]).tobytes()
    return (b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", struct.pack(">IIBBBBB", width, height, 8, 0, 0, 0, 0))
            + chunk(b"IDAT", zlib.compress(lines, 9)) + chunk(b"IEND", b""))


__all__ = ["COUNTED_LENGTH_M", "Hull", "Scan", "grey_png", "photo_water", "picture", "radar_water", "scan_photo", "scan_radar"]
