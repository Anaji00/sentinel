"""
shared/utils/h3_cells.py

The centre of an H3 cell, for sources that name places only by H3 index (GPSJam's daily jamming map).

A port of `cellToLatLng` from Uber's H3 4.1.0 (Apache License 2.0, github.com/uber/h3), limited to even resolutions, so that no package
is added for one lookup. Checked against the h3 package on all 288,122 cells of resolution 4. The tables are H3's own.
"""
from __future__ import annotations

import math
from typing import List, Optional, Tuple

_Ijk = Tuple[int, int, int]

# Per base cell: home face (two digits), its i, j, k on that face, and 1 for a pentagon.
_BASE_CELLS = (
    "011000 021100 010000 021000 002001 011100 010010 020000 001000 020100 010100 010110 031000 031100 112001 041000 000000 "
    "060100 000010 020110 070010 020010 001100 060010 102001 060000 030000 111000 041100 030100 000110 040000 050100 000100 "
    "070100 111100 070000 101000 122001 061010 071010 040010 030010 030110 040100 061000 110000 080010 050010 142001 050000 "
    "121000 101100 040110 121100 071000 110100 100000 132001 100010 110010 090100 080100 062001 080000 090010 141000 051010 "
    "160110 081010 051000 120000 072001 120100 100100 090000 131000 160010 150110 150100 160100 141100 131100 052001 081000 "
    "140000 091010 140010 170010 120010 160000 170110 150010 161010 091000 150000 130000 082001 130100 171010 190100 140100 "
    "190110 170100 130010 170000 161000 092001 151010 151000 180110 180010 190010 171000 190000 180100 181010 192001 191000 "
    "180000 191010 181000 "
).split()
_FACES = (
    (0.803582649718989942, 1.248397419617396099, 5.619958268523939882),
    (1.307747883455638156, 2.536945009877921159, 5.760339081714187279),
    (1.054751253523952054, -1.347517358900396623, 0.780213654393430055),
    (0.600191595538186799, -0.450603909469755746, 0.430469363979999913),
    (0.491715428198773866, 0.401988202911306943, 6.130269123335111400),
    (0.172745327415618701, 1.678146885280433686, 2.692877706530642877),
    (0.605929321571350690, 2.953923329812411617, 2.982963003477243874),
    (0.427370518328979641, -1.888876200336285401, 3.532912002790141181),
    (-0.079066118549212831, -0.733429513380867741, 3.494305004259568154),
    (-0.230961644455383637, 0.506495587332349035, 3.003214169499538391),
    (0.079066118549212831, 2.408163140208925497, 5.930472956509811562),
    (0.230961644455383637, -2.635097066257444203, 0.138378484090254847),
    (-0.172745327415618701, -1.463445768309359553, 0.448714947059150361),
    (-0.605929321571350690, -0.187669323777381622, 0.158629650112549365),
    (-0.427370518328979641, 1.252716453253507838, 5.891865957979238535),
    (-0.600191595538186799, 2.690988744120037492, 2.711123289609793325),
    (-0.491715428198773866, -2.739604450678486295, 3.294508837434268316),
    (-0.803582649718989942, -1.893195233972397139, 3.804819692245439833),
    (-1.307747883455638156, -0.604647643711872080, 3.664438879055192436),
    (-1.054751253523952054, 1.794075294689396615, 2.361378999196363184),
)
_NEIGHBOURS = (
    ((4, (2, 0, 2), 1), (1, (2, 2, 0), 5), (5, (0, 2, 2), 3)),
    ((0, (2, 0, 2), 1), (2, (2, 2, 0), 5), (6, (0, 2, 2), 3)),
    ((1, (2, 0, 2), 1), (3, (2, 2, 0), 5), (7, (0, 2, 2), 3)),
    ((2, (2, 0, 2), 1), (4, (2, 2, 0), 5), (8, (0, 2, 2), 3)),
    ((3, (2, 0, 2), 1), (0, (2, 2, 0), 5), (9, (0, 2, 2), 3)),
    ((10, (2, 2, 0), 3), (14, (2, 0, 2), 3), (0, (0, 2, 2), 3)),
    ((11, (2, 2, 0), 3), (10, (2, 0, 2), 3), (1, (0, 2, 2), 3)),
    ((12, (2, 2, 0), 3), (11, (2, 0, 2), 3), (2, (0, 2, 2), 3)),
    ((13, (2, 2, 0), 3), (12, (2, 0, 2), 3), (3, (0, 2, 2), 3)),
    ((14, (2, 2, 0), 3), (13, (2, 0, 2), 3), (4, (0, 2, 2), 3)),
    ((5, (2, 2, 0), 3), (6, (2, 0, 2), 3), (15, (0, 2, 2), 3)),
    ((6, (2, 2, 0), 3), (7, (2, 0, 2), 3), (16, (0, 2, 2), 3)),
    ((7, (2, 2, 0), 3), (8, (2, 0, 2), 3), (17, (0, 2, 2), 3)),
    ((8, (2, 2, 0), 3), (9, (2, 0, 2), 3), (18, (0, 2, 2), 3)),
    ((9, (2, 2, 0), 3), (5, (2, 0, 2), 3), (19, (0, 2, 2), 3)),
    ((16, (2, 0, 2), 1), (19, (2, 2, 0), 5), (10, (0, 2, 2), 3)),
    ((17, (2, 0, 2), 1), (15, (2, 2, 0), 5), (11, (0, 2, 2), 3)),
    ((18, (2, 0, 2), 1), (16, (2, 2, 0), 5), (12, (0, 2, 2), 3)),
    ((19, (2, 0, 2), 1), (17, (2, 2, 0), 5), (13, (0, 2, 2), 3)),
    ((15, (2, 0, 2), 1), (18, (2, 2, 0), 5), (14, (0, 2, 2), 3)),
)
# _FACES: latitude and longitude of each icosahedron face's centre and the azimuth of its i axis, in radians.
# _NEIGHBOURS: per face, the face across its ij, ki and jk edges, with the shift and the number of 60 degree turns between them.
_IJ, _KI, _JK = 0, 1, 2
_DIGIT_STEP: Tuple[_Ijk, ...] = ((0, 0, 0), (0, 0, 1), (0, 1, 0), (0, 1, 1), (1, 0, 0), (1, 0, 1), (1, 1, 0))
_TURN_DIGIT_CW = (0, 3, 6, 2, 5, 1, 4)
_SQRT7 = math.sqrt(7.0)
_RES0_GNOMONIC = 0.38196601125010500003


def _combine(ijk: _Ijk, i_vec: _Ijk, j_vec: _Ijk, k_vec: _Ijk) -> _Ijk:
    i, j, k = ijk
    a, b, c = (i * i_vec[n] + j * j_vec[n] + k * k_vec[n] for n in range(3))
    low = min(a, b, c)
    return a - low, b - low, c - low


def _add(a: _Ijk, b: _Ijk) -> _Ijk:
    return _combine((1, 1, 0), a, b, (0, 0, 0))


def _cross_edge(face: int, ijk: _Ijk, res: int, pentagon_gap: bool) -> Optional[Tuple[int, _Ijk]]:
    """The same point on the neighbouring face when it lies past this face's edge, else None."""
    scale = 7 ** (res // 2)
    edge = 2 * scale
    if sum(ijk) <= edge:
        return None
    if ijk[2] == 0:
        side = _IJ
    elif ijk[1] > 0:
        side = _JK
    else:
        side = _KI
        if pentagon_gap:
            i, j, k = _combine((ijk[0] - edge, ijk[1], ijk[2]), (1, 0, 1), (1, 1, 0), (0, 1, 1))
            ijk = (i + edge, j, k)
    next_face, shift, turns = _NEIGHBOURS[face][side]
    for _ in range(turns):
        ijk = _combine(ijk, (1, 1, 0), (0, 1, 1), (1, 0, 1))
    return next_face, _add(ijk, (shift[0] * scale, shift[1] * scale, shift[2] * scale))


def cell_centre(h3_index: str) -> Optional[Tuple[float, float]]:
    """(latitude, longitude) in degrees, or None for anything that is not a cell of an even resolution."""
    try:
        h = int(h3_index, 16)
    except (TypeError, ValueError):
        return None
    res, base = (h >> 52) & 15, (h >> 45) & 127
    if h >> 59 != 1 or (h >> 56) & 7 or res % 2 or base >= len(_BASE_CELLS):
        return None
    digits: List[int] = [(h >> (3 * (15 - r))) & 7 for r in range(1, res + 1)]
    if 7 in digits:
        return None
    home = _BASE_CELLS[base]
    face, pentagon = int(home[:2]), home[5] == "1"
    ijk: _Ijk = (int(home[2]), int(home[3]), int(home[4]))
    leading = next((d for d in digits if d), 0)
    if pentagon and leading == 1:
        return None                                  # the wedge a pentagon does not have
    if pentagon and leading == 5:
        digits = [_TURN_DIGIT_CW[d] for d in digits]
        leading = _TURN_DIGIT_CW[leading]

    on_home_face = not pentagon and (res == 0 or ijk == (0, 0, 0))
    for r, digit in enumerate(digits, start=1):
        finer = ((3, 0, 1), (1, 3, 0), (0, 1, 3)) if r % 2 else ((3, 1, 0), (0, 3, 1), (1, 0, 3))
        ijk = _add(_combine(ijk, *finer), _DIGIT_STEP[digit])
    if not on_home_face:
        moved = _cross_edge(face, ijk, res, pentagon and leading == 4)
        while moved is not None:
            face, ijk = moved
            moved = _cross_edge(face, ijk, res, False) if pentagon else None

    lat0, lon0, i_azimuth = _FACES[face]
    i, j = ijk[0] - ijk[2], ijk[1] - ijk[2]
    x, y = i - 0.5 * j, j * math.sqrt(3.0) / 2.0
    flat = math.hypot(x, y)
    if flat < 1e-12:
        return round(math.degrees(lat0), 4), round(math.degrees(lon0), 4)
    distance = math.atan(flat / _SQRT7 ** res * _RES0_GNOMONIC)
    azimuth = i_azimuth - math.atan2(y, x)
    lat = math.asin(max(-1.0, min(1.0, math.sin(lat0) * math.cos(distance) + math.cos(lat0) * math.sin(distance) * math.cos(azimuth))))
    lon = lon0 + math.atan2(math.sin(azimuth) * math.sin(distance) * math.cos(lat0), math.cos(distance) - math.sin(lat0) * math.sin(lat))
    return round(math.degrees(lat), 4), round((math.degrees(lon) + 180.0) % 360.0 - 180.0, 4)


__all__ = ["cell_centre"]
