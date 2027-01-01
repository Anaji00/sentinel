"""Reading satellite pictures without a raster library, and finding ships in them."""
import struct
import zlib

import numpy as np
import pytest
from scipy import ndimage

from shared.utils import geotiff, utm
from shared.utils import ship_detect as sd
from shared.utils.ship_detect import Hull, grey_png, picture, scan_photo, scan_radar

RNG = np.random.default_rng(7)


def _tiff(values: np.ndarray, block: int = 64, predictor: int = 2) -> bytes:
    """A tiled, deflate-compressed GeoTIFF, laid out like the archives' files."""
    rows, cols = values.shape
    blocks = []
    for r in range(0, rows, block):
        for c in range(0, cols, block):
            tile = np.zeros((block, block), values.dtype)
            part = values[r:r + block, c:c + block]
            tile[:part.shape[0], :part.shape[1]] = part
            if predictor == 2:
                tile = np.diff(tile, axis=1, prepend=np.zeros((block, 1), values.dtype)).astype(values.dtype)
            blocks.append(zlib.compress(tile.tobytes()))
    n, tags = len(blocks), 14
    extra = 8 + 2 + tags * 12 + 4
    scale, tie = struct.pack("<3d", 10, 10, 0), struct.pack("<6d", 0, 0, 0, 400_000, 2_900_000, 0)
    keys = struct.pack("<8H", 1, 1, 0, 1, 3072, 0, 1, 32640)
    offsets_at = extra + len(scale) + len(tie) + len(keys)
    data_at = offsets_at + 8 * n
    offsets = [data_at + sum(len(b) for b in blocks[:i]) for i in range(n)]
    entries = [(256, 3, 1, cols), (257, 3, 1, rows), (258, 3, 1, values.dtype.itemsize * 8), (259, 3, 1, 8), (277, 3, 1, 1), (317, 3, 1, predictor),
               (322, 3, 1, block), (323, 3, 1, block), (324, 4, n, offsets_at), (325, 4, n, offsets_at + 4 * n), (339, 3, 1, 1),
               (33550, 12, 3, extra), (33922, 12, 6, extra + 24), (34735, 3, 8, extra + 72)]
    head = b"II*\0" + struct.pack("<IH", 8, tags)
    for tag, kind, count, value in entries:
        head += struct.pack("<HHI", tag, kind, count) + (struct.pack("<HH", value, 0) if kind == 3 and count == 1 else struct.pack("<I", value))
    return (head + struct.pack("<I", 0) + scale + tie + keys + struct.pack(f"<{n}I", *offsets)
            + struct.pack(f"<{n}I", *(len(b) for b in blocks)) + b"".join(blocks))


def _window(data: bytes, *box: int) -> np.ndarray:
    image = geotiff.parse_header(data)[0]
    blocks = {b: data[b.offset:b.offset + b.size] for b in geotiff.blocks_for(image, *box)}
    return geotiff.assemble(image, blocks, *box)


@pytest.mark.parametrize("kind", ["u1", "u2"])
def test_a_window_reads_back_exactly_across_block_edges(kind):
    values = RNG.integers(0, 250, (200, 150)).astype(kind)
    data = _tiff(values)
    image = geotiff.parse_header(data)[0]
    assert (image.epsg, image.origin, image.pixel) == (32640, (400_000.0, 2_900_000.0), (10.0, 10.0))
    assert np.array_equal(_window(data, 30, 170, 50, 150), values[30:170, 50:150])


def test_a_short_header_says_how_much_more_to_fetch():
    data = _tiff(np.zeros((300, 300), "u2"))
    with pytest.raises(geotiff.NeedMoreBytes) as more:
        geotiff.parse_header(data[:200])
    assert 200 < more.value.needed <= len(data)


def test_a_damaged_or_missing_block_is_an_error_not_an_empty_sea():
    data = _tiff(np.ones((64, 64), "u2"))
    image = geotiff.parse_header(data)[0]
    block = geotiff.blocks_for(image, 0, 64, 0, 64)[0]
    with pytest.raises(geotiff.GeoTiffError):
        geotiff.assemble(image, {block: b"\0" * block.size}, 0, 64, 0, 64)
    with pytest.raises(geotiff.GeoTiffError):
        geotiff.assemble(image, {}, 0, 64, 0, 64)
    with pytest.raises(geotiff.GeoTiffError):
        geotiff.parse_header(b"<html>not a picture</html>")


def test_lzw_blocks_decode():
    # 'aaaaaa' as the TIFF standard packs it: clear, a, aa, aaa, end, nine bits each.
    bits = "".join(f"{c:09b}" for c in (256, 97, 258, 259, 257))
    raw = int(bits.ljust(48, "0"), 2).to_bytes(6, "big")
    assert geotiff._lzw(raw) == b"aaaaaa"


@pytest.mark.parametrize("lat,lon,epsg,east,north", [
    (0.0, 57.0, 32640, 500_000.0, 0.0),
    (26.5, 56.2, 32640, 420_301.0, 2_931_300.0),
    (-34.0, 18.5, 32734, 268_900.0, 6_235_200.0),
])
def test_utm_agrees_with_published_values_and_round_trips(lat, lon, epsg, east, north):
    assert utm.epsg_for(lat, lon) == epsg
    x, y = utm.to_utm(lat, lon, epsg)
    assert abs(x - east) < 250 and abs(y - north) < 250
    back = utm.from_utm(x, y, epsg)
    assert back[0] == pytest.approx(lat, abs=1e-9) and back[1] == pytest.approx(lon, abs=1e-9)


def _sea(rows=600, cols=600) -> np.ndarray:
    return RNG.normal(120, 12, (rows, cols)).clip(1, None)


def _draw(sea: np.ndarray, row: int, col: int, length: int, width: int, value: float, turn: float = 0.0) -> None:
    """A solid hull `length` by `width` pixels, `turn` degrees clockwise from north."""
    y, x = np.mgrid[:sea.shape[0], :sea.shape[1]]
    a = np.radians(turn)
    along = (x - col) * np.sin(a) - (y - row) * np.cos(a)
    across = (x - col) * np.cos(a) + (y - row) * np.sin(a)
    sea[(abs(along) <= length / 2) & (abs(across) <= width / 2)] = value


def test_a_tanker_is_found_and_measured():
    sea = _sea()
    _draw(sea, 300, 250, 33, 6, 2500, 60)
    hulls = scan_photo(sea.astype("u2"), np.full(sea.shape, 6)).hulls
    assert len(hulls) == 1
    h = hulls[0]
    assert (round(h.row), round(h.col)) == (300, 250)
    assert 310 <= h.length_m <= 360 and h.width_m <= 110 and abs(h.axis_deg - 60) < 4
    assert h.counted and not h.fast_craft and h.heading_deg is None


def test_a_speedboat_with_a_wake_is_not_counted_and_shows_its_heading():
    sea = _sea()
    # Bright at the bow, fading behind it: heading south.
    for i in range(24):
        sea[300 - i, 249:252] += 2400 * max(0.0, 1 - i / 14) + 500 * (i >= 5) * (1 - i / 24)
    hulls = scan_photo(sea.astype("u2"), np.full(sea.shape, 6)).hulls
    assert len(hulls) == 1 and hulls[0].fast_craft and not hulls[0].counted
    assert abs(hulls[0].heading_deg - 180) < 8


def test_cloud_flecks_are_not_ships():
    sea = _sea()
    y, x = np.mgrid[:600, :600]
    for r, c in ((150, 150), (300, 420), (450, 200)):
        sea += 2500 * np.exp(-(((x - c) / 5) ** 2 + ((y - r) / 14) ** 2) / 2)
    assert scan_photo(sea.astype("u2"), np.full(sea.shape, 6)).hulls == ()


def test_a_line_of_foam_is_not_a_ship_and_a_ship_with_a_long_wake_still_is():
    """Where currents meet in the Taiwan Strait, foam lies in lines kilometres long, and their brightest pieces passed every other test."""
    sea = _sea()
    _draw(sea, 300, 150, 160, 2, 310, 20)
    _draw(sea, 300, 150, 12, 3, 1100, 20)
    _draw(sea, 317, 424, 20, 3, 600, 20)                                    # the wake leaves at one end only
    _draw(sea, 300, 430, 24, 5, 2500, 20)
    before = sd._is_foam
    try:
        sd._is_foam = lambda *_: False
        assert len(scan_photo(sea.astype("u2"), np.full(sea.shape, 6)).hulls) == 2
    finally:
        sd._is_foam = before
    assert [round(h.col, -1) for h in scan_photo(sea.astype("u2"), np.full(sea.shape, 6)).hulls] == [430]


def test_a_ship_the_class_map_calls_cloud_is_kept_and_a_bank_of_cloud_is_not_searched():
    sea, scl = _sea(), np.full((600, 600), 6)
    _draw(sea, 300, 150, 20, 5, 3000)
    scl[285:316, 144:157] = 9
    sea[:, 400:] = 4000
    scl[:, 400:] = 9
    scan = scan_photo(sea.astype("u2"), scl)
    assert len(scan.hulls) == 1 and scan.searched < 600 * 400


def test_land_from_the_map_is_not_searched():
    sea, land = _sea(), np.zeros((600, 600), bool)
    sea[:200] = 2500
    land[:200] = True
    assert scan_photo(sea.astype("u2"), np.full(sea.shape, 6), land).hulls == ()


def test_a_scene_with_no_data_finds_nothing_and_says_it_searched_nothing():
    scan = scan_photo(np.zeros((300, 300), "u2"), np.zeros((300, 300), "u1"))
    assert scan.hulls == () and scan.searched == 0


def test_radar_finds_steel_in_speckle_and_not_rough_water():
    # Four looks of speckle over water at -18 dB, with a windy half at -12 dB.
    power = RNG.gamma(4, 0.016 / 4, (500, 500))
    power[:, 300:] *= 4
    _draw(power, 200, 120, 14, 3, 3.0, 30)
    _draw(power, 350, 400, 10, 3, 4.0, 120)
    everywhere, no_land = np.ones(power.shape, bool), np.zeros(power.shape, bool)
    hulls = scan_radar(power, everywhere, no_land).hulls
    assert sorted((round(h.row / 10), round(h.col / 10)) for h in hulls) == [(20, 12), (35, 40)]
    assert all(h.heading_deg is None for h in hulls)


def _radar_ship(length_m, turn, glare=0.0, deck=0.8):
    """A ship as Sentinel-1 shows it at 20 m: bright bridge, dimmer deck, blurred, with glare streaking out from the bridge."""
    fine = np.zeros((1200, 1200))                                   # 5 m pixels
    _draw(fine, 600, 600, length_m // 5, 10, deck, turn)
    a, off = np.radians(turn), length_m / 10 - 6
    r, c = int(600 - off * np.cos(a)), int(600 + off * np.sin(a))
    fine[r - 4:r + 5, c - 4:c + 5] = 8
    blurred = ndimage.gaussian_filter(fine, 2.0)
    streak = np.zeros_like(fine)
    streak[r - 34:r + 35, c - 3:c + 4] = glare
    sea = RNG.gamma(4, 0.016 / 4, (300, 300))
    return sea + (blurred + streak).reshape(300, 4, 300, 4).mean((1, 3))


@pytest.mark.parametrize("length, turn", [(180, 20), (250, 75), (330, 0), (330, 100), (400, 45)])
def test_radar_measures_the_ship_and_not_its_blur(length, turn):
    power = _radar_ship(length, turn)
    hulls = scan_radar(power, np.ones(power.shape, bool), np.zeros(power.shape, bool)).hulls
    assert len(hulls) == 1 and abs(hulls[0].length_m - length) <= 40 and hulls[0].width_m <= 100


def test_a_streak_of_glare_along_the_ship_is_not_ship():
    power = _radar_ship(300, 0, glare=0.5, deck=8.0)
    hulls = scan_radar(power, np.ones(power.shape, bool), np.zeros(power.shape, bool)).hulls
    assert len(hulls) == 1 and hulls[0].length_m <= 340          # the whole patch is 480 m long


def _with_glare(*ships, peak=60.0):
    """Ships of (length, beam, offset across) in metres, side by side, each with a bridge that throws a cross of glare."""
    fine = np.zeros((1200, 1200))
    for length, beam, off in ships:
        col, r = 600 + off // 5, 600 + length // 10 - 6
        _draw(fine, 600, col, length // 5, beam // 5, 3.0)
        fine[r - 4:r + 5, col - 4:col + 5] = peak
        fine[r - 1:r + 2, col - 60:col + 61] = np.maximum(fine[r - 1:r + 2, col - 60:col + 61], peak / 100)
    return RNG.gamma(4, 0.004, (300, 300)) + ndimage.gaussian_filter(fine, 2.0).reshape(300, 4, 300, 4).mean((1, 3))


def _seen_by_radar(power):
    return scan_radar(power, np.ones(power.shape, bool), np.zeros(power.shape, bool)).hulls


def test_a_big_ship_is_not_lost_in_its_own_glare():
    hulls = _seen_by_radar(_with_glare((330, 60, 0)))             # the whole patch is some 600 m wide
    assert len(hulls) == 1 and abs(hulls[0].length_m - 330) <= 40


def test_two_big_ships_side_by_side_in_glare_are_not_told_as_one():
    assert _seen_by_radar(_with_glare((330, 60, 0), (330, 60, 70))) == ()


def test_a_dim_island_is_not_a_ship():
    # As the drilling islands off Long Beach look: 320 by 240 m, rough, brighter down the middle, nowhere near as bright as a ship's bridge.
    island = np.random.default_rng(1).gamma(4, 0.004, (300, 300))
    _draw(island, 150, 150, 15, 11, 1.0)
    island[143:158, 148:153] = 9.0
    assert _seen_by_radar(island) == ()
    assert len(_seen_by_radar(island * np.where(island > 5, 5, 1))) == 1, "only its brightness tells it from a ship"


def test_a_picture_is_a_small_png_even_at_the_edge_of_the_scene():
    png = picture(_sea(100, 100), 2, 98)
    assert png[:8] == b"\x89PNG\r\n\x1a\n" and struct.unpack(">II", png[16:24]) == (64, 64)
    assert zlib.decompress(grey_png(np.zeros((2, 3), "u1"))[41:-16]) == b"\0" * 8


def test_what_counts_as_a_large_hull():
    assert Hull(0, 0, 200, 60, 0, 9).counted
    assert not Hull(0, 0, 110, 40, 0, 9).counted
    assert not Hull(0, 0, 150, 40, 0, 9, heading_deg=10).counted
    assert Hull(0, 0, 250, 70, 0, 9, heading_deg=10).counted
