"""Read part of a GeoTIFF without a raster library. Pure; the caller fetches the bytes.

The satellite archives used by collector-ships publish cloud-optimised GeoTIFFs: the first few kilobytes say where each
block of the picture sits in the file, so one bay can be read out of a 200 MB scene with a handful of ranged requests.
rasterio does this and is in no image here; numpy and zlib are.

    info = parse_header(first_bytes)[0]              # one entry per resolution, full size first
    for block in blocks_for(info, row0, row1, col0, col1): ... fetch block.offset, block.size ...
    picture = assemble(info, {block: bytes}, row0, row1, col0, col1)

Supported: little- and big-endian classic TIFF, one band, tiles or strips, stored plain, deflate or LZW, predictors 1 to 3.
Anything else raises GeoTiffError; a picture that cannot be read must not come back as an empty sea.
"""
from __future__ import annotations

import struct
import zlib
from dataclasses import dataclass
from typing import Dict, List, Mapping, Optional, Tuple

import numpy as np

_TYPE_SIZE = {1: 1, 2: 1, 3: 2, 4: 4, 5: 8, 6: 1, 7: 1, 8: 2, 9: 4, 10: 8, 11: 4, 12: 8}
_TYPE_CODE = {1: "B", 3: "H", 4: "I", 6: "b", 8: "h", 9: "i", 11: "f", 12: "d"}
MAX_PIXELS = 200_000_000


class GeoTiffError(ValueError):
    """The bytes are not a picture this module can read."""


class NeedMoreBytes(GeoTiffError):
    """The header runs past the bytes given; fetch at least `needed`."""

    def __init__(self, needed: int):
        super().__init__(f"header needs {needed} bytes")
        self.needed = needed


@dataclass(frozen=True)
class Block:
    row: int
    col: int
    offset: int
    size: int


@dataclass(frozen=True)
class TiffImage:
    width: int
    height: int
    block_width: int
    block_height: int
    dtype: str
    compression: int
    predictor: int
    offsets: Tuple[int, ...]
    sizes: Tuple[int, ...]
    # Easting and northing (or longitude and latitude) of the top-left corner, and the pixel's size. None on an overview.
    origin: Optional[Tuple[float, float]] = None
    pixel: Optional[Tuple[float, float]] = None
    epsg: Optional[int] = None
    # A tile is stored whole even where it hangs over the edge; the last strip is cut to the picture.
    tiled: bool = True

    @property
    def blocks_across(self) -> int:
        return -(-self.width // self.block_width)


def _values(data: bytes, endian: str, kind: int, count: int, raw: bytes) -> Tuple:
    size = _TYPE_SIZE.get(kind)
    if size is None:
        return ()
    total = size * count
    if total > 4:
        start = struct.unpack(endian + "I", raw)[0]
        if start + total > len(data):
            raise NeedMoreBytes(start + total)
        raw = data[start:start + total]
    code = _TYPE_CODE.get(kind)
    return struct.unpack(f"{endian}{count}{code}", raw[:total]) if code else ()


def _epsg(geo_keys: Tuple[int, ...]) -> Optional[int]:
    for i in range(4, len(geo_keys) - 3, 4):
        key, location, _count, value = geo_keys[i:i + 4]
        if key in (3072, 2048) and location == 0 and value != 32767:
            return int(value)
    return None


def parse_header(data: bytes) -> List[TiffImage]:
    """Every picture in the file: the full one, then its smaller copies. NeedMoreBytes when `data` stops inside the header."""
    if len(data) < 8 or data[:2] not in (b"II", b"MM"):
        raise GeoTiffError("not a TIFF")
    endian = "<" if data[:2] == b"II" else ">"
    magic, offset = struct.unpack(endian + "HI", data[2:8])
    if magic != 42:
        raise GeoTiffError(f"unsupported TIFF kind {magic}")
    images: List[TiffImage] = []
    seen = set()
    while offset and offset not in seen:
        seen.add(offset)
        if offset + 2 > len(data):
            raise NeedMoreBytes(offset + 4096)
        entries = struct.unpack(endian + "H", data[offset:offset + 2])[0]
        end = offset + 2 + entries * 12 + 4
        if end > len(data):
            raise NeedMoreBytes(end)
        tags: Dict[int, Tuple] = {}
        for i in range(entries):
            at = offset + 2 + i * 12
            tag, kind, count = struct.unpack(endian + "HHI", data[at:at + 8])
            tags[tag] = _values(data, endian, kind, count, data[at + 8:at + 12])
        images.append(_image(tags, endian))
        offset = struct.unpack(endian + "I", data[end - 4:end])[0]
    if not images:
        raise GeoTiffError("no picture in the file")
    return images


def _image(tags: Mapping[int, Tuple], endian: str) -> TiffImage:
    try:
        width, height = int(tags[256][0]), int(tags[257][0])
        bits, compression = int(tags[258][0]), int(tags.get(259, (1,))[0])
    except (KeyError, IndexError) as exc:
        raise GeoTiffError(f"missing tag {exc}") from exc
    if int(tags.get(277, (1,))[0]) != 1:
        raise GeoTiffError("more than one band")
    if width <= 0 or height <= 0:
        raise GeoTiffError("empty picture")
    kind = {1: "u", 2: "i", 3: "f"}.get(int(tags.get(339, (1,))[0]))
    if kind is None or bits not in (8, 16, 32, 64):
        raise GeoTiffError("unsupported number format")
    if 322 in tags:
        block_w, block_h, offsets, sizes = int(tags[322][0]), int(tags[323][0]), tags.get(324, ()), tags.get(325, ())
    else:
        block_w, block_h = width, min(height, int(tags.get(278, (height,))[0]))
        offsets, sizes = tags.get(273, ()), tags.get(279, ())
    expected = -(-width // block_w) * -(-height // block_h) if block_w and block_h else 0
    if not expected or len(offsets) != expected or len(sizes) != expected:
        raise GeoTiffError("the block table does not fit the picture")
    scale, tie = tags.get(33550), tags.get(33922)
    origin = pixel = None
    if scale and tie and len(tie) >= 6:
        pixel = (float(scale[0]), float(scale[1]))
        origin = (float(tie[3]) - float(tie[0]) * pixel[0], float(tie[4]) + float(tie[1]) * pixel[1])
    return TiffImage(width, height, block_w, block_h, f"{endian}{kind}{bits // 8}", compression, int(tags.get(317, (1,))[0]),
                     tuple(int(x) for x in offsets), tuple(int(x) for x in sizes), origin, pixel, _epsg(tags.get(34735, ())), 322 in tags)


def blocks_for(image: TiffImage, row0: int, row1: int, col0: int, col1: int) -> List[Block]:
    """The blocks holding rows row0..row1 and columns col0..col1 (ends excluded). A block of size 0 is stored as empty."""
    row0, col0 = max(0, row0), max(0, col0)
    row1, col1 = min(image.height, row1), min(image.width, col1)
    if row0 >= row1 or col0 >= col1:
        return []
    out = []
    for r in range(row0 // image.block_height, (row1 - 1) // image.block_height + 1):
        for c in range(col0 // image.block_width, (col1 - 1) // image.block_width + 1):
            i = r * image.blocks_across + c
            out.append(Block(r, c, image.offsets[i], image.sizes[i]))
    return out


def _lzw(data: bytes) -> bytes:
    """TIFF's LZW: most significant bit first, and the code grows one bit early."""
    out = bytearray()
    table: List[bytes] = []
    width, buffer, held, previous = 9, 0, 0, b""
    for byte in data:
        buffer = (buffer << 8) | byte
        held += 8
        if held < width:
            continue
        held -= width
        code = buffer >> held
        buffer &= (1 << held) - 1
        if code == 256:
            table, width, previous = [bytes((i,)) for i in range(256)] + [b"", b""], 9, b""
            continue
        if code == 257:
            break
        if code < len(table):
            entry = table[code]
        elif previous and code == len(table):
            entry = previous + previous[:1]
        else:
            raise GeoTiffError("damaged LZW block")
        out += entry
        if previous:
            table.append(previous + entry[:1])
        previous = entry
        if len(table) >= (1 << width) - 1 and width < 12:
            width += 1
    return bytes(out)


def decode_block(image: TiffImage, raw: bytes, rows: int) -> np.ndarray:
    """One block's bytes as an array of `rows` by the block's width."""
    item = np.dtype(image.dtype).itemsize
    expected = rows * image.block_width * item
    if image.compression == 1:
        data = raw
    elif image.compression in (8, 32946):
        worker = zlib.decompressobj()
        try:
            data = worker.decompress(raw, expected + 1)
        except zlib.error as exc:
            raise GeoTiffError(f"damaged block: {exc}") from exc
    elif image.compression == 5:
        data = _lzw(raw)
    else:
        raise GeoTiffError(f"unsupported compression {image.compression}")
    if len(data) < expected:
        raise GeoTiffError(f"block holds {len(data)} of {expected} bytes")
    data = data[:expected]
    if image.predictor == 1:
        return np.frombuffer(data, dtype=image.dtype).reshape(rows, image.block_width)
    if image.predictor == 2 and image.dtype[1] != "f":
        block = np.frombuffer(data, dtype=image.dtype).reshape(rows, image.block_width)
        return np.cumsum(block, axis=1, dtype=np.dtype(image.dtype).newbyteorder("="))
    if image.predictor == 3 and image.dtype[1] == "f":
        planes = np.cumsum(np.frombuffer(data, dtype=np.uint8).reshape(rows, -1), axis=1, dtype=np.uint8)
        big = planes.reshape(rows, item, image.block_width).transpose(0, 2, 1).copy()
        return big.view(f">f{item}").reshape(rows, image.block_width).astype(f"=f{item}")
    raise GeoTiffError(f"unsupported predictor {image.predictor} for {image.dtype}")


def assemble(image: TiffImage, blocks: Mapping[Block, bytes], row0: int, row1: int, col0: int, col1: int) -> np.ndarray:
    """The window as one array. Parts outside the picture, and blocks stored empty, are 0."""
    if (row1 - row0) * (col1 - col0) > MAX_PIXELS:
        raise GeoTiffError("window too large")
    out = np.zeros((row1 - row0, col1 - col0), dtype=np.dtype(image.dtype).newbyteorder("="))
    for block in blocks_for(image, row0, row1, col0, col1):
        if block.size == 0:
            continue
        if block not in blocks:
            raise GeoTiffError(f"block {block.row},{block.col} was not fetched")
        top, left = block.row * image.block_height, block.col * image.block_width
        rows = image.block_height if image.tiled else min(image.block_height, image.height - top)
        part = decode_block(image, blocks[block], rows)
        r0, r1 = max(row0, top), min(row1, top + rows, image.height)
        c0, c1 = max(col0, left), min(col1, left + image.block_width, image.width)
        out[r0 - row0:r1 - row0, c0 - col0:c1 - col0] = part[r0 - top:r1 - top, c0 - left:c1 - left]
    return out


__all__ = ["Block", "GeoTiffError", "NeedMoreBytes", "TiffImage", "assemble", "blocks_for", "decode_block", "parse_header"]
