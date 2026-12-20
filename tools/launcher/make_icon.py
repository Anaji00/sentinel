"""Generate a multi-resolution Windows .ico icon for Sentinel.exe using Python stdlib only."""
from __future__ import annotations

import math
import struct
import sys
import zlib
from pathlib import Path


def _png_chunk(tag: bytes, data: bytes) -> bytes:
    crc = zlib.crc32(tag + data) & 0xFFFFFFFF
    return struct.pack(">I", len(data)) + tag + data + struct.pack(">I", crc)


def _encode_png(size: int, rgba: bytearray) -> bytes:
    raw = bytearray()
    stride = size * 4
    for y in range(size):
        raw.append(0)  # Filter type 0 (None)
        raw.extend(rgba[y * stride : (y + 1) * stride])
    ihdr = struct.pack(">IIBBBBB", size, size, 8, 6, 0, 0, 0)
    return (
        b"\x89PNG\r\n\x1a\n"
        + _png_chunk(b"IHDR", ihdr)
        + _png_chunk(b"IDAT", zlib.compress(bytes(raw), level=9))
        + _png_chunk(b"IEND", b"")
    )


def _blend(dst: tuple[int, int, int, int], src: tuple[int, int, int, int]) -> tuple[int, int, int, int]:
    sa = src[3] / 255.0
    da = dst[3] / 255.0
    out_a = sa + da * (1.0 - sa)
    if out_a <= 0.0:
        return (0, 0, 0, 0)
    r = int((src[0] * sa + dst[0] * da * (1.0 - sa)) / out_a)
    g = int((src[1] * sa + dst[1] * da * (1.0 - sa)) / out_a)
    b = int((src[2] * sa + dst[2] * da * (1.0 - sa)) / out_a)
    return (r, g, b, int(out_a * 255.0))


def _render_radar_icon(size: int) -> bytes:
    buf = bytearray(size * size * 4)
    cx = (size - 1) / 2.0
    cy = (size - 1) / 2.0
    radius = size * 0.46
    ring_outer = radius * 0.88
    ring_mid = radius * 0.56
    ring_inner = radius * 0.24
    ring_w = max(1.0, size * 0.032)

    for y in range(size):
        for x in range(size):
            dx = x - cx
            dy = y - cy
            dist = math.hypot(dx, dy)
            px = (0, 0, 0, 0)

            # Dark slate circular badge
            edge = radius - dist
            if edge > -1.0:
                alpha = int(max(0.0, min(1.0, edge + 0.5)) * 255)
                px = (15, 23, 42, alpha)

                # Subtle radar sweep sector (top-right quadrant)
                angle = math.atan2(dy, dx)  # -pi..pi
                if -math.pi * 0.62 <= angle <= -math.pi * 0.12 and dist <= ring_outer:
                    sweep_t = (angle + math.pi * 0.62) / (math.pi * 0.50)
                    px = _blend(px, (56, 189, 248, int(115 * sweep_t)))

                # Crosshair lines
                if dist <= ring_outer and (abs(dx) <= max(0.6, size * 0.015) or abs(dy) <= max(0.6, size * 0.015)):
                    px = _blend(px, (71, 85, 105, 150))

                # Concentric radar rings
                for r_val, col in (
                    (radius - ring_w * 0.5, (56, 189, 248, 245)),
                    (ring_mid, (56, 189, 248, 175)),
                    (ring_inner, (56, 189, 248, 140)),
                ):
                    delta = abs(dist - r_val)
                    if delta < ring_w:
                        a = int((1.0 - delta / ring_w) * col[3])
                        px = _blend(px, (col[0], col[1], col[2], a))

                # Sweep needle at -22 deg
                needle_angle = -math.pi * 0.12
                nx = math.cos(needle_angle)
                ny = math.sin(needle_angle)
                proj = dx * nx + dy * ny
                perp = abs(dx * (-ny) + dy * nx)
                if 0.0 <= proj <= ring_outer and perp <= max(0.9, size * 0.025):
                    px = _blend(px, (125, 211, 252, 235))

                # Center dot + active green blip
                if dist <= max(1.4, size * 0.065):
                    px = _blend(px, (241, 245, 249, 255))

                bx = cx + radius * 0.36
                by = cy - radius * 0.34
                bdist = math.hypot(x - bx, y - by)
                blip_r = max(1.3, size * 0.075)
                if bdist <= blip_r:
                    ba = int(max(0.0, min(1.0, (blip_r - bdist) / max(0.8, blip_r * 0.45))) * 255)
                    px = _blend(px, (34, 197, 94, ba))

            idx = (y * size + x) * 4
            buf[idx : idx + 4] = bytes(px)

    return _encode_png(size, buf)


def build_ico(output: Path) -> None:
    sizes = (16, 32, 48, 256)
    images = [_render_radar_icon(s) for s in sizes]
    header = struct.pack("<HHH", 0, 1, len(images))
    offset = 6 + 16 * len(images)
    entries = bytearray()
    for size, png in zip(sizes, images):
        dim = 0 if size == 256 else size
        entries.extend(struct.pack("<BBBBHHII", dim, dim, 0, 0, 1, 32, len(png), offset))
        offset += len(png)
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_bytes(header + bytes(entries) + b"".join(images))


def main() -> int:
    out = Path(sys.argv[1]) if len(sys.argv) > 1 else Path(__file__).resolve().parent / "sentinel.ico"
    build_ico(out)
    print(f"Wrote {out} ({out.stat().st_size} bytes)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
