"""
shared/utils/xlsx_lite.py

Rows of the first worksheet of an .xlsx file, standard library only: an xlsx
is a zip of XML parts, and reading values (no formulas, styles or dates as
dates) needs nothing more. Used for government spreadsheets such as ICE's
287(g) participating-agency list.
"""
from __future__ import annotations

import io
import re
import zipfile
import xml.etree.ElementTree as ET
from typing import List, Optional

_NS = {"m": "http://schemas.openxmlformats.org/spreadsheetml/2006/main"}
# "Strict Open XML" workbooks name the same elements under another address; the Census January releases of 2025 and 2026 are saved that way.
_STRICT_NS = b"http://purl.oclc.org/ooxml/spreadsheetml/main"
_COL = re.compile(r"([A-Z]+)")
# A few kilobytes of zip can unpack to gigabytes, and the container that reads these has 160 MB.
MAX_MEMBER_BYTES = 64 * 1024 * 1024


def read_member(z: zipfile.ZipFile, name: str, limit: int = MAX_MEMBER_BYTES) -> bytes:
    """One file out of a zip, refused when it declares more than `limit` bytes (zipfile stops a member at its declared size)."""
    size = z.getinfo(name).file_size
    if size > limit:
        raise ValueError(f"{name} unpacks to {size:,} bytes, over the {limit:,} limit")
    return z.read(name)


def _xml_part(z: zipfile.ZipFile, name: str) -> ET.Element:
    """One XML part, refused if it declares a document type: entity definitions are how a small file expands without limit."""
    data = read_member(z, name)
    if b"<!DOCTYPE" in data or b"<!ENTITY" in data:
        raise ValueError(f"{name} declares a document type, which a spreadsheet never needs")
    return ET.fromstring(data.replace(_STRICT_NS, _NS["m"].encode()))


def _col_index(ref: str) -> int:
    letters = _COL.match(ref)
    n = 0
    for ch in letters.group(1) if letters else "A":
        n = n * 26 + (ord(ch) - 64)
    return n - 1


def read_rows(data: bytes, sheet: int = 1) -> List[List[Optional[str]]]:
    """Every row of worksheet `sheet` (1-based) as strings; empty cells None."""
    z = zipfile.ZipFile(io.BytesIO(data))
    shared: List[str] = []
    if "xl/sharedStrings.xml" in z.namelist():
        for si in _xml_part(z, "xl/sharedStrings.xml").findall("m:si", _NS):
            shared.append("".join(t.text or "" for t in si.iter(f"{{{_NS['m']}}}t")))
    root = _xml_part(z, f"xl/worksheets/sheet{sheet}.xml")
    rows: List[List[Optional[str]]] = []
    for row in root.iter(f"{{{_NS['m']}}}row"):
        cells: List[Optional[str]] = []
        for c in row.findall("m:c", _NS):
            i = _col_index(c.get("r", "A"))
            while len(cells) < i:
                cells.append(None)
            t = c.get("t")
            if t == "inlineStr":
                val: Optional[str] = "".join(x.text or "" for x in c.iter(f"{{{_NS['m']}}}t"))
            else:
                v = c.find("m:v", _NS)
                val = v.text if v is not None else None
                if t == "s" and val is not None:
                    val = shared[int(val)]
            cells.append(val)
        rows.append(cells)
    return rows


__all__ = ["MAX_MEMBER_BYTES", "read_member", "read_rows"]
