"""
shared/utils/open_waters.py

Open Waters AIS (https://openwaters.io/api/ais/), read without an account and handed on in AISStream's shape, so nothing after the collector changes.

Its AISStream-compatible address needs a token, so this uses the native one. Without a token: two connections from one address, 100 square degrees
and 20 messages a second, above which messages are thinned. Free for non-commercial use, and every request names the program and a contact. Pure.
"""
from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any, Dict, Mapping, Optional, Sequence

from pydantic import BaseModel

from shared.utils.ais_areas import OPEN_WATERS

URL = "wss://ais.openwaters.io/v1/stream"
USER_AGENT = "Sentinel/1.0 (https://github.com/Anaji00/sentinel)"
# Ten connections a minute are allowed, and repeated refusals are held for up to a day.
FIRST_RETRY_SEC, LONGEST_RETRY_SEC = 10, 300


class Refused(Exception):
    """The server answered the subscription with an error. The socket stays open and would stay silent."""


class ShipReport(BaseModel):
    time: datetime
    mmsi: int
    msg_type: str
    message: Dict[str, Any]
    lat: Optional[float] = None
    lon: Optional[float] = None
    source: str = ""
    station: str = ""
    synthesized: bool = False


def subscription() -> str:
    return json.dumps({"type": "subscribe", "bbox": [list(box) for box in OPEN_WATERS.areas.values()]})


def _name(message: Mapping[str, Any]) -> str:
    part = message.get("ReportA")
    return str(message.get("Name") or (part.get("Name") if isinstance(part, Mapping) else "") or "").strip()


def as_aisstream(frame: Mapping[str, Any], wanted: Sequence[str]) -> Optional[Dict[str, Any]]:
    """One frame in AISStream's shape. None for a control frame or a message type nobody reads. Raises Refused on an error frame, and pydantic's
    ValidationError (a ValueError) on a ship report that is not one."""
    kind = frame.get("type")
    if kind == "error":
        raise Refused(str(frame.get("error") or "no reason given")[:200])
    if kind != "event" or frame.get("msg_type") not in wanted:
        return None
    report = ShipReport.model_validate(frame)
    at = report.time if report.time.tzinfo else report.time.replace(tzinfo=timezone.utc)
    return {
        "MessageType": report.msg_type,
        "MetaData": {
            "MMSI": report.mmsi, "ShipName": _name(report.message), "latitude": report.lat, "longitude": report.lon,
            "time_utc": at.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f +0000 UTC"),
        },
        "Message": {report.msg_type: report.message},
        # Who heard it. Open Waters asks for this to stay with each record, and anyone can send it unverified reports ("udp:", "peer:").
        "HeardBy": {"source": report.source, "station": report.station, "synthesized": report.synthesized},
    }


def heard_by(payload: Mapping[str, Any]) -> Optional[str]:
    """The receiver that heard a report handed on by `as_aisstream`, or None when it names none (AISStream never did)."""
    by = payload.get("HeardBy")
    return (str(by.get("station") or by.get("source") or "") or None) if isinstance(by, Mapping) else None


__all__ = ["FIRST_RETRY_SEC", "LONGEST_RETRY_SEC", "Refused", "ShipReport", "URL", "USER_AGENT", "as_aisstream", "heard_by", "subscription"]
