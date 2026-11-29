"""Cypher fragment for looking an entity up by name without crossing node kinds (Neo4j audit 18 Nov, item N9). No I/O.

Seventy two-letter codes (PG, SO, PH, ES, MA, ...) exist as a Company and also as a Flag and a Country, and an unlabelled `MATCH (n) WHERE n.name = $x` returns all
of them. `prefer_instruments` drops a non-instrument hit only when an instrument hit has the same name, so a name that is only a flag (CHINA) or a vessel still resolves
and one lookup for several ids cannot lose a vessel because another id was a company."""
from __future__ import annotations

import math
import re
from datetime import datetime, timezone

INSTRUMENT_LABELS = ("Company", "Index", "Commodity", "CryptoAsset")
_VAR = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def prefer_instruments(var: str = "n") -> str:
    """A Cypher fragment to place after `MATCH (var) WHERE <lookup>`; it keeps every hit except a non-instrument sharing a name with an instrument hit."""
    if not _VAR.match(var):
        raise ValueError(f"not a Cypher variable name: {var!r}")
    is_inst = lambda v: " OR ".join(f"{v}:{label}" for label in INSTRUMENT_LABELS)
    return (
        f"WITH collect({var}) AS hits UNWIND hits AS {var} "
        f"WITH {var}, hits WHERE ({is_inst(var)}) "
        f"OR NOT any(x IN hits WHERE ({is_inst('x')}) AND x.name = {var}.name)"
    )


def edge_epoch_seconds(value: object) -> float:
    """A relationship's update time as epoch seconds, 0.0 when it has none or cannot be read. Writers store epoch milliseconds, epoch seconds, and on a
    few edges a Neo4j DateTime; comparing that with a number raised, and every link of the entity was lost with it (NVDA, 28 Nov 2026)."""
    to_native = getattr(value, "to_native", None)
    if callable(to_native):
        value = to_native()
    if isinstance(value, str):
        try:
            value = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            return 0.0
    if isinstance(value, datetime):
        return (value if value.tzinfo else value.replace(tzinfo=timezone.utc)).timestamp()
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value <= 0:
        return 0.0
    return value / 1000.0 if value > 1e11 else float(value)


__all__ = ["INSTRUMENT_LABELS", "edge_epoch_seconds", "prefer_instruments"]
