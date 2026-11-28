"""Cypher fragment for looking an entity up by name without crossing node kinds (Neo4j audit 18 Nov, item N9). No I/O.

Seventy two-letter codes (PG, SO, PH, ES, MA, ...) exist as a Company and also as a Flag and a Country, and an unlabelled `MATCH (n) WHERE n.name = $x` returns all
of them. `prefer_instruments` drops a non-instrument hit only when an instrument hit has the same name, so a name that is only a flag (CHINA) or a vessel still resolves
and one lookup for several ids cannot lose a vessel because another id was a company."""
from __future__ import annotations

import re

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


__all__ = ["INSTRUMENT_LABELS", "prefer_instruments"]
