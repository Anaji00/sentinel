"""
shared/utils/prediction_exposure.py

Which commodities an odds market's question bears on, as `exposes:` tags. Commodities only: a question naming a war or a strait
moves a barrel before it moves a company, and tagging companies would make every geopolitics bet a stock event. Pure.
"""
from __future__ import annotations

from typing import List, Optional

from shared.utils.headline_mapping import map_headline
from shared.utils.osint_bridges import text_exposure_tags


def commodity_tags(question: Optional[str]) -> List[str]:
    """`exposes:XX=F` tags for a market's question, empty for most."""
    tags = [f"exposes:{a.symbol}" for a in map_headline(question)] + text_exposure_tags(question)
    return list(dict.fromkeys(t for t in tags if t.endswith("=F")))
