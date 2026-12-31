"""Text fields of a model's answer that are shortened, not refused, when the model runs over their length (LONG_ANSWERS_KEPT, 31 Dec 2026).

One long sentence threw away the whole reply, and an activist filing whose key sentence passed 400 characters was set aside for good after two
tries. theme_story.clipped does the same for the theme watch, but ends in an ellipsis, which a quote checked word for word cannot carry."""
from __future__ import annotations

from typing import Any

from pydantic import BeforeValidator

from shared.utils import switches


def shortened(limit: int, quote: bool = False) -> Any:
    """For Annotated[str, ...] beside Field(max_length=limit). A quote is cut at a word with nothing added, so it still stands in its source."""
    def cut(value: Any) -> Any:
        if not isinstance(value, str) or len(value) <= limit or not switches.set_on(switches.LONG_ANSWERS_KEPT):
            return value
        room = limit if quote else limit - 1
        head = value[:room + 1]
        kept = head.rsplit(" ", 1)[0] if " " in head else value[:room]
        return kept if quote else kept.rstrip() + "\u2026"
    return BeforeValidator(cut)


__all__ = ["shortened"]
