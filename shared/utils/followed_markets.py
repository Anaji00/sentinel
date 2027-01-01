"""The outcome tokens the Polymarket collector follows, kept across its restarts and reconnects. Pure; no I/O.

Each pass looks up at most 60 markets, and the connection keeps what earlier passes asked for, so the collector came to follow far more than 60 over
hours. All of that lived in memory. After a restart it began again with 60: on 1 January 2027 stored bets fell from 755 in 15 minutes to 1, and the
night before they took two hours to come back.
"""
from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Iterator, List, Mapping, Optional, Sequence, Tuple

from shared.utils.bet_orders import is_sports_match
from shared.utils.prediction_markets import slug_is_relevant
from shared.utils.quiet_failures import swallowed
from shared.utils.switches import SWEEP_SKIPS_MATCHES, set_on

KEY = "sentinel:polymarket:followed_tokens"      # hash, token to `entry`
KEPT_SEC = 7 * 86400                             # since a pass last looked the market up
AFTER_END = timedelta(days=1)                    # a market can trade on for some hours past its stated end
MAX_TOKENS = 2000
PER_FRAME = 500


def entry(label: str, meta: Mapping[str, Any], now: float) -> str:
    return json.dumps({"label": label, "meta": meta, "at": now})


def from_trade(payload: Mapping[str, Any], at: float) -> Optional[Tuple[str, str]]:
    """(token, entry) rebuilt from a stored raw trade, for the first start with this record (scripts/seed_followed_tokens.py)."""
    token, slug = str(payload.get("asset_id") or ""), str(payload.get("market_slug") or "")
    if not token or not slug:
        return None
    meta = {k: payload.get(k) for k in ("outcome_name", "outcome_index", "outcome_names", "outcome_prices", "market_volume_usd", "resolution_date",
                                        "choice_name", "choice_space", "choice_prices", "event_title", "event_slug", "is_multi_choice")}
    return token, entry(str(payload.get("asset_label") or "UNKNOWN"), {**meta, "slug": slug, "question": payload.get("market_question") or ""}, at)


def _open(meta: Mapping[str, Any], now: float) -> bool:
    text = str(meta.get("resolution_date") or "")
    if not text:
        return True
    try:
        end = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return True
    end = end if end.tzinfo else end.replace(tzinfo=timezone.utc)
    return datetime.fromtimestamp(now, timezone.utc) <= end + AFTER_END


def _skipped(slug: str) -> bool:
    return set_on(SWEEP_SKIPS_MATCHES) and is_sports_match(slug) and not slug_is_relevant(slug)


def read_back(rows: Mapping[Any, Any], now: float) -> Tuple[Dict[str, Dict[str, Any]], List[str]]:
    """(token to {"label", "meta"}, newest first and at most MAX_TOKENS; the tokens to forget)."""
    good: List[Tuple[float, str, Dict[str, Any]]] = []
    gone: List[str] = []
    for raw_token, blob in rows.items():
        token = raw_token.decode() if isinstance(raw_token, bytes) else str(raw_token)
        try:
            row = json.loads(blob)
            at, label, meta = float(row["at"]), str(row["label"]), dict(row["meta"])
        except (KeyError, TypeError, ValueError) as exc:
            swallowed("followed_markets.read_back", exc)
            gone.append(token)
            continue
        if now - at > KEPT_SEC or not _open(meta, now) or _skipped(str(meta.get("slug") or "")):
            gone.append(token)
        else:
            good.append((at, token, {"label": label, "meta": meta}))
    good.sort(key=lambda g: (-g[0], g[1]))
    return {token: row for _, token, row in good[:MAX_TOKENS]}, gone + [token for _, token, _ in good[MAX_TOKENS:]]


def frames(tokens: Sequence[str]) -> Iterator[List[str]]:
    """The tokens in lists short enough for one message."""
    for i in range(0, len(tokens), PER_FRAME):
        yield list(tokens[i:i + PER_FRAME])


__all__ = ["KEPT_SEC", "KEY", "MAX_TOKENS", "PER_FRAME", "entry", "frames", "from_trade", "read_back"]
