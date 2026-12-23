"""Do vectors stored before the sentence-transformers 5 upgrade (23 Dec 2026) still match what the installed library gives for the same text?

Read-only: it reads points from Qdrant, encodes their text again and prints the cosine similarities. It writes nothing. It loads its own copy
of the model, so it runs in a container of its own that is removed afterwards, not inside the live correlator.
Run (Git Bash, from the repository, after `make build`):
  docker compose run --rm --no-deps -T correlation python - < scripts/check_embedding_match.py
Options go after the dash: `python - --sample 100 --before 2026-12-23T23:00:00+00:00`.

A stored point has no entity flags and may have been written before the text's present format, so some points differ for reasons of their own.
A change of library moves every point, so the verdict asks for most of the sample, not all of it. Exit code: 0 match, 1 differ, 2 no answer.
"""
from __future__ import annotations

import argparse
import asyncio
import os
import sys
from datetime import datetime
from types import SimpleNamespace
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

import numpy as np

SAME = 0.999                    # cosine at or above this is the same vector for every threshold in use
MOST = 0.5                      # the share of the sample that has to be the same
MIN_SAMPLE = 10
HEADLINE_STORED = 160           # soft_correlator.store cuts the headline here, so a longer one cannot be encoded again
UPGRADED = "2026-12-23T23:00:00+00:00"
PAGE, MAX_PAGES = 256, 40


def stored_text(payload: Mapping[str, Any]) -> Optional[str]:
    """The text the correlator embedded for a stored point, or None when the payload no longer holds all of it."""
    from services.correlation.soft_correlator import SoftCorrelator

    headline = str(payload.get("headline") or "")
    if not headline or len(headline) >= HEADLINE_STORED:
        return None
    event = SimpleNamespace(headline=headline, region=payload.get("region"),
                            primary_entity=SimpleNamespace(name=payload.get("entity_name") or "", flags=None))
    return SoftCorrelator._describe(None, event)  # type: ignore[arg-type]


def is_before(payload: Mapping[str, Any], cutoff: datetime) -> bool:
    try:
        return datetime.fromisoformat(str(payload.get("occurred_at"))) < cutoff
    except (TypeError, ValueError):            # no date, an unreadable one, or one with no time zone
        return False


def cosines(old: Sequence[Sequence[float]], new: Sequence[Sequence[float]]) -> np.ndarray:
    a, b = np.asarray(old, dtype=float), np.asarray(new, dtype=float)
    return (a * b).sum(axis=1) / (np.linalg.norm(a, axis=1) * np.linalg.norm(b, axis=1))


def verdict(sims: Sequence[float]) -> Tuple[int, str]:
    if len(sims) < MIN_SAMPLE:
        return 2, f"NO ANSWER: only {len(sims)} usable stored point(s); at least {MIN_SAMPLE} are needed."
    same = float(np.mean(np.asarray(sims) >= SAME))
    if same >= MOST:
        return 0, f"MATCH: {same:.0%} of the sample is unchanged, so the stored vectors and the news model can be kept."
    return 1, f"DIFFER: only {same:.0%} of the sample is unchanged. Do not rely on similarity alerts or news scores until this is explained."


async def sample_points(client: Any, collection: str, cutoff: datetime, wanted: int) -> List[Tuple[str, List[float]]]:
    found: Dict[str, List[float]] = {}
    offset = None
    for _ in range(MAX_PAGES):
        points, offset = await client.scroll(collection_name=collection, limit=PAGE, offset=offset, with_payload=True, with_vectors=True)
        for p in points:
            text = stored_text(p.payload or {}) if is_before(p.payload or {}, cutoff) else None
            if text and p.vector:
                found.setdefault(text, p.vector)
        if len(found) >= wanted or offset is None:
            break
    return list(found.items())[:wanted]


async def main(a: argparse.Namespace) -> int:
    from qdrant_client import AsyncQdrantClient
    from services.correlation.soft_correlator import EVENT_COLLECTION

    client = AsyncQdrantClient(host=os.getenv("QDRANT_HOST", "qdrant"), port=6333)
    try:
        sample = await sample_points(client, EVENT_COLLECTION, datetime.fromisoformat(a.before), a.sample)
    finally:
        await client.close()
    sims = np.empty(0)
    if sample:
        import sentence_transformers

        print(f"sentence-transformers {sentence_transformers.__version__}, {len(sample)} stored point(s) from before {a.before}")
        model = sentence_transformers.SentenceTransformer("all-mpnet-base-v2")
        sims = cosines([v for _, v in sample], await asyncio.to_thread(model.encode, [t for t, _ in sample], show_progress_bar=False))
        print(f"cosine: median {np.median(sims):.5f}, lowest {sims.min():.5f}, highest {sims.max():.5f}")
    code, line = verdict(sims)
    print(line)
    return code


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--sample", type=int, default=40)
    ap.add_argument("--before", default=UPGRADED)
    sys.exit(asyncio.run(main(ap.parse_args())))
