"""A semantic match is drawn from the last LOOKBACK_HOURS, and a search that fails is counted (24 Dec 2026)."""
import asyncio
from datetime import datetime, timedelta, timezone

import numpy as np

from services.correlation import soft_correlator as sc
from shared.utils import quiet_failures


def _correlator_with_events(ages_days):
    from qdrant_client import AsyncQdrantClient
    from qdrant_client.http import models

    async def build():
        client = AsyncQdrantClient(":memory:")
        if not hasattr(client, "search"):       # newer clients than the pinned one dropped it for query_points, the same search
            async def search(query_vector, **kw):
                return (await client.query_points(query=query_vector, **kw)).points
            client.search = search
        await client.create_collection(
            sc.EVENT_COLLECTION, vectors_config=models.VectorParams(size=768, distance=models.Distance.COSINE))
        vector = np.random.default_rng(0).normal(size=768).tolist()
        now = datetime.now(timezone.utc)
        await client.upsert(sc.EVENT_COLLECTION, points=[
            models.PointStruct(id=i + 1, vector=vector, payload={
                "event_id": str(age), "type": "headline", "domain": "news",
                "occurred_at": (now - timedelta(days=age)).isoformat()})
            for i, age in enumerate(ages_days)])
        soft = sc.SoftCorrelator(None)
        soft._client, soft._enabled = client, True
        return soft, vector

    return build


def test_an_old_event_is_not_a_match_but_still_calibrates() -> None:
    async def go():
        soft, vector = await _correlator_with_events([1, 20, 85])()
        found = await soft.find_similar(vector, exclude_domain="tradfi")
        assert [e["event_id"] for e in found] == ["1"]
        sample = await soft.find_similar(vector, exclude_domain="__none__", for_calibration=True)
        assert len(sample) == 3

    asyncio.run(go())


def test_a_dead_index_is_counted() -> None:
    class Dead:
        async def search(self, **_):
            raise ConnectionError("down")

    soft = sc.SoftCorrelator(None)
    soft._client, soft._enabled = Dead(), True
    quiet_failures.reset()
    assert asyncio.run(soft.find_similar([0.0] * 768, exclude_domain="tradfi")) == []
    assert quiet_failures.snapshot()["correlation.vector_search"]["count"] == 1
