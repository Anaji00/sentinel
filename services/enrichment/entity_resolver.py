"""
services/enrichment/entity_resolver.py

THE DETECTIVE
=============
Resolves boring ID numbers (MMSI: 123456789) into rich profiles ("Vessel: Titanic, Flag: UK").
 
The "Waterfall" Lookup Strategy:
  1. FAST (Redis): "Have we seen this ID recently?" (Microseconds).
  2. DEEP (Neo4j): "Do we have a file on this ID in our database?" (Milliseconds).
  3. FALLBACK (Inference): "Never seen it, but let's guess based on the raw signal."
  
Why this matters:
  We process thousands of events per second. We cannot query the graph database (Neo4j)
  for every single one—it would crash. Redis acts as a "shock absorber."
 
FIX (code review): MMSI_COUNTRY and check_sanctions() now imported from
  shared/utils/sanctions.py instead of being re-defined here. Removes the
  duplicate that would drift from the maritime enricher copy.

Phase 2 additions:
  - Equasis API  (vessel ownership chain, IMO lookup)
  - OFAC SDN list sync (full sanctions matching)
"""

import json
import logging
import os
import time
from datetime import datetime, timezone
from typing import Optional, Dict, Any

from shared.kafka import Topics
from shared.utils.quiet_failures import swallowed
from shared.utils.sanctions import check_sanctions, mmsi_to_country

logger = logging.getLogger("enrichment.resolver")

# Fills a ship's type and flag state from its graph node when the cached identity has expired. The nodes carried neither until 24 Dec 2026, so
# this lookup never found them. Off by default: a ship then known to be a tanker can raise transfer findings an unknown one does not.
VESSEL_FACTS_FROM_GRAPH = os.getenv("VESSEL_FACTS_FROM_GRAPH", "0") == "1"


class AsyncTTLCache:
    """In-memory Level 0 RAM cache for entity resolution (nanoseconds)."""
    def __init__(self, maxsize: int = 5000, ttl: int = 300):
        self.maxsize = maxsize
        self.ttl = ttl
        self._cache: Dict[str, tuple] = {}

    def get(self, key: str) -> Optional[Dict]:
        if key in self._cache:
            val, expire = self._cache[key]
            if time.time() < expire:
                return val
            del self._cache[key]
        return None

    def set(self, key: str, value: Dict):
        if len(self._cache) >= self.maxsize:
            # Evict 20% oldest entries
            oldest = sorted(self._cache.items(), key=lambda x: x[1][1])[:self.maxsize // 5]
            for k, _ in oldest:
                self._cache.pop(k, None)
        self._cache[key] = (value, time.time() + self.ttl)


class EntityResolver:
    """
    Central dictionary for the system.
    Input:  ID (MMSI, ICAO24, Ticker, IP)
    Output: Dict (Name, Type, Owner, Flags)
    """

    def __init__(self, redis_client, neo4j_client, producer: Optional[Any] = None):
        self.redis = redis_client
        self.neo4j = neo4j_client
        self.producer = producer
        self._mem_cache = AsyncTTLCache(maxsize=5000, ttl=300)

    async def _publish_unknown_entity(
        self,
        raw_entity_name: str,
        context_event_id: Optional[str] = None,
        timestamp: Optional[str] = None
    ):
        """Publishes an unknown entity classification request to Topics.UNKNOWN_ENTITIES."""
        if self.producer:
            ts = timestamp or datetime.now(timezone.utc).isoformat()
            payload = {
                "raw_entity_name": raw_entity_name,
                "context_event_id": context_event_id,
                "timestamp": ts,
            }
            try:
                await self.producer.send(Topics.UNKNOWN_ENTITIES, payload, key=raw_entity_name)
            except Exception as e:
                logger.error(f"Failed to publish unknown entity to Kafka ({raw_entity_name}): {e}")

    async def _vessel_nodes(self, mmsi_list: list) -> Dict[str, Dict]:
        """{mmsi: the facts the graph holds beyond the number itself}; a failed read is counted and finds nothing."""
        if not self.neo4j:
            return {}
        try:
            rows = await self.neo4j.query(
                "MATCH (v:Vessel) WHERE v.name IN $mmsis RETURN v.name as mmsi, v.flags as flags, v.watchlist_tags as watchlist_tags"
                + (", v.vessel_type as vessel_type, v.flag_state as flag_state" if VESSEL_FACTS_FROM_GRAPH else ""),
                {"mmsis": [str(m) for m in mmsi_list]})
        except Exception as e:
            swallowed("enrichment.entity_resolver.vessel_graph", e, logger)
            return {}
        out = {}
        for row in rows or []:
            facts = {k: v for k, v in row.items() if k != "mmsi" and v}
            if facts:
                out[str(row["mmsi"])] = facts
        return out

    def _vessel_record(self, mmsi: str, ais_meta: Optional[dict], node: Optional[dict]) -> Dict:
        name = str((ais_meta or {}).get("ShipName", "")).strip()
        node = node or {}
        data = {
            "name": name,
            "vessel_type": node.get("vessel_type") or "Unknown",
            "flag_state": node.get("flag_state") or mmsi_to_country(mmsi),
            # The sanctions check on the broadcast name always runs; the graph only adds to it.
            "flags": list(dict.fromkeys(list(check_sanctions(name, mmsi)) + list(node.get("flags") or []))),
        }
        if node.get("watchlist_tags"):
            data["watchlist_tags"] = node["watchlist_tags"]
        return data

    # ── Vessel ────────────────────────────────────────────────────────────────

    async def resolve_vessel(
        self,
        mmsi: str,
        ais_meta: dict = None,
        context_event_id: Optional[str] = None,
        timestamp: Optional[str] = None
    ) -> Optional[Dict]:
        """
        Finds out who a vessel is based on its MMSI number.
        """
        # ── LEVEL 0: RAM CACHE (Nanoseconds) ──────────────────────────────────
        mem_cached = self._mem_cache.get(f"vessel:{mmsi}")
        if mem_cached:
            return mem_cached
        # ── LEVEL 1: REDIS (Hot Cache) ────────────────────────────────────────
        if self.redis and hasattr(self.redis, "raw"):
            try:
                cached = await self.redis.raw.get(f"vessel:info:{mmsi}")
                if cached:
                    data = json.loads(cached)
                    self._mem_cache.set(f"vessel:{mmsi}", data)
                    return data
            except Exception as e:
                logger.debug(f"Redis vessel lookup failed ({mmsi}): {e}")

        # ── LEVEL 2: NEO4J (The Graph) ────────────────────────────────────────
        node = (await self._vessel_nodes([mmsi])).get(mmsi)

        # ── LEVEL 3: INFERENCE (Fallback) ─────────────────────────────────────
        data = self._vessel_record(mmsi, ais_meta, node)
        name = data["name"]

        if not name or name.lower() in ("unknown", "none", "null"):
            await self._publish_unknown_entity(
                raw_entity_name=mmsi,
                context_event_id=context_event_id,
                timestamp=timestamp
            )
            return None

        if self.redis and hasattr(self.redis, "raw"):
            await self.redis.raw.set(f"vessel:info:{mmsi}", json.dumps(data), ex=3600)
        self._mem_cache.set(f"vessel:{mmsi}", data)
        return data

    async def resolve_vessel_batch(self, mmsi_list: list, ais_meta_list: list) -> list:
        """
        Batch resolves vessel identities using Redis pipelining and Neo4j batch queries.
        """
        if not mmsi_list:
            return []
            
        # 1. Redis Pipeline
        pipe = self.redis.raw.pipeline()
        for mmsi in mmsi_list:
            pipe.get(f"vessel:info:{mmsi}")
        
        try:
            cached_results = await pipe.execute()
        except Exception as e:
            logger.error(f"Redis pipeline failed in resolve_vessel_batch: {e}")
            cached_results = [None] * len(mmsi_list)
        
        results = [None] * len(mmsi_list)
        missing_mmsis = []
        missing_indices = []
        
        for i, (mmsi, cached) in enumerate(zip(mmsi_list, cached_results)):
            if cached:
                results[i] = json.loads(cached)
            else:
                missing_mmsis.append(mmsi)
                missing_indices.append(i)
                
        if not missing_mmsis:
            return results
            
        # 2. Neo4j Batch Lookup
        nodes = await self._vessel_nodes(missing_mmsis)

        # 3. Graph facts over what the broadcast and the sanctions lists say
        set_pipe = self.redis.raw.pipeline()
        for i, mmsi in zip(missing_indices, missing_mmsis):
            data = self._vessel_record(mmsi, ais_meta_list[i], nodes.get(mmsi))
            results[i] = data
            set_pipe.set(f"vessel:info:{mmsi}", json.dumps(data), ex=86400 if mmsi in nodes else 3600)

        try:
            if len(set_pipe.command_stack) > 0:
                await set_pipe.execute()
        except Exception as e:
            logger.error(f"Redis pipeline set failed in resolve_vessel_batch: {e}")
            
        return results
