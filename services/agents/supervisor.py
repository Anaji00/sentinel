"""
services/agents/supervisor.py

Centralized Governance Supervisor for Knowledge Graph.
Consumes Topics.ONTOLOGY_PROPOSALS and acts as the single authorized gateway to Neo4j.
"""

import asyncio
import logging
import time
import uuid
from typing import List, Dict, Any, Optional
from services.agents.base import SentinelAgent
from shared.kafka import Topics
from shared.models.events import graph_node_id
from shared.utils import neighborhood_cache
from shared.utils.tasks import safe_create_task
from shared.models.ontology import (
    ALLOWED_NODE_LABELS,
    is_valid_predicate,
    resolve_node_label,
)
from shared.utils.edge_proposals import default_source, is_cyber_artefact, refusal_reason
from shared.utils.quiet_failures import dropped, swallowed

logger = logging.getLogger("agent.supervisor")


# A statistic that was not measured is absent, not zero.
#
# These were written as `float(props.get("p_value", 0.0))` and the like at four
# sites, so an edge nobody measured was stored claiming a p-value of zero --
# perfect significance -- a zero coefficient, a zero f-statistic and a
# confidence of 1.0. Measured: 392,810 edges of 399,070, 98.4% of the graph,
# carrying p_value = 0.0 with no method recorded.
#
# What that reaches is the model. `stock_correlation_agent` renders exactly the
# properties below, and its own repair -- made on the read side, where it
# stopped coalescing a missing coefficient onto 1.0 -- cannot help, because
# `0.0 is not None`. Live, before this: "JPM [Relationship: SYMPATHY_MOVER,
# Coef: 0.000, p-val: 0.0000, lag: 0]". A zero coefficient at perfect
# significance, invented by the writer.
#
# None is what Neo4j stores as a missing property, and the read side already
# handles it: `Coef: unmeasured`, and the p-value and lag omitted entirely.
_MEASURED_EDGE_STATS = ("coefficient", "p_value", "f_stat", "branching_ratio", "half_life", "lag")


def _measured(props: dict, key: str, cast=float):
    """The statistic if it was actually measured, otherwise None."""
    value = (props or {}).get(key)
    if value is None or value == "" or isinstance(value, bool):
        return None
    try:
        f = float(value)
        if not __import__("math").isfinite(f):
            return None
        out = cast(f) if cast is int else cast(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return out


def _edge_stats(props: dict) -> dict:
    """Every edge statistic, present only where it was measured."""
    props = props or {}
    return {
        "coefficient": _measured(props, "coefficient"),
        "p_value": _measured(props, "p_value"),
        "f_stat": _measured(props, "f_stat"),
        "branching_ratio": _measured(props, "branching_ratio"),
        "half_life": _measured(props, "half_life"),
        "lag": _measured(props, "lag", int),
    }


# Relationship properties the supervisor manages itself. A producer cannot
# overwrite these through the passthrough -- a bad `confidence` in an extras map
# would be indistinguishable from a measured one.
_MANAGED_EDGE_KEYS = frozenset({
    "weight", "confidence", "relationship", "direction", "method", "window",
    "coefficient", "p_value", "lag", "f_stat", "branching_ratio", "half_life",
    "source", "created_at", "updated_at", "last_updated",
})


_NODE_IDENTIFIER_KEYS = frozenset({
    "cik", "lei", "imo", "icao24", "uei", "duns", "ticker", "parent_ticker", "ftm_schema",
    "vessel_type", "flag_state", "callsign", "origin_country",
})
_NODE_LIST_KEYS = frozenset({"flags", "watchlist_tags"})


def _node_identifiers(data: Any) -> dict:
    """Scalar FollowTheMoney identifiers and list metadata forwarded onto Neo4j nodes."""
    if not isinstance(data, dict):
        return {}
    raw = data.get("identifiers") if isinstance(data.get("identifiers"), dict) else {}
    out: Dict[str, Any] = {}
    for k, v in raw.items():
        lk = str(k).strip().lower()
        if lk in _NODE_IDENTIFIER_KEYS and isinstance(v, str) and v.strip():
            out[lk] = v.strip()
        elif lk in _NODE_LIST_KEYS and isinstance(v, list):
            cleaned = list(dict.fromkeys(str(item).strip() for item in v if isinstance(item, str) and item.strip()))
            if cleaned:
                out[lk] = cleaned
    for lk in _NODE_IDENTIFIER_KEYS:
        if lk not in out and isinstance(data.get(lk), str) and data[lk].strip():
            out[lk] = data[lk].strip()
    for lk in _NODE_LIST_KEYS:
        if lk not in out and isinstance(data.get(lk), list):
            cleaned = list(dict.fromkeys(str(item).strip() for item in data[lk] if isinstance(item, str) and item.strip()))
            if cleaned:
                out[lk] = cleaned
    return out


def _edge_extras(props) -> dict:
    """Producer-specific edge properties, filtered to what Neo4j can store.

    Scalars only. A nested dict or list raises at write time and would take the
    whole batch with it, and the properties worth keeping here -- a position
    value, a share count, a change type -- are all scalar anyway.
    """
    if not isinstance(props, dict):
        return {}
    out = {}
    for key, value in props.items():
        name = str(key)
        if name in _MANAGED_EDGE_KEYS or name.startswith("_"):
            continue
        if isinstance(value, bool) or isinstance(value, (int, str)):
            out[name] = value
        elif isinstance(value, float) and __import__("math").isfinite(value):
            out[name] = value
    return out


def _as_unit_interval(value, default=1.0):
    """A confidence or weight on 0-1, whatever scale the producer used.

    SYMPATHY_MOVER edges in the live graph range from -0.1 to 95.0 on both
    properties, because the stock-correlation agent passes a model-generated
    `conviction` straight through and nothing bounded it. Consumers read these
    as probabilities: a 95.0 outranks every genuine edge, and a -0.1 is a
    negative confidence, which is not a quantity.

    Same defect and same remedy as AgentPrediction.conviction -- normalise on
    the shared boundary rather than in the one producer that exposed it, since
    every writer reaching this supervisor has the same freedom to be wrong.
    Percentages are rescaled; anything else is clamped.
    """
    # Absence travels. `default=None` means "this producer did not state one",
    # and the readers already coalesce a missing property onto
    # UNRATED_EDGE_CONFIDENCE -- a branch that was unreachable while every write
    # supplied 1.0.
    if value is None and default is None:
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return default
    if number != number:                      # NaN
        return default
    if 1.0 < number <= 100.0:
        number /= 100.0
    return min(1.0, max(0.0, number))


# What an edge says about direction when nobody measured one.
#
# The default was "lead", so every relationship that did not state a direction
# was written to the graph asserting one. PEER_OF is derived from a
# contemporaneous Pearson correlation, which is symmetric and has no lead or
# lag at all -- yet all three live peer edges carried direction="lead", a causal
# claim about instruments whose relationship was only ever measured
# simultaneously. STATISTICALLY_CORRELATED_WITH has the same shape.
#
# A default is not a measurement. Lead and lag are what the Granger path
# establishes, and edges from that path still state it explicitly.
UNDIRECTED = "undirected"


# How long a graph write may hold an entity before the lease lapses.
#
# Named rather than inlined because release_lock reports against it: when a
# batch outruns this, the log line needs to say what it outran.
LOCK_TTL_SEC: int = 15


def _lock_key(entity_id: str) -> str:
    """The write lock for one graph node. Node names differ in case between producers; the lock must not."""
    return f"sentinel:lock:neo4j:{str(entity_id).upper()}"


def _proposed_predicate(action: str, data: dict) -> str:
    """The relationship `execute_proposal` will write for this proposal.

    One function because there were two, disagreeing. The describer read
    `predicate` or `relationship` and fell back to "RELATED_TO"; the executor
    reads `relation_type`, which is neither of those -- so a proposal carrying
    `relation_type: "TRANSACTED_WITH"` was written as TRANSACTED_WITH and
    described as RELATED_TO. Every relationship the supervisor has ever
    announced carried that default unless a caller happened to set one of the
    two keys the writer ignores.

    Verified on the running graph: the supervisor logged
    `0xbbbb... -[RELATED_TO]-> 0xbeef...`, and the edge between those two
    wallets is TRANSACTED_WITH, written two minutes earlier. Separately, no
    RELATED_TO edge in the graph has been created or updated in 4.4 days.
    """
    if action == "ADD_SYMPATHY_EDGE":
        return "SYMPATHY_MOVER"
    return str(
        data.get("relation_type")
        or data.get("predicate")
        or data.get("relationship")
        or "RELATED_TO"
    ).upper()


def _describe_proposals(proposals: List[dict]) -> str:
    """What these proposals changed in the graph, in words.

    Names the entities and relationships written rather than counting the write
    itself, so a reader downstream can tell what the supervisor did without
    re-deriving it from the payload.
    """
    if not proposals:
        return "No graph changes committed."

    nodes: List[str] = []
    links: List[str] = []
    tagged: List[str] = []
    dropped = 0
    for p in proposals:
        if not isinstance(p, dict):
            continue
        action = str(p.get("action") or "")
        # A proposal with no id or no action is refused by execute_proposal --
        # `if not entity_id or not action: return`, before the lock is taken --
        # so nothing reaches the graph for it.
        #
        # This counted it as a merge anyway. `entity_id` fell back to the string
        # "?" and the final `else` appended it to `nodes`, so the receipt read
        # "Entities merged: ?" for a write that was silently declined. Measured
        # on 600 consecutive receipts, it was the single most frequent thing the
        # supervisor said: 46 of them, 7.7%, every one describing a commit that
        # did not happen.
        if not p.get("entity_id") or not action:
            dropped += 1
            continue
        entity_id = str(p.get("entity_id"))
        data = p.get("data") if isinstance(p.get("data"), dict) else {}
        target = data.get("target_id") or data.get("sympathy_ticker")
        if action == "MERGE_ONTOLOGY_NODE":
            nodes.append(f"{entity_id} ({data.get('label', 'Entity')})")
        elif target:
            links.append(f"{entity_id} -[{_proposed_predicate(action, data)}]-> {target}")
        elif data.get("tags"):
            tagged.append(entity_id)
        else:
            nodes.append(entity_id)

    parts: List[str] = []
    if nodes:
        parts.append(f"Entities merged: {', '.join(nodes[:5])}" + (f" (+{len(nodes) - 5} more)" if len(nodes) > 5 else ""))
    if links:
        parts.append(f"Relationships written: {'; '.join(links[:5])}" + (f" (+{len(links) - 5} more)" if len(links) > 5 else ""))
    if tagged:
        parts.append(f"Entities tagged: {', '.join(tagged[:5])}" + (f" (+{len(tagged) - 5} more)" if len(tagged) > 5 else ""))
    if dropped:
        # Named, not hidden. A proposal the supervisor refuses is a real event --
        # something upstream produced a graph change with no subject -- and a
        # receipt that omits it reads as a clean commit.
        parts.append(f"Refused, no entity_id: {dropped}")
    return " | ".join(parts) if parts else "No graph changes committed."


class GraphSupervisor(SentinelAgent):

    async def on_start(self) -> None:
        """One-time repairs this service is responsible for.

        Runs from the base agent's start hook, which is the path GraphSupervisor
        actually takes -- build_agent constructs it like every other agent, and
        start_supervisor() below is only reachable from __main__.
        """
        await ensure_graph_indexes(self.neo4j)
        await backfill_node_types(self.neo4j, self.redis)
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)

    @property
    def output_topic(self) -> str:
        """This agent's output is the graph, not a topic.

        The base class publishes any non-None `handle()` return here, and this
        agent returned a commit receipt, so ONTOLOGY_UPDATES carried 3.1M
        bookkeeping messages. Its only consumer was removed once it was
        established that no branch had ever applied one, which left the topic
        written by two producers and read by nobody. `handle()` now returns
        None on every path, so this is never read; it is deliberately not a
        Topics constant, because naming one would re-create the orphan.
        """
        return ""

    async def handle(self, message: Any) -> Optional[Dict[str, Any]]:
        """Commits a graph proposal and reports what was committed.

        The return value used to be a receipt -- {"action": "single_commit",
        "entity_id": ...} -- which is bookkeeping about the write rather than a
        statement of what changed in the graph. That shape reached an operator's
        screen labelled "Intelligence Brief Synthesized" with an anomaly score
        beside it, because a reader downstream had no way to tell a commit
        acknowledgement from an analytical result. The live feed filters those
        now, so the symptom is gone; this is the cause.
        """
        if isinstance(message, list):
            committed = await self.execute_batch_proposals(message)
            if not committed:
                # Counted, not merely skipped. A batch in which every proposal
                # was refused is a producer emitting graph changes with no
                # subject, and the count is the only thing that separates one
                # of those from ten thousand.
                dropped(
                    "agents.supervisor.batch_refused",
                    "every proposal in the batch was refused; nothing reached the graph",
                    logger,
                    detail=f"{len(message)} proposal(s)",
                )
                return None
            logger.info(
                "%s committed %s of %s proposal(s) to the graph: %s",
                self.name, committed, len(message), _describe_proposals(message),
            )
            return None
        elif isinstance(message, dict):
            if not await self.execute_proposal(message):
                # Nothing reached the graph, so there is no ontology update to
                # announce. The base class publishes any non-None return to
                # `output_topic`, so returning a receipt here put one message on
                # ONTOLOGY_UPDATES for every message this agent ever saw --
                # including the refusals, which were a quarter of them.
                #
                # Recorded rather than returned silently: replacing a receipt
                # nobody reads with a discard nobody counts would trade one
                # invisible outcome for another.
                dropped(
                    "agents.supervisor.proposal_refused",
                    "the proposal was refused; nothing reached the graph",
                    logger,
                    detail=str(message.get("action") or "no action"),
                    variant=str(message.get("action") or "no action"),
                )
                return None
            logger.info(
                "%s committed %s to the graph: %s",
                self.name, message.get("entity_id"), _describe_proposals([message]),
            )
            return None
        # Neither a proposal nor a batch of them. The supervisor now reads one
        # topic, so anything arriving in a third shape is a producer writing to
        # ONTOLOGY_PROPOSALS that nobody has told this agent about.
        dropped(
            "agents.supervisor.unroutable_shape",
            "neither a proposal nor a batch of them",
            logger,
            detail=f"type={type(message).__name__}",
            variant=type(message).__name__,
        )
        return None

    async def acquire_lock(self, entity_id: str, timeout: int = 10) -> Optional[str]:
        """Takes the entity's write lock, returning the token that owns it.

        The token is what makes the release safe. Every holder used to write the
        literal string "locked", so a lock was indistinguishable from any other
        lock on the same key -- see release_lock for what that cost.
        """
        lock_key = _lock_key(entity_id)
        token = uuid.uuid4().hex
        end_time = time.time() + timeout
        while time.time() < end_time:
            if await self.redis.raw.set(lock_key, token, nx=True, ex=LOCK_TTL_SEC):
                return token
            await asyncio.sleep(0.05)
        return None

    async def release_lock(self, entity_id: str, token: Optional[str] = None) -> bool:
        """Releases the lock only if this caller still holds it.

        The unconditional DELETE this replaces could free a lock the caller no
        longer owned. The sequence is ordinary rather than exotic: a Neo4j batch
        runs past the 15-second TTL, the lock expires, the next waiter acquires
        it, and then the first batch reaches its `finally` and deletes the new
        holder's lock. Two writers are then inside a section built for one, and
        nothing anywhere reports it.

        Compare-and-delete has to be atomic, or it reintroduces the same race in
        the gap between the GET and the DELETE.
        """
        lock_key = _lock_key(entity_id)
        if not token:
            # No token means the caller never successfully acquired. Deleting on
            # its way out would be exactly the bug this guards against.
            return False
        try:
            released = await self.redis.raw.eval(
                "if redis.call('get', KEYS[1]) == ARGV[1] then "
                "return redis.call('del', KEYS[1]) else return 0 end",
                1, lock_key, token,
            )
            if not released:
                # The TTL lapsed and someone else holds it now. Worth saying:
                # it means a graph write ran longer than the lease it held.
                logger.warning(
                    "Lock for %s had already been taken over before release; "
                    "the batch outran its %ss lease.", entity_id, LOCK_TTL_SEC,
                )
            return bool(released)
        except Exception as e:
            logger.warning("Lock release failed for %s: %s", entity_id, e)
            return False

    async def renew_lock(self, entity_id: str, token: str) -> bool:
        """Extends the lease only if this caller still holds the lock (atomic compare-and-expire); False once it has been lost."""
        try:
            return bool(await self.redis.raw.eval(
                "if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('expire', KEYS[1], ARGV[2]) else return 0 end",
                1, _lock_key(entity_id), token, LOCK_TTL_SEC,
            ))
        except Exception as e:
            swallowed("agents.supervisor.renew_lock", e, logger, detail=entity_id)
            return False

    async def _renew_locks(self, held: Dict[str, str]) -> None:
        """Keeps every lock in `held` alive while a batch is in flight.

        A batch takes each entity's lock, then commits. With many entities the commit outlasts the 15 s lease, so the first locks
        expired mid-batch (10 lease overruns and 16 timeouts in 6,000 log lines, 12 Nov 2026). A lease that can lapse during the
        work it protects has to be renewed (Kleppmann, "How to do distributed locking"); renewal is a third of the lease apart."""
        while True:
            await asyncio.sleep(LOCK_TTL_SEC / 3.0)
            for eid, token in list(held.items()):
                if not await self.renew_lock(eid, token):
                    held.pop(eid, None)             # lost: the release will report it; nothing more to extend

    async def execute_batch_proposals(self, proposals: List[dict]) -> int:
        """Commits a batch of proposals. Returns how many rows were written.

        The count is what lets `handle` stay quiet about a batch in which every
        proposal was refused -- see execute_proposal for the same change on the
        single path.
        """
        if not proposals:
            return 0

        # Extract entity IDs for batch locking
        entity_ids = set()
        for p in proposals:
            eid = p.get("entity_id")
            if eid:
                entity_ids.add(eid)
            tid = p.get("data", {}).get("target_id") or p.get("data", {}).get("sympathy_ticker")
            if tid:
                entity_ids.add(tid)

        acquired_locks: Dict[str, str] = {}
        unlocked: set = set()
        renewer = safe_create_task(self._renew_locks(acquired_locks), name=f"{self.name}-lock-renewal")
        # One per lock key, in one order, so two batches sharing entities cannot each hold what the other is waiting for.
        for eid in sorted({str(e).upper() for e in entity_ids}):
            token = await self.acquire_lock(eid)
            if token:
                acquired_locks[eid] = token
            else:
                unlocked.add(eid)
                logger.warning(f"Lock timeout for entity {eid} in batch proposal; its proposals are written one at a time afterwards.")

        # A proposal touching a node whose lock was not obtained leaves the batch. It was written anyway, beside whoever held the
        # lock (29 Nov 2026). Once the batch has let go of its own locks, each is committed through the single path, which locks.
        def _waits(p: dict) -> bool:
            data = p.get("data", {})
            touched = (p.get("entity_id"), data.get("target_id") or data.get("sympathy_ticker"))
            return any(str(e).upper() in unlocked for e in touched if e)

        deferred = [p for p in proposals if _waits(p)]
        batch_now = [p for p in proposals if not _waits(p)]

        try:
            nodes_by_label: Dict[str, List[dict]] = {}
            links_by_relation: Dict[tuple, List[dict]] = {}
            tags_by_label: Dict[str, List[dict]] = {}

            for p in batch_now:
                action = p.get("action")
                entity_id = p.get("entity_id")
                data = p.get("data", {})
                if not entity_id or not action:
                    continue

                if action == "MERGE_ONTOLOGY_NODE":
                    if is_cyber_artefact(entity_id):
                        dropped("agents.supervisor.node_refused", "node refused: cyber_domain_withdrawn", logger, detail=str(entity_id))
                        continue
                    label = resolve_node_label(
                        data.get("label"), entity_id,
                        source="supervisor.batch.MERGE_ONTOLOGY_NODE",
                    )
                    if label not in nodes_by_label:
                        nodes_by_label[label] = []
                    nodes_by_label[label].append({
                        "name": graph_node_id(entity_id, label),
                        "domain": data.get("primary_domain", "financial"),
                        "concepts": data.get("macro_concepts", []),
                        "sanctions": data.get("sanctions_risk"),
                        "sector": data.get("sector"),
                        "industry": data.get("industry"),
                        "confidence": float(data.get("confidence", 1.0)),
                        "identifiers": _node_identifiers(data),
                    })

                elif action in ("LINK_ENTITY", "ADD_SYMPATHY_EDGE"):
                    # Shared with the describer so the two cannot disagree about
                    # what this proposal writes -- which they did, silently, for
                    # every relationship the supervisor committed.
                    relation = _proposed_predicate(action, data)
                    if is_valid_predicate(relation):
                        target_id = data.get("target_id") or data.get("sympathy_ticker")
                        if not target_id:
                            continue

                        # Resolved after target_id is known, because the label
                        # now depends on what the symbol is and no longer only
                        # on what the producer claimed it was.
                        source_label = resolve_node_label(
                            data.get("source_label"), entity_id,
                            source=f"supervisor.batch.{action}",
                        )
                        target_label = resolve_node_label(
                            data.get("target_label"), target_id,
                            source=f"supervisor.batch.{action}",
                        )

                        refused = refusal_reason(relation, entity_id, target_id, data.get("relationship") or (data.get("properties") or {}).get("relationship"))
                        if refused:
                            dropped("agents.supervisor.edge_refused", f"{relation} edge refused: {refused}", logger, detail=f"{entity_id} {target_id}")
                            continue

                        rel_key = (source_label, relation, target_label)
                        if rel_key not in links_by_relation:
                            links_by_relation[rel_key] = []
                        
                        props = data.get("properties", {})
                        links_by_relation[rel_key].append({
                            "id": graph_node_id(entity_id, source_label),
                            "target_id": graph_node_id(target_id, target_label),
                            "source": default_source(p),
                            "extra": _edge_extras(props),
                            "weight": _as_unit_interval(data.get("weight", props.get("weight", 1.0))),
                            "confidence": _as_unit_interval(
                        data.get("confidence", props.get("conviction", data.get("conviction"))),
                        default=None,
                    ),
                            "relationship": data.get("relationship", props.get("relationship", "")),
                            "direction": data.get("direction", props.get("direction", UNDIRECTED)),
                            "method": props.get("method", ""),
                            "window": props.get("window", ""),
                            **_edge_stats(props),
                        })

                elif action == "ADD_TAGS":
                    tags = data.get("tags", [])
                    if not tags:
                        continue
                    label = resolve_node_label(
                        data.get("label"), entity_id,
                        source="supervisor.batch.ADD_TAGS",
                    )
                    tags_by_label.setdefault(label, []).append({
                        "id": graph_node_id(entity_id, label),
                        "new_tags": list(tags),
                    })

            # Every node carries its own type.
            #
            # 236,989 of 237,018 Entity nodes had type = null -- 99.99%. Twenty
            # nine were typed, all EQUITY. The label was being set correctly as
            # a Neo4j label, and the `type` property, which is what every
            # consumer reads and what the ontology model declares, was never
            # written at all.
            #
            # The relationship write below is the larger source: it MERGEs its
            # own endpoints, so every edge created a bare node carrying nothing
            # but an id and a timestamp. A graph of a quarter of a million
            # untyped nodes cannot answer "show me the companies" or "show me
            # the wallets", which is most of what a knowledge graph is for.
            # Commit Node batches
            for label, batch in nodes_by_label.items():
                cypher = f"""
                UNWIND $batch AS row
                MERGE (e:{label} {{name: row.name}})
                ON CREATE SET e.id = row.name, e.created_at = timestamp()
                SET e.type = '{label}',
                    e.primary_domain = row.domain,
                    e.macro_concepts = row.concepts,
                    e.sanctions_risk = row.sanctions,
                    e.sector = row.sector,
                    e.industry = row.industry,
                    e.confidence = row.confidence,
                    e.updated_at = timestamp(),
                    e.last_updated = timestamp()
                SET e += coalesce(row.identifiers, {{}})
                """
                await self.neo4j.execute(cypher, {"batch": batch})

            # Commit Relationship batches
            for (source_label, relation, target_label), batch in links_by_relation.items():
                cypher = f"""
                UNWIND $batch AS row
                MERGE (a:{source_label} {{name: row.id}})
                ON CREATE SET a.id = row.id, a.created_at = timestamp(), a.type = '{source_label}'
                MERGE (b:{target_label} {{name: row.target_id}})
                ON CREATE SET b.id = row.target_id, b.created_at = timestamp(), b.type = '{target_label}'
                MERGE (a)-[r:{relation}]->(b)
                ON CREATE SET r.created_at = timestamp()
                    // Who asserted this edge.
                    //
                    // Every producer attaches `source` in `properties` and this
                    // SET list dropped it, because the list is fixed and
                    // `source` was not on it. The bridge writers mark their
                    // edges `domain_bridge_prior` precisely so a reader can
                    // tell a stated prior from a measurement -- and without
                    // this line a 0.55 asserted from a table is
                    // indistinguishable from a 0.55 somebody computed.
                    //
                    // Same shape as the freight payload that named its exposed
                    // equities and was dropped by an enricher building a model
                    // from seven named arguments.
                SET r.source = row.source,
                    r.weight = row.weight,
                    r.confidence = row.confidence,
                    r.relationship = row.relationship,
                    r.direction = row.direction,
                    r.method = row.method,
                    r.window = row.window,
                    r.coefficient = row.coefficient,
                    r.p_value = row.p_value,
                    r.lag = row.lag,
                    r.f_stat = row.f_stat,
                    r.branching_ratio = row.branching_ratio,
                    r.half_life = row.half_life,
                    r.updated_at = timestamp(),
                    r.last_updated = timestamp()
                // Whatever else the producer sent.
                //
                // The named list above is closed, so any predicate with its own
                // vocabulary loses it silently. Measured on the 13F holdings:
                // `weight` and `source` survived while `market_value_usd`,
                // `shares` and `change_type` did not, so an OWNS edge recorded
                // that a fund holds 3.9% of a company but not that the position
                // is worth billions or that it was cut this quarter.
                //
                // Adding three more names would have fixed those three and left
                // the next producer in the same place. `+=` merges a map, and
                // the caller filters it to scalars and refuses the managed keys,
                // so this cannot overwrite confidence or weight with junk.
                SET r += coalesce(row.extra, {{}})
                """
                await self.neo4j.execute(cypher, {"batch": batch})
                await neighborhood_cache.invalidate(getattr(self, "redis", None), [n for r in batch for n in (r.get("id"), r.get("target_id"))])

            # Commit Tag batches
            for label, batch in tags_by_label.items():
                cypher = f"""
                UNWIND $batch AS row
                MERGE (e:{label} {{name: row.id}})
                ON CREATE SET e.id = row.id, e.created_at = timestamp()
                SET e.type = coalesce(e.type, '{label}')
                WITH e, coalesce(e.tags, []) + row.new_tags AS all_tags
                UNWIND all_tags AS tag
                WITH e, collect(distinct tag) AS unique_tags
                SET e.tags = unique_tags,
                    e.updated_at = timestamp(),
                    e.last_updated = timestamp()
                """
                await self.neo4j.execute(cypher, {"batch": batch})

            written = (
                sum(len(b) for b in nodes_by_label.values())
                + sum(len(b) for b in links_by_relation.values())
                + sum(len(b) for b in tags_by_label.values())
            )
            # What was written, not what was offered. `len(proposals)` counted
            # the ones refused above for having no entity_id or an unauthorised
            # predicate, so the receipt overstated every batch containing one.
            logger.info(f"✅ UNWIND Batch Cypher committed {written} graph write(s) from {len(proposals)} proposal(s).")

        except Exception as e:
            logger.error(f"UNWIND batch commit failed: {e}")
            raise
        finally:
            renewer.cancel()
            for eid, token in list(acquired_locks.items()):
                await self.release_lock(eid, token)

        for p in deferred:
            if await self.execute_proposal(p):
                written += 1
        return written

    async def execute_proposal(self, payload: dict) -> bool:
        """Commits one graph proposal. True when something reached the graph.

        The boolean is what lets `handle` stay quiet about a proposal it
        refused: every early return below is a decision not to write, and each
        one used to be reported as a commit.
        """
        entity_id = payload.get("entity_id")
        action = payload.get("action") 
        data = payload.get("data", {})
        
        if not entity_id or not action:
            return False

        lock_keys = [str(entity_id).upper()]
        if action in ("LINK_ENTITY", "ADD_SYMPATHY_EDGE"):
            target_for_lock = data.get("target_id") or data.get("sympathy_ticker")
            if target_for_lock:
                lock_keys.append(str(target_for_lock).upper())
        acquired_locks: Dict[str, str] = {}
        for lk in sorted(set(lock_keys)):
            tok = await self.acquire_lock(lk)
            if not tok:
                logger.warning(f"Lock timeout for entity {lk}. Dropping proposal.")
                for held_key, held_tok in list(acquired_locks.items()):
                    await self.release_lock(held_key, held_tok)
                return False
            acquired_locks[lk] = tok

        try:
            if action == "MERGE_ONTOLOGY_NODE":
                if is_cyber_artefact(entity_id):
                    dropped("agents.supervisor.node_refused", "node refused: cyber_domain_withdrawn", logger, detail=str(entity_id))
                    return False
                label = resolve_node_label(
                    data.get("label"), entity_id,
                    source="supervisor.MERGE_ONTOLOGY_NODE",
                )

                cypher = f"""
                MERGE (e:{label} {{name: $name}})
                ON CREATE SET e.id = $name, e.created_at = timestamp()
                SET e.type = '{label}'
                SET e.primary_domain = $domain,
                    e.macro_concepts = $concepts,
                    e.sanctions_risk = $sanctions,
                    e.sector = $sector,
                    e.industry = $industry,
                    e.confidence = $confidence,
                    e.updated_at = timestamp(),
                    e.last_updated = timestamp()
                SET e += coalesce($identifiers, {{}})
                """
                await self.neo4j.execute(cypher, {
                    "name": graph_node_id(entity_id, label),
                    "domain": data.get("primary_domain", "financial"),
                    "concepts": data.get("macro_concepts", []),
                    "sanctions": data.get("sanctions_risk"),
                    "sector": data.get("sector"),
                    "industry": data.get("industry"),
                    "confidence": float(data.get("confidence", 1.0)),
                    "identifiers": _node_identifiers(data),
                })
                logger.debug(f"✅ Created/Updated Node: {entity_id} ({label})")
                return True

            elif action in ("LINK_ENTITY", "ADD_SYMPATHY_EDGE"):
                target_id = data.get("target_id") or data.get("sympathy_ticker")
                if not target_id:
                    return False

                source_label = resolve_node_label(
                    data.get("source_label"), entity_id, source=f"supervisor.{action}",
                )
                target_label = resolve_node_label(
                    data.get("target_label"), target_id, source=f"supervisor.{action}",
                )

                # Shared with the describer so the two cannot disagree about
                # what this proposal writes -- which they did, silently, for
                # every relationship the supervisor committed.
                relation = _proposed_predicate(action, data)
                
                if not is_valid_predicate(relation):
                    logger.warning(f"Rejected unauthorized graph predicate: {relation}")
                    return False

                refused = refusal_reason(relation, entity_id, target_id, data.get("relationship") or (data.get("properties") or {}).get("relationship"))
                if refused:
                    dropped("agents.supervisor.edge_refused", f"{relation} edge refused: {refused}", logger, detail=f"{entity_id} {target_id}")
                    return False

                props = data.get("properties", {})
                cypher = f"""
                MERGE (a:{source_label} {{name: $id}})
                ON CREATE SET a.id = $id, a.created_at = timestamp(), a.type = '{source_label}'
                MERGE (b:{target_label} {{name: $target_id}})
                ON CREATE SET b.id = $target_id, b.created_at = timestamp(), b.type = '{target_label}'
                MERGE (a)-[r:{relation}]->(b)
                ON CREATE SET r.created_at = timestamp()
                SET r.source = $source,
                    r.weight = $weight,
                    r.confidence = $confidence,
                    r.relationship = $relationship,
                    r.direction = $direction,
                    r.method = $method,
                    r.window = $window,
                    r.coefficient = $coefficient,
                    r.p_value = $p_value,
                    r.lag = $lag,
                    r.f_stat = $f_stat,
                    r.branching_ratio = $branching_ratio,
                    r.half_life = $half_life,
                    r.updated_at = timestamp(),
                    r.last_updated = timestamp()
                SET r += $extra
                """
                await self.neo4j.execute(cypher, {
                    "id": graph_node_id(entity_id, source_label),
                    "target_id": graph_node_id(target_id, target_label),
                    "source": default_source(payload),
                    "extra": _edge_extras(props),
                    "weight": _as_unit_interval(data.get("weight", props.get("weight", 1.0))),
                    "confidence": _as_unit_interval(
                        data.get("confidence", props.get("conviction", data.get("conviction"))),
                        default=None,
                    ),
                    "relationship": str(data.get("relationship", props.get("relationship", ""))),
                    "direction": str(data.get("direction", props.get("direction", UNDIRECTED))),
                    "method": str(props.get("method", "")),
                    "window": str(props.get("window", "")),
                    **_edge_stats(props),
                })
                await neighborhood_cache.invalidate(getattr(self, "redis", None), [graph_node_id(entity_id, source_label),
                                                                 graph_node_id(target_id, target_label)])
                logger.debug(f"✅ Created/Updated Edge: {entity_id} -[{relation}]-> {target_id}")
                return True

            elif action == "ADD_TAGS":
                tags = data.get("tags", [])
                label = resolve_node_label(
                    data.get("label"), entity_id, source="supervisor.ADD_TAGS",
                )
                if not tags:
                    return False

                cypher = f"""
                MERGE (e:{label} {{name: $id}})
                ON CREATE SET e.id = $id, e.created_at = timestamp()
                SET e.type = coalesce(e.type, '{label}')
                WITH e, coalesce(e.tags, []) + $new_tags AS all_tags
                UNWIND all_tags AS tag
                WITH e, collect(distinct tag) AS unique_tags
                SET e.tags = unique_tags,
                    e.updated_at = timestamp(),
                    e.last_updated = timestamp()
                """
                # `label`, not `source_label`. This branch has no source/target
                # pair -- it tags a single node -- and the name it does bind is
                # the one the MERGE above already uses. `source_label` is bound
                # only in the two link-handling branches, so this raised
                # UnboundLocalError every time a tag proposal arrived, inside a
                # handler that reported it as a Neo4j commit failure.
                await self.neo4j.execute(cypher, {"id": graph_node_id(entity_id, label), "new_tags": tags})
                logger.debug(f"✅ Added {len(tags)} tags to {entity_id}")
                return True

            else:
                logger.warning(f"Unknown proposal action: {action}")
                return False

        except Exception as e:
            logger.error(f"Neo4j commit failed for {entity_id}: {e}")
            raise
        finally:
            for lk, tok in list(acquired_locks.items()):
                await self.release_lock(lk, tok)


# One-time backfill of node types, run once per deployment.
#
# Typing was added to every write path in this audit, and it is forward-only:
# 533 of 238,388 nodes carried a `type` after the deploy, because the fix types
# what it writes and nothing had ever revisited what was already there. A graph
# that cannot answer "show me the companies" is not fixed by promising that
# future companies will be answerable.
#
# Two populations, handled differently:
#
#   ~36,000 nodes carry a meaningful label already -- Aircraft, Vessel,
#   AutonomousSystem, Company, Prefix -- and their type is simply that label.
#   This is free and exact.
#
#   ~237,855 carry only the generic `Entity` label, so the label says nothing.
#   Their kind is inferred from the shape of the identifier, which is the same
#   rule graph_node_id already applies when writing: a 0x-prefixed 40-hex string
#   is a wallet, and nothing else is guessed. An identifier that fits no known
#   shape is left untyped rather than labelled with a guess -- an untyped node
#   is a known gap and a wrongly-typed one is a silent error.
BACKFILL_MARKER_KEY = "sentinel:graph:type_backfill_version"
BACKFILL_VERSION = "1"

# Batched so a quarter-million-node update cannot hold a single transaction open
# long enough to stall the writes this service exists to perform.
BACKFILL_BATCH = 5000


async def ensure_graph_indexes(neo4j_client) -> int:
    """One index per label the supervisor is allowed to MERGE on.

    Every write this service makes is `MERGE (e:<Label> {name: $name})`, and the
    graph carried exactly one property index -- `Entity(name)` -- created before
    this code and by nothing in it. So a MERGE on any other label is a full
    label scan, measured on the live graph:

        Entity    253,072 nodes, indexed   ->        1 db hit
        Vessel      9,421 nodes            ->   18,843 db hits
        Aircraft   23,682 nodes            ->   47,365 db hits

    Two db hits per node, on every proposal, growing with the graph. The cost is
    not the query time today so much as the shape: it gets worse every day the
    platform runs, and the ontology path is one of the highest-volume writers in
    the system.

    RANGE indexes rather than uniqueness constraints, deliberately. A constraint
    would also stop MERGE creating a second node for the same name under
    concurrency -- which is worth having -- but it fails on existing duplicates,
    and this graph has 2,368 name-only Vessel nodes whose relationship to the
    mmsi-keyed ones has not been established. An index is safe to add now; the
    constraint is a decision that needs that question answered first.

    Idempotent: IF NOT EXISTS, run at every start.
    """
    if not neo4j_client:
        return 0
    created = 0
    for label in sorted(ALLOWED_NODE_LABELS):
        # Index name must be a valid identifier; the label is already
        # allowlisted, which is what makes the interpolation safe.
        try:
            await neo4j_client.query(
                f"CREATE INDEX idx_{label.lower()}_name IF NOT EXISTS "
                f"FOR (n:{label}) ON (n.name)"
            )
            created += 1
        except Exception as exc:
            swallowed("agents.supervisor.ensure_graph_indexes", exc, logger)
    logger.info(
        "Graph name indexes ensured for %d allowed label(s); a MERGE on an "
        "unindexed label was scanning the whole label.", created,
    )
    return created


async def backfill_node_types(neo4j_client, redis_client) -> None:
    """Types the nodes that predate the typing fix. Idempotent; runs once."""
    if not neo4j_client:
        return
    try:
        if redis_client:
            seen = await redis_client.raw.get(BACKFILL_MARKER_KEY)
            if seen and str(seen.decode() if isinstance(seen, bytes) else seen) == BACKFILL_VERSION:
                return
    except Exception as _exc:
        swallowed("agents.supervisor.backfill_node_types", _exc, logger)

    labelled_total = 0
    try:
        # 1. Nodes whose label already says what they are.
        for label in ("Aircraft", "Vessel", "Company", "AutonomousSystem", "Prefix", "Wallet"):
            while True:
                res = await neo4j_client.query(
                    f"""
                    MATCH (n:{label}) WHERE n.type IS NULL
                    WITH n LIMIT {BACKFILL_BATCH}
                    SET n.type = '{label}'
                    RETURN count(n) AS n
                    """
                )
                done = int((res or [{}])[0].get("n") or 0)
                labelled_total += done
                if done < BACKFILL_BATCH:
                    break

        # 2. Generic Entity nodes whose identifier shape is recognisable.
        #    Only the wallet shape is asserted; everything else stays untyped.
        wallet_total = 0
        while True:
            res = await neo4j_client.query(
                f"""
                MATCH (n:Entity)
                WHERE n.type IS NULL AND n.id =~ '(?i)^0x[0-9a-f]{{40}}$'
                WITH n LIMIT {BACKFILL_BATCH}
                SET n.type = 'Wallet'
                RETURN count(n) AS n
                """
            )
            done = int((res or [{}])[0].get("n") or 0)
            wallet_total += done
            if done < BACKFILL_BATCH:
                break

        logger.info(
            "Graph type backfill complete: %d node(s) typed from their label, "
            "%d wallet(s) typed from their identifier shape. Nodes whose kind "
            "cannot be established are left untyped rather than guessed.",
            labelled_total, wallet_total,
        )
        if redis_client:
            await redis_client.raw.set(BACKFILL_MARKER_KEY, BACKFILL_VERSION)
    except Exception as e:
        # A backfill that fails must not stop the supervisor: it is a repair of
        # history, and history keeps.
        logger.warning("Graph type backfill did not complete: %s", e)


# NOT THE LIVE PATH. No compose service runs this file.
#
# GraphSupervisor is constructed through build_agent in services/agents/main.py
# like every other agent; this standalone runner exists for local use. A graph
# type backfill was placed in here during the September audit and never ran --
# it had a caller, and the caller had no runtime. Anything that must execute in
# the deployment belongs on the class, reachable from the agent lifecycle:
# on_start() for one-shot work, or a loop started in run().
#
# scripts/check_reachability.py flags this file for exactly this reason.
async def start_supervisor():
    logger.info("🛡️ Graph Supervisor Online. Protecting Neo4j state.")
    from shared.db import get_redis, get_neo4j, get_timescale
    from shared.kafka import SentinelProducer, SentinelConsumer

    redis_client = await get_redis()
    db_client = await get_timescale()
    neo4j_client = await get_neo4j()

    producer = SentinelProducer(service_name="agent-supervisor")
    dlq = SentinelProducer(service_name="agent-supervisor-dlq")
    consumer = SentinelConsumer(
        topics=[Topics.ONTOLOGY_PROPOSALS],
        group_id="supervisor-group",
        auto_offset_reset="latest",
    )

    supervisor = GraphSupervisor(
        agent_name="supervisor",
        input_topics=[Topics.ONTOLOGY_PROPOSALS],
        redis_client=redis_client,
        db_client=db_client,
        neo4j_client=neo4j_client,
        producer=producer,
        consumer=consumer,
        dlq=dlq,
    )
    await supervisor.run()


if __name__ == "__main__":
    asyncio.run(start_supervisor())