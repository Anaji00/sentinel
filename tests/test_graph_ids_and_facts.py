"""Aircraft and wallet ids keep their lower case, ship nodes carry what the resolver reads back, and graph messages go out together
(three points left open by the 29 November review, fixed 24 December 2026)."""
import asyncio
import json
import types

import pytest

from services.enrichment import entity_resolver
from services.enrichment.enrichers.tradfi import TradFiEnricher
from services.enrichment.graph_writer import GraphWriter


class Producer:
    """A broker that takes a while to answer, and counts how many messages it held at once."""
    def __init__(self, wait=0.002):
        self.sent, self.wait, self.open, self.most = [], wait, 0, 0

    async def send(self, _topic, payload, key=None):
        self.open += 1
        self.most = max(self.most, self.open)
        await asyncio.sleep(self.wait)
        self.open -= 1
        self.sent.append((payload, key))


def _named(producer):
    return {(p["action"], p["entity_id"], p["data"].get("target_id")) for p, _ in producer.sent}


def test_aircraft_and_wallets_are_named_as_the_graph_names_them():
    producer = Producer()
    writer = GraphWriter(producer)

    async def run():
        await writer.upsert_aircraft("a1b2c3", {"callsign": "UAL42", "origin_country": "United States", "operator_ticker": "UAL", "region": "Black Sea"})
        await writer.link_entities("0xAbC", "TRANSACTED_WITH", "0xDEF", source_label="Wallet", target_label="Wallet")
    asyncio.run(run())
    assert _named(producer) == {
        ("MERGE_ONTOLOGY_NODE", "a1b2c3", None), ("LINK_ENTITY", "a1b2c3", "UNITED STATES"), ("LINK_ENTITY", "a1b2c3", "UAL"),
        ("LINK_ENTITY", "a1b2c3", "BLACK SEA"),          # regions and flags are stored in capitals; another spelling would be a second node
        ("LINK_ENTITY", "0xabc", "0xdef")}
    assert {key for p, key in producer.sent if p["entity_id"] == "a1b2c3"} == {"a1b2c3"}
    assert producer.most > 1


def test_a_ship_node_gets_its_type_once_it_is_known():
    producer = Producer()
    writer = GraphWriter(producer)

    async def run():
        await writer.upsert_vessel("636092000", {"name": "SEA STAR", "vessel_type": "Unknown", "flag_state": "Liberia"})
        for _ in range(3):
            await writer.upsert_vessel("636092000", {"name": "SEA STAR", "vessel_type": "Tanker", "flag_state": "Liberia"})
    asyncio.run(run())
    nodes = [p["data"]["identifiers"] for p, _ in producer.sent if p["action"] == "MERGE_ONTOLOGY_NODE"]
    assert nodes == [{"flag_state": "Liberia"}, {"vessel_type": "Tanker", "flag_state": "Liberia"}]


class Graph:
    """Answers a query with the columns it asked for."""
    async def query(self, cypher, params):
        node = {"mmsi": params["mmsis"][0], "vessel_type": "Tanker", "flag_state": "Liberia", "flags": None, "watchlist_tags": None}
        return [{k: v for k, v in node.items() if k == "mmsi" or f"v.{k} as" in cypher}]


@pytest.mark.parametrize("on, kind", [(False, "Unknown"), (True, "Tanker")])
def test_the_ship_type_is_read_back_only_when_switched_on(monkeypatch, on, kind):
    monkeypatch.setattr(entity_resolver, "VESSEL_FACTS_FROM_GRAPH", on)
    resolver = entity_resolver.EntityResolver(None, Graph())
    assert asyncio.run(resolver.resolve_vessel("636092000", {"ShipName": "SEA STAR"}))["vessel_type"] == kind


def test_a_large_filers_holdings_go_out_together_and_a_failed_one_is_not_counted():
    producer = Producer()
    plain = producer.send

    async def send(topic, payload, key=None):
        if payload["data"].get("target_id") == "T7":
            raise ConnectionError("broker gone")
        await plain(topic, payload, key)

    producer.send = send
    enricher = types.SimpleNamespace(graph=GraphWriter(producer))
    holdings = [types.SimpleNamespace(ticker=f"T{i}", weight_pct=0.1, market_value_usd=1.0, shares=1.0, change_type="") for i in range(450)]
    written = asyncio.run(TradFiEnricher._link_13f_holdings(enricher, "0001067983", "BERKSHIRE", holdings))
    assert written == 449 and len(producer.sent) == 449 and 100 < producer.most <= 200
    assert json.dumps(producer.sent[0][0])
