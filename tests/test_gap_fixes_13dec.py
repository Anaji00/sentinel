"""13 Dec 2026: nine places where collected data or links silently reached nothing."""
import ast
import asyncio
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

from shared.db import Neo4jClient
from shared.utils import context_picks as cp
from shared.utils import market_entities as me
from shared.utils import scenario_sources as src

ROOT = Path(__file__).resolve().parents[1]
NOW = datetime(2026, 12, 13, tzinfo=timezone.utc)


def test_every_graph_method_the_resolver_calls_exists() -> None:
    tree = ast.parse((ROOT / "services/enrichment/entity_resolver.py").read_text(encoding="utf-8"))
    called = {n.func.attr for n in ast.walk(tree) if isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute)
              and isinstance(n.func.value, ast.Attribute) and n.func.value.attr == "neo4j"}
    assert called and all(hasattr(Neo4jClient, m) for m in called), called


def test_graph_facts_add_to_the_broadcast_and_never_replace_it() -> None:
    from services.enrichment.entity_resolver import EntityResolver

    class Graph:
        async def query(self, *_a):
            return [{"mmsi": "111000111", "vessel_type": None, "flags": ["shadow_fleet"], "flag_state": None, "watchlist_tags": None},
                    {"mmsi": "222000222", "vessel_type": None, "flags": None, "flag_state": None, "watchlist_tags": None}]

    r = EntityResolver.__new__(EntityResolver)
    r.neo4j = Graph()
    nodes = asyncio.run(r._vessel_nodes(["111000111", "222000222"]))
    assert list(nodes) == ["111000111"], "a node holding only its number says nothing"
    data = r._vessel_record("111000111", {"ShipName": "AURORA"}, nodes["111000111"])
    assert data["name"] == "AURORA" and "shadow_fleet" in data["flags"]


def test_company_links_are_matched_without_the_entity_label() -> None:
    correlator = (ROOT / "services/correlation/main.py").read_text(encoding="utf-8")
    discovery = (ROOT / "services/correlation/statistical_discovery.py").read_text(encoding="utf-8")
    assert "MATCH (e:Company {name: $id})" in correlator and "(a:Company OR a:Entity)" in discovery
    assert "HOLDS_STAKE_IN" not in correlator.split("CENTRAL_LINKS = ")[1].split("\n")[0]


def test_headlines_shown_to_a_scenario_are_about_its_subject(monkeypatch) -> None:
    from services.reasoning import context_builder as cb

    async def none(_raw):
        return {"PHILIP MORRIS INTERNATIONAL INC": "PM"}

    async def redis():
        return SimpleNamespace(raw=None)

    seen = []

    class Db:
        async def query(self, sql, *args):
            seen.append((sql, args))
            return []

    monkeypatch.setattr(cb, "load_aliases", none)
    monkeypatch.setattr(cb, "get_redis", redis)
    cluster = SimpleNamespace(primary_entity_id="PM", entity_ids=["PM"], detected_at=NOW)
    asyncio.run(cb.ContextBuilder(Db())._fetch_recent_news(cluster))
    sql, args = seen[0]
    assert "primary_entity_id" in sql and "philip" in args[4] and args[4].startswith(chr(92) + "m(")
    assert "PM" not in args[2] and "PM" not in args[3], "PM in a headline is a prime minister"
    cluster = SimpleNamespace(primary_entity_id="", entity_ids=[], detected_at=NOW)
    assert asyncio.run(cb.ContextBuilder(Db())._fetch_recent_news(cluster)) == [] and len(seen) == 1


def test_links_shown_are_economic_and_of_several_kinds() -> None:
    rels = ([{"rel": "GRANGER_CAUSES", "connected": "TSM"}, {"rel": "INSIDER_OF", "connected": "AN OFFICER"}]
            + [{"rel": "COMPETES_WITH", "connected": f"C{i}"} for i in range(11)]
            + [{"rel": "SUPPLIER_TO", "connected": f"S{i}"} for i in range(6)])
    shown = cp.pick_links(rels, 6)
    assert [r["rel"] for r in shown] == ["SUPPLIER_TO"] * 2 + ["COMPETES_WITH"] * 2 + ["GRANGER_CAUSES", "INSIDER_OF"]


def test_a_short_ticker_does_not_claim_another_companys_bulletin() -> None:
    assert not cp.bulletin_is_about({"primary_entity_name": "JPMORGAN CHASE", "ticker": "JPM"}, ["PM"])
    assert cp.bulletin_is_about({"ticker": "PM"}, ["PM"])
    assert cp.bulletin_is_about({"primary_entity_name": "Port of Fujairah"}, ["FUJAIRAH"])


def test_a_brief_reaches_the_subject_it_names() -> None:
    brief = {"primary_entity": "NVDA", "geographic_hotspots": ["Taiwan"]}
    assert cp.brief_is_about(brief, ["NVDA"], ["sympathy"]) and cp.brief_is_about(brief, ["X"], ["taiwan"])
    assert not cp.brief_is_about(brief, ["PM"], ["sympathy"])


def test_a_market_question_names_companies_countries_and_commodities() -> None:
    index = me.name_index({"AAPL": ("apple",), "TGT": ("target",)})
    assert me.entities_in("Will Apple's price target rise if China blocks WTI crude?", "apple-china", index) == ["AAPL", "China", "Crude Oil"]
    assert me.entities_in("Bitcoin up or down, Apple", "btc-updown-5m-1797124200", index) == []
    assert me.entities_in("Is Satoshi Apple alive? Will Apple ship?", "x", index) == ["AAPL"]
    assert me.entities_in("Who is Satoshi Apple", "x", index) == []


def test_stored_facts_are_said_only_when_there_is_something_to_say() -> None:
    assert cp.court_line("PLTR", []) is None and cp.lobbying_line("PLTR", []) is None
    rows = [{"year": 2026, "period": "Q3", "amount": 90000, "issues": ["Defense"]}, {"year": 2026, "period": "Q2", "amount": 5, "issues": []}]
    assert "$90,000" in cp.lobbying_line("PLTR", rows)
    views = [{"day": "2026-12-12", "views": 900}] + [{"day": "d", "views": 300}] * 20
    assert "3.0 times" in cp.attention_line("NVDA", views) and cp.attention_line("NVDA", [{"day": "d", "views": 300}] * 20) is None


def test_the_reader_of_stored_facts_survives_a_failing_source() -> None:
    from services.reasoning import subject_evidence as se

    class Db:
        async def query(self, sql, *_a):
            if sql == se._COURT_SQL:
                raise RuntimeError("down")
            if sql == se._EVENTS_SQL:
                return [{"type": "regulatory_event", "primary_entity_id": "PLTR", "occurred_at": NOW, "headline": "A notice"}]
            return []

    lines = asyncio.run(se.lines_for(Db(), ["PLTR"], "nothing"))
    assert lines == ["- PLTR regulatory event on 2026-12-13: A notice"], lines


def test_a_bulletin_carries_its_agents_record() -> None:
    from services.reasoning.context_builder import ContextBuilder

    class Db:
        async def query(self, *_a):
            return [{"agent": "quant_trading_engine", "graded": 40, "hit_rate": 0.45},
                    {"agent": "radar_agent", "graded": 3, "hit_rate": 1.0}]

    out = asyncio.run(ContextBuilder(Db())._with_records([{"agent_name": "quant_trading_engine"}, {"agent_name": "radar_agent"}]))
    assert out[0]["agent_record"].startswith("right 45% of 40") and "not enough" in out[1]["agent_record"]


def test_supply_follow_on_starts_from_flagged_companies() -> None:
    def row(n: int, subject: str, tier: int) -> src.AlertRow:
        return src.AlertRow(correlation_id=f"00000000-0000-0000-0000-{n:012d}", rule_id="r", rule_name="Peer Alert", tier=tier,
                            detected_at=NOW, subject=subject, headline=f"{subject} flagged", trigger_event_id=f"t{n}")

    rows = [row(1, "AAA", 3), row(2, "BBB", 2), row(3, "CCC", 1)]
    assert [s for s, _ in src.flagged(rows, set())] == ["AAA", "BBB"]
    found = src.followups(rows, set(), set(), src.flagged(rows, set()), [("AAA", "BBB")])
    assert [(a, p) for a, _, p, _ in found] == [("AAA", ["BBB"]), ("BBB", ["AAA"])]


def test_judges_holdings_are_said_when_there_are_any() -> None:
    assert cp.holdings_line("PLTR", 0) is None and "on 12 judges" in cp.holdings_line("PLTR", 12)


def test_the_brief_agent_is_capped_and_stays_off_the_graph(monkeypatch) -> None:
    from services.agents import knowledge_graph_engine as kg

    class Raw:
        def __init__(self):
            self.n = {}

        async def incr(self, key):          # one count per key: the hour's and the day's are kept apart
            self.n[key] = self.n.get(key, 0) + 1
            return self.n[key]

        async def expire(self, *_a):
            return True

    async def room(*_a, **_k):
        return True

    monkeypatch.setattr(kg, "KG_DAILY_CALL_CAP", 2)
    monkeypatch.setattr(kg.hosted_llm, "has_capacity", room)
    agent = kg.KnowledgeGraphEngine.__new__(kg.KnowledgeGraphEngine)
    agent.redis, agent.model = SimpleNamespace(raw=Raw()), "groq/openai/gpt-oss-20b"
    agent.fallback_model = "gemini/gemini-3.5-flash-lite"
    assert [asyncio.run(agent._may_call()) for _ in range(3)] == [True, True, False]
    # The hour's share stops a backlog spending the whole day's calls at once, as it did in 95 minutes on 13 Dec.
    monkeypatch.setattr(kg, "KG_DAILY_CALL_CAP", 100)
    monkeypatch.setattr(kg, "KG_HOURLY_CALL_CAP", 1)
    agent.redis = SimpleNamespace(raw=Raw())
    assert [asyncio.run(agent._may_call()) for _ in range(2)] == [True, False]
    assert kg._no_prose_to_extract({"type": "vessel_sts"}) and not kg._no_prose_to_extract({"type": "headline"})
    assert kg.KG_WRITE_GRAPH is False
    assert asyncio.run(agent._classify_and_merge_entity("ACME", {})) is None


def test_the_brief_agent_spends_nothing_on_a_bet_that_names_nobody() -> None:
    from services.agents import knowledge_graph_engine as kg

    agent = kg.KnowledgeGraphEngine.__new__(kg.KnowledgeGraphEngine)
    agent.capacity_or_defer = None      # reaching it would fail the test: the bet must be dropped before
    bet = {"type": "prediction_market_trade", "headline": "Big bet on UP for Bitcoin Up or Down", "named_entities": [], "anomaly_score": 0.9}
    assert asyncio.run(agent.handle(bet)) is None
