"""The stock agent's model calls are tagged with the shared context their prompt carried; nothing about the prompt changes (owner, 4 Dec 2026)."""
import asyncio
import inspect
import json
import logging

from services.agents import prediction_scoring as ps
from services.agents.base import SentinelAgent
from services.agents.stock_correlation_agent import StockCorrelationAgent
from shared.utils import context_tag as ct

CONTEXT = ("Active Bulletins:\n- [quant_trading_engine->signal] [x] looks strong\n- [macro_intelligence_engine->alert] rates\n"
           "Swarm Consensus: No combined view.\nCross-Agent Memories:\n- [macro_intelligence_engine]: an earlier note [stock_correlation_agent]")


def test_the_tag_names_the_peers_quoted_and_nothing_inside_their_text():
    tag = ct.describe(CONTEXT, "stock_correlation_agent", others_with_context=2)
    assert tag["peers"] == ["macro_intelligence_engine", "quant_trading_engine"] and tag["seen"] and tag["consensus_line"]
    assert tag["chars"] == len(CONTEXT) and tag["others_with_context"] == 2 and not tag["own_only"] and ct.group_of(tag) == "peers"


def test_no_context_and_own_conclusions_only():
    assert ct.describe("", "a") == {"seen": False, "chars": 0, "peers": [], "own_only": False, "consensus_line": False, "others_with_context": 0}
    own = ct.describe("Your Own Recent Conclusions (do not restate):\n- it fell", "a")
    assert own["own_only"] and ct.group_of(own) == "no_peers"


class _Raw:
    def __init__(self):
        self.hashes = {}

    async def hset(self, key, field, value):
        self.hashes.setdefault(key, {})[field] = value


class _Redis:
    def __init__(self):
        self.raw = _Raw()


class _Agent(SentinelAgent):
    async def handle(self, *a, **k):
        return None

    @property
    def output_topic(self):
        return None


def test_model_calls_are_tagged_and_the_no_model_series_are_not():
    async def run():
        agent = _Agent.__new__(_Agent)
        agent.name, agent.redis, agent.logger = "stock_correlation_agent", _Redis(), logging.getLogger("t")
        make = lambda strategy: ps.AgentPrediction(agent_name=agent.name, ticker="AAPL", direction="up", conviction=0.6, entry_price=1.0, strategy=strategy)
        ps.set_prediction_source({})
        await agent._store_context_tag(make(None))
        assert agent.redis.raw.hashes == {}
        ps.CURRENT_SHARED_CONTEXT.set(ct.describe(CONTEXT, agent.name))
        kept = [make(None), make("sympathy:AAPL")]
        for pred in kept + [make("baseline:BZ=F"), make("evidence:AAPL")]:
            await agent._store_context_tag(pred)
        stored = agent.redis.raw.hashes[ct.TAGS_KEY]
        assert set(stored) == {p.prediction_id for p in kept} and json.loads(stored[kept[0].prediction_id])["seen"]
        ps.set_prediction_source({})                      # the next message starts clean
        assert ps.CURRENT_SHARED_CONTEXT.get() is None

    asyncio.run(run())


def test_the_call_is_tagged_before_it_is_recorded_and_the_prompt_is_unchanged():
    record = inspect.getsource(SentinelAgent.record_prediction)
    assert "await self._store_context_tag(pred)" in record
    src = inspect.getsource(StockCorrelationAgent)
    tag = src.index("CURRENT_SHARED_CONTEXT.set(shared)")
    assert tag < src.index('strategy=f"sympathy:') and tag < src.index("await self.publish_bulletin(", tag)
    assert 'cross_block = f"\\n- Cross-Agent Memory:\\n{cross_context}" if cross_context else ""' in src
    assert ct.SECTION_MARK == "- Cross-Agent Memory:"


def test_a_batch_tells_each_pair_how_many_others_carried_context():
    async def run():
        agent = StockCorrelationAgent.__new__(StockCorrelationAgent)

        async def none(**kw):
            return None

        agent._execute_with_telemetry = none
        items = [(f"k{i}", {"message": {}, "section": s}) for i, s in enumerate(("a - Cross-Agent Memory: x", "b", "c - Cross-Agent Memory: y"))]
        await agent._assess_batch(items)
        return [item["others_with_context"] for _, item in items]

    assert asyncio.run(run()) == [1, 2, 1]
