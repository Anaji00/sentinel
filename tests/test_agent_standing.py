"""A producer is record-only until the owner names it proven: it moves no combined view and sizes nothing (27 Nov 2026)."""
from __future__ import annotations

import asyncio
import pathlib

from services.agents.consensus_engine import AgentBulletin, ConsensusEngine
from shared.utils.agent_standing import RECORD_ONLY_SUMMARY, family, influences, sizing_win_prob
from shared.utils.quant_calc import kelly_criterion

ROOT = pathlib.Path(__file__).resolve().parents[1]


class _Store:
    def __init__(self, bulletins):
        self.raw, self.bulletins, self.written = self, bulletins, {}

    async def scan(self, cursor=0, match="", count=100):
        return 0, [f"k{i}" for i in range(len(self.bulletins))] if "bulletin" in match else []

    async def mget(self, keys):
        return [b.model_dump_json() for b in self.bulletins][: len(keys)]

    async def get(self, key):
        return None

    async def set(self, key, val, ex=None):
        self.written[key] = val


def _bulletin(agent, direction="bullish"):
    return AgentBulletin(bulletin_id=agent, bulletin_type="signal", agent_name=agent, ticker="AAPL", expected_direction=direction, conviction=0.8)


def test_nothing_is_proven_by_default_and_a_side_series_is_its_own_producer(monkeypatch):
    monkeypatch.delenv("AGENT_PROVEN", raising=False)
    assert not influences("quant_trading_engine")
    monkeypatch.setenv("AGENT_PROVEN", " quant_trading_engine , ")
    assert influences("quant_trading_engine")
    assert not influences("quant_trading_engine.baseline") and not influences("") and not influences(None)


def test_unproven_bulletins_are_not_fused_and_the_stored_report_says_why(monkeypatch):
    monkeypatch.delenv("AGENT_PROVEN", raising=False)
    store = _Store([_bulletin("macro"), _bulletin("quant", "bearish")])
    report = asyncio.run(ConsensusEngine(store).analyze())
    assert report.consensus_signals == [] and report.contradictions == [] and report.ach_reports == []
    assert (report.total_active_bulletins, report.record_only_bulletins, report.summary) == (2, 2, RECORD_ONLY_SUMMARY)
    assert RECORD_ONLY_SUMMARY in store.written["sentinel:consensus:latest"]


def test_only_the_proven_producers_are_fused_and_one_alone_is_no_combined_view(monkeypatch):
    # 24 Dec 2026: this asserted one signal from the single proven producer. One opinion, or an agent beside its own side series, is not a combined view.
    three = [_bulletin("macro"), _bulletin("quant", "bearish"), _bulletin("macro.baseline")]
    monkeypatch.setenv("AGENT_PROVEN", "macro,macro.baseline")
    report = asyncio.run(ConsensusEngine(_Store(three)).analyze())
    assert report.consensus_signals == [] and report.contradictions == [] and report.record_only_bulletins == 1
    monkeypatch.setenv("AGENT_PROVEN", "macro,other")
    report = asyncio.run(ConsensusEngine(_Store([*three, _bulletin("other")])).analyze())
    assert [s.contributing_agents for s in report.consensus_signals] == [2] and report.record_only_bulletins == 2


def test_the_dashboard_sizes_nothing_from_unproven_calls(monkeypatch):
    from services.api_gateway.routes.explain import _observed_win_rate

    seen = []

    class _Db:
        async def query(self, sql, *args):
            seen.append((sql, args))
            return [{"wins": 62.0, "settled": 100.0}]

    monkeypatch.delenv("AGENT_PROVEN", raising=False)
    assert asyncio.run(_observed_win_rate(_Db(), "AAPL")) is None and seen == []
    monkeypatch.setenv("AGENT_PROVEN", "macro_intelligence_engine")
    assert asyncio.run(_observed_win_rate(_Db(), "AAPL")) == 0.62
    assert "agent_name = ANY($2" in seen[0][0] and seen[0][1] == ("AAPL", ["macro_intelligence_engine"])


def test_the_quant_engine_does_not_size_from_its_record_while_record_only():
    src = (ROOT / "services/agents/quant_trading_engine.py").read_text(encoding="utf-8")
    block = src[src.index("proven = influences(self.name)"):src.index("# Macro risk sizing check")]
    # 27 Nov 2026, code review: this asserted that win_prob was replaced by 0.5, which sized a losing record higher than its own measurement. The rate is
    # now only capped at 0.5 (see the test below).
    assert "win_prob = sizing_win_prob(win_prob, proven)" in block and 'card_source = "record_only"' in block
    assert "if not proven or card.predictions_made < MIN_KELLY_SAMPLES:" in block


def test_a_record_only_record_can_shrink_a_size_but_never_raise_it():
    for measured in (0.35, 0.40, 0.49, 0.5, 0.62, 0.85):
        capped = sizing_win_prob(measured, proven=False)
        assert capped <= measured and capped <= 0.5 and sizing_win_prob(measured, proven=True) == measured
        for payoff in (1.0, 1.2, 1.5, 3.0):
            assert kelly_criterion(capped, payoff, half_kelly=True) <= kelly_criterion(measured, payoff, half_kelly=True)
    assert kelly_criterion(sizing_win_prob(0.35, False), 1.5, half_kelly=True) == 0


def test_the_paper_trader_reads_no_agent_opinion():
    src = (ROOT / "services/agents/auto_trader.py").read_text(encoding="utf-8")
    assert "sentinel:consensus" not in src and "scorecard" not in src and "agent_predictions" not in src


def test_a_side_series_and_the_trial_copy_belong_to_their_agent():
    assert family("stock_correlation_agent.baseline") == family("stock_correlation_agent") and family("analyst_shadow.shock") == family("analyst_agent")
    assert family("macro_intelligence_engine") != family("analyst_agent") and family(None) == ""
