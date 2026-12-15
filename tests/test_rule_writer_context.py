"""The rule writer's data context, its price watches, and the two new things a model-written rule can select on."""
from __future__ import annotations

from shared.models.correlation_rules import CLAUSE_KEYS
from shared.utils import cross_asset as ca
from shared.utils import synth_context as sc


def test_the_context_shows_the_data_and_what_surrounds_a_move() -> None:
    catalogue = sc.catalogue_lines([{"type": "insider_trade", "n": 40, "subjects": 9, "tags": ["open_market_sale"]}])
    cases = sc.case_lines([{"symbol": "ZNB", "move": -31.0, "related": [{"type": "headline", "n": 2, "headline": "Outflows"}]},
                           {"symbol": "ARGT", "move": -12.0, "related": []}])
    block = sc.context_block(catalogue, cases)
    assert "insider_trade: 40 events" in block and "open_market_sale" in block
    assert "ZNB moved -31.0%" in block and "Outflows" in block and "nothing else was recorded" in block
    assert "cross_asset_move" in block and "watches" in block


def test_a_watch_needs_a_real_ticker_with_history_and_room() -> None:
    ask = lambda symbol, active=(), sessions=250: sc.watch_problem(symbol, active, ca.FUNDS, sessions, ca.MIN_SESSIONS)
    assert ask("XLE") is None
    assert ask("CL=F") and ask("USO") and ask("XLE", active=["XLE"]) and ask("XLE", sessions=5)
    assert ask("XLE", active=[f"A{i}" for i in range(sc.MAX_MODEL_WATCHES)])


def test_an_expired_watch_is_dropped() -> None:
    assert list(sc.live_watches({b"XLE": b"200", "OLD": "50", "BAD": "x"}, 100.0)) == ["XLE"]


def test_a_watched_symbol_is_an_event_like_any_other() -> None:
    symbol, headline, tags = ca.describe("XLE", -6.0)
    assert symbol == "XLE" and "exposes:XLE" in tags and ca.TAG in tags and "-6.0%" in headline
    assert ca.threshold("XLE", 1.0) == 3.0


def test_the_engine_and_the_writer_agree_on_the_new_keys() -> None:
    from services.agents.rule_agent import CorrelationDef

    assert "move_down" in CLAUSE_KEYS and "move_down" in CorrelationDef.model_fields


def test_a_theme_in_a_name_is_tested_when_the_trigger_must_carry_it() -> None:
    from services.agents.rule_agent import _clause_tags_cover

    class _Rule:
        conditions = {"tags_all": ["exposes:CL=F"]}
        correlations: list = []

    assert _clause_tags_cover(_Rule(), "oil") and not _clause_tags_cover(_Rule(), "gold")


def test_a_hosted_model_is_retried_on_its_hosted_backup_and_never_on_a_local_one() -> None:
    from services.agents.base import retry_model

    groq, gemini = "groq/openai/gpt-oss-120b", "gemini/gemini-3.6-flash"
    assert retry_model(groq, "qwen2.5:7b", gemini) == gemini
    assert retry_model(groq, "qwen2.5:7b") == groq and retry_model(groq, None, "qwen2.5:7b") == groq
    assert retry_model("qwen2.5:3b", "qwen2.5:7b", gemini) == "qwen2.5:7b"
