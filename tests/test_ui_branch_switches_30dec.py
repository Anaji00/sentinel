"""The 30 Dec 2026 interface branch changed scores, grades and links without a switch. Each now waits for one: off is main's behaviour."""
from __future__ import annotations

import asyncio
import pathlib
from types import SimpleNamespace

import pytest

from shared.utils import producer_grades as pg
from shared.utils import rule_probation as rp
from shared.utils import switches

ROOT = pathlib.Path(__file__).resolve().parents[1]
NEW = (switches.ENRICHMENT_SCORE_FIXES, switches.DARK_SHIP_FIXES, switches.CALIBRATE_RAW_SCORES, switches.GRADE_SYNTH_RULES_BY_ID,
       switches.CALL_EVIDENCE_FIXES, switches.LINK_TEST_STUDENT_T, switches.PUBLIC_PREVIEW_PAGES)


@pytest.fixture(autouse=True)
def _off(monkeypatch):
    for name in NEW:
        monkeypatch.delenv(name, raising=False)


def test_each_switch_is_documented_and_off() -> None:
    env = (ROOT / ".env.example").read_text(encoding="utf-8")
    for name in NEW:
        assert f"\n{name}=\n" in env and not switches.set_on(name)


def test_a_neutral_score_is_offered_to_other_domains_until_the_switch(monkeypatch) -> None:
    from services.enrichment.main import _is_cross_domain_signal as signal

    assert signal(0.5) and signal(0.7) and not signal(0.49) and not signal(None) and not signal(float("nan"))
    monkeypatch.setenv(switches.ENRICHMENT_SCORE_FIXES, "1")
    assert not signal(0.5) and signal(0.51)


def test_a_sanctioned_dark_ship_scores_lower_only_with_the_switch(monkeypatch) -> None:
    from services.enrichment import anomaly_scorer as scorer

    # The two lifts, as the scorer applies them: 0.5 for sanctions, then 2.0 for a watched strait.
    apart = scorer.lift_score(scorer.lift_score(0.4, 0.5), 2.0)
    shared = scorer.lift_score(scorer.lift_score(0.4, 0.5), 2.0, spent=0.5)
    assert shared < apart
    src = (ROOT / "services/enrichment/anomaly_scorer.py").read_text(encoding="utf-8")
    assert "spent += sanc_weight if share_ceiling else 0.0" in src


def _grades(group: str) -> dict:
    row = {"group": group, "n": 500}
    return {"family_days": {group: 30}, "correlation_families_5d": [{**row, "verdict": "moves more"}],
            "family_lift_5d": [{**row, "verdict": "beats a headline", "lift": 1.4}]}


def test_a_model_written_rule_is_graded_promoted_and_retired_under_its_id(monkeypatch) -> None:
    rule = {"rule_id": "syn_0a1b2c3d4e", "rule_name": "Peer Decoupling", "probation": True}
    # Off: by name, on main's own query.
    assert pg.graded_name(rule["rule_id"], rule["rule_name"]) == "Peer Decoupling" and pg.graded_name_sql() == "rule_name"
    assert not rp.on_probation(rule, pg.move_flagging_families(_grades("Peer Decoupling")))

    monkeypatch.setenv(switches.GRADE_SYNTH_RULES_BY_ID, "1")
    assert pg.graded_name("rule_peer", "Peer Decoupling") == "Peer Decoupling"          # shipped rules keep their names
    assert rp.on_probation(rule, pg.move_flagging_families(_grades("Peer Decoupling")))  # another rule's grades do not clear it
    assert not rp.on_probation(rule, pg.move_flagging_families(_grades(rule["rule_id"])))  # its own do
    bad = {"family_days": {rule["rule_id"]: 30}, "correlation_families_5d": [{"group": rule["rule_id"], "n": 500, "verdict": "as usual"}]}
    assert rp.graded_out({rule["rule_id"]: rule}, bad) == [rule["rule_id"]]
    assert rp.graded_out({rule["rule_id"]: rule}, {**bad, "correlation_families_5d": [{"group": "Peer Decoupling", "n": 500, "verdict": "as usual"}]}) == []


def test_the_grader_stores_what_the_readers_look_up(monkeypatch) -> None:
    from services.agents import grader

    assert grader.corr_sql() == grader._CORR_SQL.replace("SELECT rule_name,", "SELECT rule_name AS rule_name,", 1)
    monkeypatch.setenv(switches.GRADE_SYNTH_RULES_BY_ID, "1")
    assert "CASE WHEN starts_with(rule_id, 'syn_') THEN rule_id ELSE rule_name END AS rule_name" in grader.corr_sql()


def test_the_trader_halves_a_name_on_the_rules_own_grades(monkeypatch) -> None:
    import json

    from services.agents import auto_trader as tr

    class _Raw:
        def __init__(self, grades: dict) -> None:
            self.blob = json.dumps(grades)

        async def get(self, _key: str) -> str:
            return self.blob

    class _Db:
        async def query(self, _sql: str, *_args: object) -> list:
            return [{"ticker": "ACME", "rule_id": "syn_0a1b2c3d4e", "rule_name": "Peer Decoupling"}]

    def weights(group: str) -> object:
        job = SimpleNamespace(raw=_Raw(_grades(group)), db=_Db())
        return asyncio.run(tr.AutoTrader._risk_weights(job, ["ACME", "OTHER"]))   # type: ignore[arg-type]

    monkeypatch.setattr(tr, "alert_risk_scale", lambda: 0.5)
    by_name = weights("Peer Decoupling")
    assert by_name and by_name["ACME"] < by_name["OTHER"]
    monkeypatch.setenv(switches.GRADE_SYNTH_RULES_BY_ID, "1")
    left = weights("Peer Decoupling")
    assert not left or left["ACME"] == left["OTHER"]
    own = weights("syn_0a1b2c3d4e")
    assert own and own["ACME"] < own["OTHER"]


def test_a_slow_database_does_not_close_the_live_feed(monkeypatch) -> None:
    from services.api_gateway.routes import events

    sent: list = []

    class _Socket:
        def __init__(self) -> None:
            self.app = SimpleNamespace(state=SimpleNamespace(db=self))

        async def query(self, _sql: str) -> list:
            raise asyncio.TimeoutError()

        async def receive(self) -> dict:
            while not sent:
                await asyncio.sleep(0.01)
            return {"type": "websocket.disconnect"}

        async def send_json(self, data: dict) -> None:
            sent.append(data)

    async def run() -> None:
        queue: asyncio.Queue = asyncio.Queue()
        queue.put_nowait((0.9, {"event_id": "live"}))
        await asyncio.wait_for(events._send_live_feed(_Socket(), 0.0, queue), 5)   # type: ignore[arg-type]

    asyncio.run(run())
    assert sent == [{"event_id": "live"}]


def test_the_page_never_says_live_trading_is_armed(monkeypatch) -> None:
    from services.api_gateway.routes import integrations

    monkeypatch.setenv("BROKER_TYPE", "alpaca_live")
    monkeypatch.setenv("ALPACA_LIVE_CONFIRM", "I_UNDERSTAND_THIS_IS_REAL_MONEY")
    monkeypatch.setenv("ALPACA_API_KEY", "k")
    monkeypatch.setenv("ALPACA_SECRET_KEY", "s")
    got = asyncio.run(integrations.execution_status())
    assert got["is_live_capital"] is False and got["operational"] is False and "paper" in got["warning"]


def test_a_restore_with_database_errors_goes_on_and_ends_non_zero() -> None:
    text = (ROOT / "scripts/restore.sh").read_text(encoding="utf-8")
    first = text.index('if [ "$pg_rc" -ne 0 ]')
    assert "exit" not in text[first:text.index("fi", first)].replace("(exit $pg_rc)", "")
    assert text.rstrip().endswith("fi") and 'exit "$pg_rc"' in text[text.index("health.sh"):]
