"""Owner's list, 28 Nov 2026: the board reads quotes in batches, the analyst sees the signal matrix, and the customer trial has a history."""
import asyncio
import inspect
import json
from datetime import date, timedelta

from services.agents import dossier_engine as de
from services.agents.adversarial_wargamer import AdversarialWargamerAgent
from services.agents.analyst_agent import AnalystAgent
from shared.utils import analyst as an
from shared.utils import customer_links as cl
from shared.utils.quote_cache import quote_key


class _Raw:
    def __init__(self, data=None, fail=False):
        self.data, self.fail, self.calls = data or {}, fail, []

    async def mget(self, keys):
        self.calls.append(list(keys))
        if self.fail:
            raise RuntimeError("down")
        return [self.data.get(k) for k in keys]


def test_live_prices_are_read_in_one_call_and_a_failed_read_gives_none():
    engine = object.__new__(de.DossierEngine)
    engine.raw = _Raw({quote_key("AAA"): json.dumps({"price": 10.5})})
    got = asyncio.run(engine._live_prices(["AAA", "BBB"]))
    assert list(got) == ["AAA"] and len(engine.raw.calls) == 1
    engine.raw = _Raw(fail=True)
    assert asyncio.run(engine._live_prices(["AAA"])) == {}
    run_once = inspect.getsource(de.DossierEngine.run_once)
    assert "self.raw.get(positioning_key(" not in run_once and "await self._live_price(" not in run_once


def _signal(group, name, display="x", status="published", direction=0):
    return {"group": group, "name": name, "display": display, "status": status, "direction": direction, "as_of": "2026-11-27T10:00:00"}


def test_matrix_facts_say_how_far_each_reading_is_shown_and_leave_out_the_model_rank():
    doc = {"signals": [_signal("model", "monthly rank"), _signal("options", "IV skew"), _signal("execution", "daily dollar volume (est.)"),
                       _signal("execution", "cost to trade $1M (est.)", "5 bps", "context"), _signal("insider", "open-market net", "$+1M", "no_edge"),
                       _signal("price", "return 1 day")]}
    lines = an.matrix_facts(doc, 12)
    assert [line.split(",")[0] for line in lines] == ["options reading", "insider reading", "execution reading"]
    assert "[published research, not shown here] (as of 2026-11-27)" in lines[0] and "[no edge measured here]" in lines[1]
    assert an.matrix_facts({}, 12) == [] and len(an.matrix_facts({"signals": [_signal("short", "dtc")] * 20}, 12)) == 12


def test_the_analyst_adds_the_matrix_and_reuses_its_session():
    src = inspect.getsource(AnalystAgent)
    # Moved out of analyse() on 18 Dec: an alert analysed at once and a big mover chosen later share _view, so both get the matrix.
    assert "await self._matrix_facts(raw, ticker)" in inspect.getsource(AnalystAgent._view)
    assert "await self._view(" in inspect.getsource(AnalystAgent.analyse) and "await self._view(" in inspect.getsource(AnalystAgent._study)
    assert "async with aiohttp.ClientSession() as s" not in src and "self._session = aiohttp.ClientSession()" in src


def test_the_wargamer_no_longer_focuses_on_the_retired_domain():
    assert "cyber" not in AdversarialWargamerAgent.FOCUS_DOMAINS


def test_each_past_session_uses_only_what_was_dated_by_then():
    day = date(2026, 1, 5)
    links = {"SUP": [(day + timedelta(days=2), "CUS", 50.0)]}
    series = {("CUS", "llm_news_30"): [(day, 0.1), (day + timedelta(days=5), 0.9)]}
    sessions = [day + timedelta(days=i) for i in (0, 2, 4, 5, 130)]
    got = {(d - day).days: v for _, d, feature, v in cl.propagated_history(links, series, sessions)}
    assert got == {2: 0.1, 4: 0.1, 5: 0.9}                    # none before the link was filed; none once the value is 120 days old


def test_the_history_matches_the_single_day_function_on_that_day():
    day = date(2026, 3, 2)
    links = {"SUP": [(day, "A", 60.0), (day, "B", 20.0)]}
    series = {("A", "fil_change"): [(day, 1.0)], ("B", "fil_change"): [(day, 3.0)]}
    assert cl.propagated_history(links, series, [day]) == cl.propagated_rows(links, {("A", "fil_change"): 1.0, ("B", "fil_change"): 3.0}, day)
