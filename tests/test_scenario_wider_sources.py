"""13 Dec 2026: scenarios were rare partly because the single model slot was claimed before anything checked whether
an alert could get a scenario, and nothing wrote one about several alerts together."""
import asyncio
import inspect
import json
from datetime import datetime, timezone

from shared.models import AlertTier, CorrelationCluster
from shared.utils import scenario_sources as src

NOW = datetime(2026, 12, 13, tzinfo=timezone.utc)


def row(n: int, subject: str, rule: str, tier: int = 2, rule_id: str = "r", events=()) -> src.AlertRow:
    return src.AlertRow(correlation_id=f"00000000-0000-0000-0000-{n:012d}", rule_id=rule_id, rule_name=rule, tier=tier,
                        detected_at=NOW, subject=subject, headline=f"{subject} {rule}", trigger_event_id=f"t{n}",
                        supporting_event_ids=list(events))


class Raw:
    def __init__(self, store=None):
        self.store = dict(store or {})

    async def get(self, k):
        return self.store.get(k)

    async def set(self, k, v, ex=None, nx=False):
        if nx and k in self.store:
            return None
        self.store[k] = v
        return True

    async def incr(self, k):
        self.store[k] = int(self.store.get(k) or 0) + 1
        return self.store[k]

    async def expire(self, *_a):
        return True

    async def delete(self, k):
        self.store.pop(k, None)


def test_convergence_needs_three_families_a_real_alert_and_no_recent_scenario() -> None:
    rows = [row(1, "AAA", "Peers", 1), row(2, "AAA", "Equity Block", 2, events=["e1", "e2"]), row(3, "AAA", "Headline", 1),
            row(4, "BBB", "Peers", 2), row(5, "BBB", "Equity Block", 2),
            row(6, "CCC", "Peers", 1), row(7, "CCC", "Equity Block", 1), row(8, "CCC", "Headline", 1),
            row(9, "DDD", "Peers"), row(10, "DDD", "Equity Block"), row(11, "DDD", "Restated", rule_id="PATTERN_X")]
    found = src.convergence_candidates(rows, retired=set(), covered=set())
    assert [s for s, _ in found] == ["AAA"]                      # BBB two families, CCC all WATCH, DDD's third is a restatement
    assert src.convergence_candidates(rows, retired={"Headline"}, covered=set()) == []
    assert src.convergence_candidates(rows, retired=set(), covered={"AAA"}) == []
    cluster = src.merged_cluster(src.CONVERGENCE_RULE_ID, "Several-Angle Convergence (AAA)", found[0][1], ["AAA"], "AAA: three")
    assert cluster.correlation_id.endswith("000000000002")       # attached to the strongest stored alert, no new row
    assert cluster.alert_tier == AlertTier.ALERT and cluster.supporting_event_ids == ["e1", "e2"]
    assert all(f in cluster.description for f in ("Peers", "Equity Block", "Headline"))


def test_the_scout_keeps_only_proposals_whose_alerts_exist_across_two_subjects() -> None:
    rows = [row(1, "STRAIT", "Chokepoint"), row(2, "XOM", "Equity Block"), row(3, "XOM", "Peers")]
    prompt, refs = src.scout_prompt(rows, retired=set())
    by_subject = {v.subject: k for k, v in refs.items()}
    assert len(refs) == 3 and "STRAIT" in prompt and len(prompt) <= src.SCOUT_MAX_PROMPT_CHARS
    two_xom = [k for k, v in refs.items() if v.subject == "XOM"]
    mechanism = "Delayed tankers raise the price of crude, which reaches the producer."
    out = src.ScoutOutput(proposals=[
        src.ScoutProposal(title="Made up reference", mechanism=mechanism, alert_refs=["A98", "A99"]),
        src.ScoutProposal(title="One subject only", mechanism=mechanism, alert_refs=two_xom),
        src.ScoutProposal(title="Strait to producer", mechanism=mechanism, tickers=["cvx", "not a ticker"],
                          alert_refs=[by_subject["STRAIT"], two_xom[0]])])
    accepted = src.accept_proposals(out, refs, covered=set())
    assert [p.title for p, _, _ in accepted] == ["Strait to producer"]
    # The model's own ticker (CVX) is no longer a subject here: it is added only after the instrument check.
    assert sorted(accepted[0][2]) == ["STRAIT", "XOM"]
    assert src.accept_proposals(out, refs, covered={"STRAIT", "XOM"}) == []
    big = [row(n, f"S{n}", f"F{n % 7}") for n in range(300)]
    prompt, refs = src.scout_prompt(big, retired=set())
    assert len(refs) <= src.SCOUT_MAX_ALERTS and len(prompt) <= src.SCOUT_MAX_PROMPT_CHARS


def test_an_alert_that_can_get_no_scenario_is_refused_before_the_slot(monkeypatch) -> None:
    from services.reasoning import main as rm
    from shared.utils import producer_grades

    monkeypatch.setattr(producer_grades, "move_flagging_families", lambda _g: {"Peers"})
    monkeypatch.setattr(producer_grades, "uninformative_rules", lambda _g: {"Noise"})

    def cluster(name="Peers", tier=AlertTier.ALERT, **metrics) -> CorrelationCluster:
        return CorrelationCluster(rule_id="r", rule_name=name, alert_tier=tier, trigger_event_id="t", description="d",
                                  metrics_summary=metrics or {"z": 3.0})

    def ask(c, raw):
        rm._RETIRED_CACHE["at"] = 0.0
        return asyncio.run(rm.scenario_refusal(c, raw))

    raw = Raw({})
    raw.store[__import__("shared.utils.signal_store", fromlist=["x"]).PRODUCER_GRADES_KEY] = json.dumps({"x": 1})
    before = dict(raw.store)
    assert ask(cluster(), raw) is None
    assert ask(cluster(tier=AlertTier.WATCH), raw) == "watch_tier"
    assert ask(cluster("Noise", tier=AlertTier.INTELLIGENCE), raw) == "rule_graded_uninformative"
    assert ask(cluster("Other"), raw) == "family_not_graded_to_flag_moves"
    assert raw.store == before                                    # asking spends nothing
    today = datetime.now(timezone.utc).date().isoformat()
    raw.store[f"sentinel:scenarios:family:{today}:Peers"] = str(rm.SCENARIO_FAMILY_DAILY_CAP)
    assert ask(cluster(), raw) == "scenario_family_share"
    rm._RETIRED_CACHE["at"] = 0.0

    source = inspect.getsource(rm.run_reasoning_loop)
    assert source.index("await scenario_refusal(cluster") < source.index("_budget.try_acquire(")
    assert "_defer(cluster, raw_data)" in source                  # a busy slot postpones an eligible alert


def test_each_wider_source_stops_at_its_daily_cap_and_covers_a_subject_once(monkeypatch) -> None:
    from services.reasoning import wider_sources as ws

    class Db:
        async def query(self, sql, *_a):
            if sql == ws._COVERED_SQL:
                return []
            return [row(i, "AAPL", name).model_dump() for i, name in enumerate(("Peers", "Equity Block", "Headline"), 1)]

    class Budget:
        async def is_available(self):
            return True

        async def try_acquire(self, **_kw):
            return True

        async def finish(self):
            return None

    async def reach(*_a):
        return True

    monkeypatch.setattr(ws, "cluster_reaches_instrument", reach)
    ran = []

    async def run(cluster, origin):
        ran.append((cluster.rule_id, origin))

    raw = Raw()
    assert asyncio.run(ws.convergence_pass(Db(), raw, Budget(), run)) == 1
    assert asyncio.run(ws.convergence_pass(Db(), raw, Budget(), run)) == 0          # the subject is claimed
    assert ran == [(src.CONVERGENCE_RULE_ID, "convergence")]
    monkeypatch.setattr(ws, "CONVERGENCE_DAILY_CAP", 1)
    raw.store = {k: v for k, v in raw.store.items() if "subject" not in k}
    assert asyncio.run(ws.convergence_pass(Db(), raw, Budget(), run)) == 0          # the day's attempts are used


def test_several_alert_scenarios_stay_off_a_single_rules_record() -> None:
    from services.reasoning import main as rm
    from services.reasoning.pattern_library import PatternLibrary
    from services.reasoning.scenario_tracker import ScenarioTracker
    from shared.utils.scenario_initial_state import build_initial_state

    assert build_initial_state([], 50, "c", "scout")["origin"] == "scout" and "origin" not in build_initial_state([], 50, "c")
    assert "scenario.correlation_id, origin)" in inspect.getsource(rm._save_scenario)
    for owner in (PatternLibrary, ScenarioTracker):
        assert "initial_state->>'origin'" in inspect.getsource(owner)


def test_the_other_alerts_context_reads_rows_as_the_database_returns_them(monkeypatch) -> None:
    """Times arrive as text; formatting them as dates failed every scenario for the first minutes after deploy."""
    from services.reasoning.context_builder import ContextBuilder

    class Db:
        async def query(self, sql, *_a):
            return [{"rule_name": "Headline", "summary_headline": "AAPL news", "detected_at": "2026-12-13T01:02:03+00:00"},
                    {"rule_name": "Peers", "summary_headline": None, "detected_at": NOW}]

    c = CorrelationCluster(rule_id="r", rule_name="Peers", alert_tier=AlertTier.ALERT, trigger_event_id="t", description="d",
                           entity_ids=["AAPL"])
    async def retired(self):
        return {"Peers"}

    monkeypatch.setattr(ContextBuilder, "_retired_rules", retired)
    assert asyncio.run(ContextBuilder(Db())._fetch_related_alerts(c)) == ["- 2026-12-13 01:02 Headline: AAPL news"]


def test_a_scenario_never_hangs_on_an_alert_that_has_one_and_its_subject_leads() -> None:
    taken = row(1, "PM", "Peers", 3).model_copy(update={"has_scenario": True})
    free = row(2, "VESSEL2", "Cluster", 2)
    cluster = src.merged_cluster(src.SCOUT_RULE_ID, "Scouted Connection", [taken, free], ["PM", "VESSEL2"], "a connection")
    assert cluster.correlation_id == free.correlation_id and cluster.primary_entity_id == "VESSEL2"
    assert src.merged_cluster(src.SCOUT_RULE_ID, "Scouted Connection", [taken], ["PM"], "a connection") is None


def test_one_bad_proposal_is_dropped_alone() -> None:
    good = {"title": "Strait to producer", "mechanism": "Delayed tankers raise the price of crude for the producer.",
            "alert_refs": ["A1", "A2"]}
    out = src.ScoutOutput(proposals=[good, {**good, "tickers": ["A", "B", "C", "D", "E"]}, good])
    assert len(out.proposals) == 2


def _wide(monkeypatch, free: bool, saved):
    from services.reasoning import wider_sources as ws

    class Budget:
        async def is_available(self):
            return free

        async def try_acquire(self, **_kw):
            return free

        async def finish(self):
            return None

    class Db:
        async def query(self, sql, *_a):
            if sql == ws._COVERED_SQL:
                return []
            return [row(n * 10 + i, s, name).model_dump() for n, s in enumerate(("AAPL", "MSFT"))
                    for i, name in enumerate(("Peers", "Equity Block", "Headline"), 1)]

    async def reach(*_a):
        return True

    async def no_wait(*_a):
        return None

    class Expiring(Raw):
        ttl: dict = {}

        async def expire(self, k, seconds):
            self.ttl[k] = seconds
            return True

    monkeypatch.setattr(ws, "cluster_reaches_instrument", reach)
    monkeypatch.setattr(ws.asyncio, "sleep", no_wait)
    ran = []

    async def run(cluster, origin):
        ran.append(cluster.primary_entity_id)
        return saved

    raw = Expiring()
    raw.ttl = {}
    return ws, raw, ran, asyncio.run(ws.convergence_pass(Db(), raw, Budget(), run))


def test_a_busy_slot_ends_the_pass_and_a_failed_attempt_gets_one_retry(monkeypatch) -> None:
    waits = []
    ws, raw, ran, written = _wide(monkeypatch, free=False, saved=None)
    monkeypatch.setattr(ws, "dropped", lambda name, *a, **k: waits.append(name))
    assert written == 0 and ran == [] and not [k for k in raw.store if ":subject:" in k]
    ws, raw, ran, written = _wide(monkeypatch, free=True, saved=None)
    assert len(ran) == 1 and [v for k, v in raw.ttl.items() if ":subject:" in k] == [ws.RETRY_SEC]
    ws, raw, ran, written = _wide(monkeypatch, free=True, saved=object())
    assert written == 1 and not [k for k in raw.ttl if ":subject:" in k]


def test_every_rule_level_reader_leaves_out_scenarios_from_several_alerts() -> None:
    from pathlib import Path

    root = Path(__file__).resolve().parents[1]
    one = "coalesce(s.initial_state->>'origin', '') = ''"
    for path, times in (("shared/utils/rule_feedback.py", 1), ("services/reasoning/pattern_library.py", 3),
                        ("shared/utils/confidence_calibration.py", 1), ("services/reasoning/scenario_tracker.py", 2),
                        ("services/reasoning/calibration_harness.py", 1), ("services/reasoning/signal_attribution.py", 3)):
        assert (root / path).read_text(encoding="utf-8").count(one) == times, path
    assert "if not r.get(\"origin\")" in (root / "services/agents/grader.py").read_text(encoding="utf-8")
    assert "skip_bar" not in (root / "services/reasoning/main.py").read_text(encoding="utf-8")

