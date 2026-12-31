"""Checkable scenario claims, the cause of an unusual move and the pack-fed record-only draft (30 Nov 2026)."""
from __future__ import annotations

import asyncio
from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from shared.utils import move_cause as mcause
from shared.utils import scenario_claims as sc


def item(observable, comparator="above", threshold=2.0, unit="%", entity="AAA", horizon="1week", polarity="confirm", n=0):
    return {"n": n, "hypothesis": 0, "polarity": polarity, "horizon": horizon,
            "signal": {"entity": entity, "observable": observable, "comparator": comparator, "threshold": threshold, "unit": unit}}


def claim(observable, priced={"AAA": 0.02}, **kw):
    model_kind = kw.pop("model_kind", None)
    return sc.compile_claim(item(observable, **kw), priced, model_kind=model_kind)


def test_the_signal_s_own_number_and_direction_become_the_bound() -> None:
    up = claim("price rise")
    assert (up["kind"], up["threshold"], up["bound"], up["sessions"], up["threshold_from"]) == ("price_up", 0.02, "reaches", 5, "signal")
    assert claim("share price drop", threshold=5)["kind"] == "price_down"
    quiet = claim("price change", comparator="below", threshold=0.2)
    assert (quiet["kind"], quiet["bound"], quiet["threshold"]) == ("price_either", "stays_within", 0.002)
    assert claim("volume spike", threshold=50)["threshold"] == 1.5 and claim("volume spike", threshold=None)["threshold"] == 2.0
    filed = claim("files an 8-K", comparator="occurs", threshold=None, unit=None)
    assert (filed["kind"], filed["form"]) == ("filing", "8-K")


def test_with_no_number_the_bound_is_what_would_be_unusual_for_that_stock() -> None:
    got = claim("price rise", comparator="occurs", threshold=None, unit=None, horizon="72h")
    assert got["sessions"] == 3 and got["threshold"] == pytest.approx(2 * 0.02 * 3 ** 0.5, abs=1e-6) and got["threshold_from"] == "usual range"
    unmeasured = claim("price rise", comparator="occurs", threshold=None, unit=None, priced={"AAA": None})
    assert unmeasured["kind"] is None and "usual move is not measured" in unmeasured["unmeasurable"]


def test_what_daily_data_cannot_show_stays_unmeasurable_with_its_reason() -> None:
    # All but the last four were compiled as a plain price or volume claim in a first or second try on stored signals.
    for words in ("correlated price movement with D", "price divergence from D", "movement diverges from LKQ after 24h",
                  "unusual insider trade volume", "unusual insider purchase volume", "sell volume spike", "hourly trading volume",
                  "put options volume", "price change without volume surge", "price drawdown vs QQQ", "on-chain transfer volume",
                  "price change opposite to QQQ", "regular market open price movement", "price spike duration", "price stability",
                  "unusual order imbalance", "implied volatility rises", "price outperforms the sector"):
        got = claim(words, model_kind="price_either")                    # even a model's label cannot force one in
        assert got["kind"] is None and not sc.needs_model(got), words
    vague = claim("confirmed hijacking report")
    assert vague["kind"] is None and sc.needs_model(vague)
    assert claim("price rise", entity="MMSI:416007000")["unmeasurable"] == "names no stock with stored prices"
    assert "two ways" in claim("price drop", comparator="below")["unmeasurable"]
    assert "unit" in claim("volume jump", unit="minutes")["unmeasurable"]


def test_the_plain_sentences_are_still_understood() -> None:
    for words, kind in (("price rise", "price_up"), ("stock price drop >5%", "price_down"), ("trading volume", "volume"),
                        ("daily share volume above 20-day average", "volume"), ("price change %", "price_either"),
                        ("sharp sell-off", "price_down"), ("price movement", "price_either"), ("volume surge", "volume")):
        assert claim(words)["kind"] == kind, words


def test_no_source_file_holds_a_control_character_where_a_pattern_meant_a_word_boundary() -> None:
    """30 Nov 2026: an editing step wrote word-boundary marks as backspace characters, in two files. Both patterns compiled and matched
    nothing: a filter on company names had never fired, and the first claim rules let through what they were written to refuse."""
    from pathlib import Path

    root = Path(__file__).resolve().parents[1]
    bad = [p.relative_to(root).as_posix() for folder in ("services", "shared", "scripts", "tests") for p in (root / folder).rglob("*.py")
           if any(b < 32 and b not in (9, 10, 13) for b in p.read_bytes())]
    assert not bad, bad


def test_a_number_written_only_in_the_words_is_not_replaced_by_the_rules_own() -> None:
    got = claim("price change exceeds 1%", threshold=None, unit=None)
    assert got["kind"] is None and "only in the words" in got["unmeasurable"] and not sc.needs_model(got)
    assert claim("price change exceeds 1%", threshold=1)["threshold"] == 0.01


def test_a_model_may_only_name_the_measure_never_the_number_or_a_filing() -> None:
    named = claim("it keeps pushing higher", model_kind="price_up", comparator="above", threshold=3)
    assert (named["kind"], named["threshold"], named["compiled_by"]) == ("price_up", 0.03, "model")
    assert claim("an announcement lands", model_kind="filing")["kind"] is None
    assert set(sc.KindAnswer.model_fields) == {"n", "kind"}


@pytest.mark.parametrize("horizon,sessions", [("immediate", 1), ("24h", 1), ("72h", 3), ("1week", 5), ("2 weeks", 10), ("1month", 21),
                                              ("6 months", 21), ("soon", 5)])
def test_a_written_horizon_becomes_a_number_of_sessions(horizon, sessions) -> None:
    assert sc.sessions_of(horizon) == sessions


MARKET = [date(2026, 10, 1) + timedelta(days=i) for i in range(40)]
BASE = MARKET[29]


def bars(after, volumes=None):
    closes = [100.0] * 30 + list(after)
    vols = [1000.0] * 30 + list(volumes or [1000.0] * len(after))
    return list(zip(MARKET, closes, vols))


def test_a_claim_is_met_as_soon_as_it_happens_and_failed_only_at_its_end() -> None:
    c = claim("price rise", threshold=5)
    assert sc.judge(c, BASE, bars([101, 106]), MARKET[:32]) == {"status": "met", "observed": 0.06, "decided_on": MARKET[31]}
    assert sc.judge(c, BASE, bars([101, 102]), MARKET[:32])["status"] == "open"
    assert sc.judge(c, BASE, bars([101, 102, 101, 103, 104]), MARKET[:35])["status"] == "not_met"
    assert sc.judge(c, BASE, bars([]), MARKET[:30])["status"] == "open"


def test_a_quiet_claim_and_an_absent_one_are_judged_the_other_way_round() -> None:
    quiet = claim("price change", comparator="below", threshold=2)
    assert sc.judge(quiet, BASE, bars([101, 100, 99.5, 100, 101]), MARKET[:35])["status"] == "met"
    assert sc.judge(quiet, BASE, bars([103]), MARKET[:31])["status"] == "not_met"
    absent = claim("volume spike", comparator="absent", threshold=None)
    assert sc.judge(absent, BASE, bars([100] * 5), MARKET[:35])["status"] == "met"
    assert sc.judge(absent, BASE, bars([100], volumes=[2500.0]), MARKET[:31])["status"] == "not_met"


def test_missing_prices_are_no_data_and_a_filing_before_the_scenario_does_not_count() -> None:
    c = claim("price rise", threshold=5)
    assert sc.judge(c, BASE, [], MARKET[:35])["status"] == "no_data"
    f = claim("files an 8-K", comparator="occurs", threshold=None, unit=None)
    assert sc.judge(f, BASE, [], MARKET[:35], [(BASE, "8-K")])["status"] == "not_met"
    assert sc.judge(f, BASE, [], MARKET[:35], [(MARKET[31], "8-K")])["status"] == "met"


HEADLINES = [{"headline": "Acme shares jump as Beta agrees to buy the company for $4 billion", "created_at": "2026-11-27T10:00:00", "url": "u"}]


def test_a_cause_counts_only_when_its_words_are_in_the_headline_it_names() -> None:
    good = mcause.checked(mcause.Cause(kind="deal", headline_number=1, quote="Beta agrees to buy the company"), HEADLINES, 0.2)
    assert good["status"] == "found" and good["kind"] == "deal" and good["url"] == "u"
    for bad in (mcause.Cause(kind="deal", headline_number=1, quote="Beta confirms the takeover today"),
                mcause.Cause(kind="deal", headline_number=2, quote="Beta agrees to buy the company"),
                mcause.Cause(kind="deal", headline_number=1, quote="Acme"), mcause.Cause(kind="deal", quote="Beta agrees to buy the company")):
        assert mcause.checked(bad, HEADLINES, 0.2)["status"] == "rejected"
    assert mcause.checked(mcause.Cause(kind="none_found"), HEADLINES, 0.2)["status"] == "not_found"


def test_a_share_sale_is_never_given_as_the_cause_of_a_rise() -> None:
    """The first test answer, 30 Nov 2026: KYMR +47% put down to "Closing of Upsized $1.75 Billion Public Offering". The quote was real."""
    news = [{"headline": "Kymera Announces Closing of Upsized $1.75 Billion Public Offering", "created_at": "2026-11-25T21:00:00", "url": "u"}]
    answer = mcause.Cause(kind="capital_raise", headline_number=1, quote="Closing of Upsized $1.75 Billion Public Offering")
    rise = mcause.checked(answer, news, 0.47)
    assert rise["status"] == "against_the_move" and rise["kind"] == "capital_raise" and rise["quote"] is None and rise["headline"] is None
    assert mcause.checked(answer, news, -0.12)["status"] == "found"               # a sale can explain a fall
    invented = mcause.Cause(kind="capital_raise", headline_number=1, quote="shares rose on the offering news")
    assert mcause.checked(invented, news, 0.47)["status"] == "rejected"           # a quote that is not there is still its own fault


class _Raw:
    def __init__(self):
        self.n: dict = {}

    async def incr(self, key):
        self.n[key] = self.n.get(key, 0) + 1
        return self.n[key]

    async def expire(self, *_a):
        return True


def test_every_research_call_is_hosted_leaves_quota_and_stops_at_its_cap(monkeypatch) -> None:
    from services.reasoning import scenario_research as sr

    async def room(*_a, **kw):
        assert kw["reserve"] == sr.QUOTA_LEFT_FOR_WRITER
        return True

    monkeypatch.setattr(sr.hosted_llm, "has_capacity", room)
    monkeypatch.setenv("SCENARIO_CAUSE_DAILY_CAP", "2")
    raw = _Raw()
    got = [asyncio.run(sr.may_call(raw, "move_cause")) for _ in range(3)]
    assert got[0] == got[1] == sr.DEFAULT_MODEL and got[2] is None
    monkeypatch.setenv(sr.MODEL_ENV, "qwen2.5:7b")
    assert asyncio.run(sr.may_call(_Raw(), "move_cause")) is None                  # never a local stand-in


def test_a_research_call_waits_for_the_allowance_the_writer_just_used_and_not_for_ever(monkeypatch) -> None:
    from services.reasoning import scenario_research as sr

    answers: list = []
    waits: list = []

    async def room(*_a, **_k):
        return answers.pop(0)

    async def wait(seconds):
        waits.append(seconds)

    monkeypatch.setattr(sr.hosted_llm, "has_capacity", room)
    answers[:] = [False, False, True]
    assert asyncio.run(sr.may_call(_Raw(), "pack_shadow", wait)) == sr.DEFAULT_MODEL
    assert waits == [sr.QUOTA_LOOK_APART_SEC] * 2
    waits.clear()
    answers[:] = [False] * sr.QUOTA_LOOKS
    raw = _Raw()
    assert asyncio.run(sr.may_call(raw, "pack_shadow", wait)) is None
    assert len(waits) == sr.QUOTA_LOOKS - 1 and not raw.n                    # a refused call spends none of the day's cap


def test_the_second_draft_is_the_same_writer_plus_the_pack_and_nothing_else() -> None:
    from services.reasoning import scenario_research as sr

    pack = {"findings": ["JBLU moved with JOBY beyond what the market explains."],
            "stocks": [{"ticker": "JOBY", "price": {"usual_daily_move": 0.044, "usual_range_5d": {"move": 0.195}}}]}
    got = sr.pack_prompt("THE PROMPT", pack)
    assert got.startswith("THE PROMPT\n\n=== CALCULATED FROM STORED DATA") and "usually moves 4.4% a day" in got
    wrote = []

    class Db:
        async def execute(self, sql, *params):
            wrote.append(sql)

    other = SimpleNamespace(model="qwen2.5:7b")
    assert asyncio.run(sr.pack_shadow(Db(), None, other, SimpleNamespace(rule_id="r"), {}, None, None, pack, [])) is False and not wrote


def test_the_comparison_replaces_instructions_the_live_prompt_still_holds() -> None:
    from services.reasoning.scenario_generator import SCENARIO_SYSTEM_PROMPT
    from services.reasoning.scenario_research import revised_system

    got = revised_system(SCENARIO_SYSTEM_PROMPT)
    assert "insider options sweep + cyber CVE" not in got and "would be met by chance" in got
    with pytest.raises(ValueError):
        revised_system("another prompt")


def test_a_cause_the_input_never_showed_and_a_bound_inside_the_noise_are_counted() -> None:
    assert sc.causes_without_evidence("Insider buying or coordinated manipulation ahead of a merger", "peer link found") == [
        "deal", "insiders", "manipulation"]
    assert sc.causes_without_evidence("insider selling", "an insider sold stock") == []
    small = claim("price rise", threshold=0.5, horizon="1week")                        # usual 2% a day: 0.5% is inside a week's noise
    large = claim("price rise", threshold=6, horizon="1week")
    assert sc.within_noise([small, large, claim("volume spike", threshold=50)], {"AAA": 0.02}) == (1, 2)


# 4 Dec 2026: this test held the last finished session as the start. 15 of the first 44 settled claims were settled by the session under
# way, or its pre-market, when the scenario was written, so the start is now the first close after the writing time.
def test_a_claim_is_measured_from_the_first_close_after_it_was_written() -> None:
    from services.reasoning.scenario_research import claim_base_session

    assert claim_base_session(datetime(2026, 11, 30, 5, tzinfo=timezone.utc)) == date(2026, 11, 30)       # Monday before the open
    assert claim_base_session(datetime(2026, 11, 30, 15, tzinfo=timezone.utc)) == date(2026, 11, 30)      # during the session
    assert claim_base_session(datetime(2026, 11, 30, 22, tzinfo=timezone.utc)) == date(2026, 12, 1)       # after the close
    assert claim_base_session(datetime(2026, 11, 27, 19, tzinfo=timezone.utc)) == date(2026, 11, 30)      # a half day, after 13:00
    assert claim_base_session(datetime(2026, 11, 28, 15, tzinfo=timezone.utc)) == date(2026, 11, 30)      # a Saturday


def test_minute_and_price_level_sentences_are_refused_even_with_a_model_s_label() -> None:
    for words in ("price rebound 30m", "price swing 5m", "price change 1m", "trade volume percent change 1m",
                  "price breach of support level $41.20", "price closes above $12"):
        got = claim(words, threshold=None, unit=None, model_kind="price_either")
        assert got["kind"] is None and not sc.needs_model(got), words
    assert claim("price rise")["version"] == 2


def test_a_hypothesis_is_judged_only_with_both_sides_measured_and_nothing_open() -> None:
    def rows(*pairs):
        return [{"polarity": p, "status": s} for p, s in pairs]

    assert sc.hypothesis_verdict(rows(("confirm", "met"), ("deny", "open"))) is None and sc.hypothesis_verdict([]) is None
    for pairs, want in (((("confirm", "met"), ("deny", "not_met")), "confirmed"), ((("confirm", "not_met"), ("deny", "met")), "ruled_out"),
                        ((("confirm", "met"), ("deny", "met")), "mixed"), ((("confirm", "not_met"), ("deny", "not_met")), "neither"),
                        ((("confirm", "met"), ("deny", "unmeasurable")), "one_sided"), ((("confirm", "met"), ("deny", "no_data")), "no_data"),
                        ((("confirm", "unmeasurable"),), "unmeasurable")):
        assert sc.hypothesis_verdict(rows(*pairs))["verdict"] == want, pairs


def test_verdicts_are_stored_once_per_finished_hypothesis() -> None:
    from services.reasoning import scenario_research as sr

    class DB:
        saved = []

        async def query(self, sql, *args):
            assert sql == sr._UNJUDGED_SQL and args[0] in sc.VERSIONS
            if args != (sc.VERSION,):
                return []           # 31 Dec 2026: claims of both versions are judged, each stored under its own
            return [{"scenario_id": "a", "hypothesis": 0, "polarity": p, "status": s} for p, s in (("confirm", "met"), ("deny", "not_met"))]

        async def execute(self, sql, *args):
            self.saved.append(args)

    assert asyncio.run(sr.record_verdicts(DB())) == {"confirmed": 1}
    assert DB.saved == [("a", 0, 2, "confirmed", 1, 1, 0, 1)]
