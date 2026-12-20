"""Case-file facts in words: no internal names, no citations, no cut brackets (18 Dec 2026)."""
import asyncio
import json
import pathlib
import re
from datetime import date, datetime, timedelta, timezone

import pytest

from services.api_gateway.routes import scenarios
from shared.utils import case_file as cf
from shared.utils import feature_words as fw
from shared.utils.stock_features import REGISTRY, TRIAL_REGISTRY, expired

SLUG = re.compile(r"\b[a-z][a-z0-9]*(?:_[a-z0-9]+)+\b")
NOW = datetime(2026, 12, 18, 12, tzinfo=timezone.utc)
VALUES = (-1.0, -0.32, -0.0004, 0.0, 0.00004, 0.0142, 0.25, 0.5, 1.0, 22.0)


def _clean(text: str) -> None:
    assert not SLUG.search(text), text
    assert text.count("(") == text.count(")"), text
    assert not re.search(r"\b(19|20)\d{2}\b|&(?!P)", text), text


def test_every_registered_feature_has_its_own_sentence():
    assert set(fw.FEATURE_SENTENCE) == set(REGISTRY)


@pytest.mark.parametrize("name", sorted(REGISTRY))
def test_no_value_brings_back_a_name_a_citation_or_an_open_bracket(name):
    for v in VALUES:
        _clean(fw.sentence(name, v, REGISTRY[name].description).replace("S&P 500", ""))


@pytest.mark.parametrize("name,value,says", [
    ("fil_change", 0.01416, "differs 1.4%"),
    ("fil_change", 0.00004, "under 0.01%"),
    ("comention_mom_21", -0.04214, "moved -4.2% on average"),
    ("ins_npr_182", -1.0, "were all sales"),
    ("ins_npr_182", 0.0, "evenly split"),
    ("ins_buyers_91", 0.0, "No insiders bought"),
    ("ins_buyers_91", 1.0, "1 insider bought"),
    ("ins_opp_sells_91", 3.0, "3 insider sales"),
    ("ev_alert_drift_5", -1.0, "Lagged the S&P 500"),
    ("ev_13d_activist", 0.0, "not activist"),
    ("ev_guidance", 0.05, "raised the company's own guidance by 5.0%"),
    ("ev_guidance", -1.0, "lowered the company's own guidance"),
    ("llm_news_30", -0.0133, "bad on balance"),
    ("llm_news_30", -0.0001, "balanced (mean -0.00"),
    ("cmdty_exposure_21", -0.285, "moved against it over 21 sessions"),
])
def test_the_sentence_says_what_the_value_means(name, value, says):
    assert says in fw.sentence(name, value)


def test_guidance_without_a_figure_gives_none():
    assert "%" not in fw.sentence("ev_guidance", 1.0)


def test_a_feature_without_a_sentence_keeps_its_description_without_the_citation():
    d = "Information discreteness, sign(12-1 return) x share (Da, Gurun & Warachka 2014)"
    assert fw.sentence("fip_id_252", 0.5, d) == "Information discreteness, sign(12-1 return) x share: 0.5"
    assert fw.sentence("new_thing_5", 0.5) == "new thing 5: 0.5"
    for name, f in TRIAL_REGISTRY.items():
        assert not re.search(r"\(\D*(19|20)\d{2}\)", fw.sentence(name, 0.5, f.description)), name


def test_the_case_file_is_in_words_and_keeps_the_stored_name_and_value():
    case = cf.build("XOM", features={"fil_change": (0.01416, "2026-12-17", REGISTRY["fil_change"].description)},
                    headlines=[("2026-12-17", "word " * 60, 1)], now=NOW)
    head, fact = case["facts"]
    _clean(fact["text"])
    assert fact["feature"] == "fil_change" and fact["value"] == 0.01416 and fact["as_of"] == "2026-12-17"
    assert head["text"].endswith("word…")


def test_the_route_puts_an_already_stored_file_in_words_and_changes_nothing_else():
    today = datetime.now(timezone.utc).date().isoformat()          # the route reads the clock, and an old fact is dropped
    old = {"ticker": "XOM", "built_at": "t", "facts": [
        {"id": "F1", "kind": "move", "text": "XOM moved +1.0% over the last session", "value": 0.01, "as_of": "latest close", "source": "daily_bars"},
        {"id": "F2", "kind": "feature", "text": "comention_mom_21 = -0.04214: 21-session return of the firms (Scherbina & Schl",
         "value": -0.04214, "as_of": today, "source": "stock_features_daily"},
        {"id": "F3", "kind": "alert", "text": "Alert: a = b", "value": True, "as_of": "2026-12-17", "source": "correlations"}]}

    class _Redis:
        async def get(self, key):
            return json.dumps(old)

    got = asyncio.run(scenarios.get_case_file("xom", redis=_Redis()))
    _clean(got["facts"][1]["text"])
    assert [got["facts"][0], got["facts"][2]] == [old["facts"][0], old["facts"][2]]
    assert {k: v for k, v in got["facts"][1].items() if k not in ("text", "feature")} == \
        {k: v for k, v in old["facts"][1].items() if k != "text"}
    assert cf.readable(got) == got


def test_a_value_is_good_through_its_last_valid_day_and_gone_the_day_after():
    for name, f in REGISTRY.items():
        last = date(2026, 12, 18) - timedelta(days=f.ttl_days)
        assert not expired(name, last.isoformat(), date(2026, 12, 18)), name
        assert expired(name, (last - timedelta(days=1)).isoformat(), date(2026, 12, 18)), name
    assert not expired("not_registered", "2020-01-01", date(2026, 12, 18)) and not expired("fil_change", "", date(2026, 12, 18))


def test_expired_facts_are_left_out_when_written_and_when_read():
    feats = {"ev_alert_drift_5": (1.0, "2026-11-04", ""), "ins_buyers_91": (2.0, "2026-12-11", "")}
    assert [f["feature"] for f in cf.build("XOM", features=feats, now=NOW)["facts"]] == ["ins_buyers_91"]
    wrote = cf.build("XOM", features=feats, closes=[110.0, 100.0], now=datetime(2026, 11, 5, tzinfo=timezone.utc))
    assert [f["id"] for f in wrote["facts"]] == ["F1", "F2", "F3"]
    left = cf.readable(wrote, NOW)["facts"]
    assert [(f["id"], f["kind"]) for f in left] == [("F1", "move"), ("F3", "feature")], "the facts left keep their ids"


def test_every_reader_of_a_stored_file_goes_through_readable():
    """A reader that takes the stored facts as they are would show expired ones: each file that loads CASE_KEY calls readable."""
    root = pathlib.Path(__file__).resolve().parents[1]
    for path in (root / "services").rglob("*.py"):
        src = path.read_text(encoding="utf-8", errors="ignore")
        if re.search(r"\.get\((cf\.)?CASE_KEY", src):
            assert "readable(" in src, path
