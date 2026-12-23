"""N11 to N16 (17 Dec 2026): subjects on rows written outside enrichment, links, places, the wider country table and the
graded-noise tag. Pass marks: reports/Expansion N11-N16 pre-registration - 17 Dec.md."""
from __future__ import annotations

import inspect
from datetime import datetime, timezone

from shared.models import Entity, EntityType, EventType, NormalizedEvent
from shared.utils.correlation_funnel import build
from shared.utils.event_links import kalshi_url, polymarket_url, sec_link
from shared.utils.event_place import country_from_tags, home_country
from shared.utils.market_entities import country_code, entities_in, strip_wire_tags
from shared.utils.producer_grades import GRADED_NOISE_TAG, with_noise_tag
from shared.utils.subject_links import subjects_of


# N11 -------------------------------------------------------------------------------------------------------------------

def test_an_earnings_reaction_row_carries_its_stock_as_a_subject() -> None:
    from services.agents.earnings_reaction import _EVENTS_SQL, _row
    row = _row({"ticker": "NVDA", "ear": 0.05, "known_at": datetime(2026, 12, 16, 21, tzinfo=timezone.utc),
                "release_day": "2026-12-15", "dollar_volume_20d": 9e9})
    assert "subject:stock:NVDA" in row[4] and "exposes:NVDA" in row[4]
    # The type is stored, and refreshed when the last 10 days are rewritten.
    assert "'instrument'" in _EVENTS_SQL and "primary_entity_type = EXCLUDED.primary_entity_type" in _EVENTS_SQL


def test_the_filing_extractor_stores_subject_type_subjects_and_link() -> None:
    from services.agents import filing_extractor
    assert "'instrument'" in filing_extractor._EVENTS_SQL and " url)" in filing_extractor._EVENTS_SQL
    src = inspect.getsource(filing_extractor.FilingExtractor._write)
    assert "with_subjects(" in src and "sec_link(" in src


# N12 -------------------------------------------------------------------------------------------------------------------

def test_market_links_use_the_formats_checked_in_a_browser() -> None:
    assert polymarket_url("west-indies-women-vs-pakistan") == "https://polymarket.com/market/west-indies-women-vs-pakistan"
    assert kalshi_url("KXWTI-26DEC1714-T58.99") == "https://kalshi.com/markets/kxwti/kxwti-26dec1714"
    assert kalshi_url("KXFED-26DEC") == "https://kalshi.com/markets/kxfed/kxfed-26dec"
    assert kalshi_url("KXFED") == "https://kalshi.com/markets/kxfed"


def test_a_market_id_that_is_not_one_gets_no_link() -> None:
    for bad in (None, "", "UNKNOWN", "a/b", "../x", "<script>", "PREDICTION-CONTRACT", "Will-Bitcoin-hit-100k"):
        assert polymarket_url(bad) is None, bad
    for bad in (None, "", "UNKNOWN", "a/b", "../x", "<script>", "kx wti"):
        assert kalshi_url(bad) is None, bad


def test_only_sec_addresses_are_kept_as_filing_links() -> None:
    assert sec_link("https://www.sec.gov/Archives/edgar/data/1/0001-index.htm") == "https://www.sec.gov/Archives/edgar/data/1/0001-index.htm"
    assert sec_link("http://www.sec.gov/Archives/x.htm") == "https://www.sec.gov/Archives/x.htm"
    for bad in (None, "", "https://evil.example/sec.gov", "javascript:alert(1)", "https://sec.gov.evil.example/x", "ftp://www.sec.gov/x"):
        assert sec_link(bad) is None


def test_every_linked_builder_sets_url() -> None:
    from services.enrichment.enrichers import prediction, tradfi
    assert "url=polymarket_url(slug)" in inspect.getsource(prediction.PredictionEnricher._enrich_polymarket)
    assert "url=kalshi_url(ticker)" in inspect.getsource(prediction.PredictionEnricher._enrich_kalshi)
    assert "url=sec_link(" in inspect.getsource(tradfi.TradFiEnricher._enrich_insider)


# N13, N14 --------------------------------------------------------------------------------------------------------------

def test_a_company_event_with_a_us_address_on_file_gets_us() -> None:
    home = frozenset({"NVDA"})
    assert home_country("insider_trade", "instrument", "nvda", None, home) == "US"
    assert home_country("market_anomaly", "company", "NVDA", None, home) == "US"
    assert home_country("insider_trade", "instrument", "TSM", None, home) is None      # no address on file
    assert home_country("insider_trade", "instrument", "NVDA", "CA", home) is None     # a place it already has is kept
    assert home_country("headline", "company", "NVDA", None, home) is None             # a story is not where the company sits
    assert home_country("insider_trade", "country", "NVDA", None, home) is None


def test_a_headline_with_one_country_gets_it_and_two_get_none() -> None:
    assert country_from_tags("headline", ["subject:country:KR", "macro"], None) == "KR"
    assert country_from_tags("headline", ["subject:country:KR", "subject:country:KP"], None) is None
    assert country_from_tags("headline", ["subject:country:KR"], "JP") is None
    assert country_from_tags("market_anomaly", ["subject:country:KR"], None) is None
    assert country_from_tags("headline", ["subject:country:XYZ"], None) is None


def _event(kind: EventType, entity_type: EntityType, entity_id: str, tags: list) -> NormalizedEvent:
    return NormalizedEvent(type=kind, source="t", occurred_at=datetime.now(timezone.utc),
                           primary_entity=Entity(id=entity_id, type=entity_type, name=entity_id), tags=tags)


def test_placing_sets_only_the_country_never_region_or_coordinates() -> None:
    from services.enrichment.main import place_event
    e = _event(EventType.INSIDER_TRADE, EntityType.INSTRUMENT, "NVDA", [])
    before = (e.region, e.latitude, e.longitude)
    place_event(e, frozenset({"NVDA"}))
    assert e.country_code == "US" and (e.region, e.latitude, e.longitude) == before
    h = _event(EventType.HEADLINE, EntityType.COUNTRY, "Seoul", ["subject:country:KR"])
    place_event(h, frozenset())
    assert h.country_code == "KR"


def test_a_failed_home_address_read_is_tried_again_within_minutes(monkeypatch) -> None:
    # Code review, 17 Dec 2026: a failure at start-up was stamped as a read, so company events had no country for an hour.
    import asyncio
    import services.enrichment.main as em

    class _Raw:
        def __init__(self) -> None:
            self.calls, self.fail = 0, True

        async def hkeys(self, key):
            self.calls += 1
            if self.fail:
                raise ConnectionError("redis down")
            return [b"NVDA"]

    raw = _Raw()
    redis = type("R", (), {"raw": raw})()
    monkeypatch.setattr(em, "_home_tickers", (float("-inf"), frozenset()))

    async def run() -> tuple:
        loop = asyncio.get_running_loop()
        first = await em._home_ticker_set(redis)
        raw.fail = False
        soon = await em._home_ticker_set(redis)                    # inside the retry pause: no second read yet
        at, kept = em._home_tickers
        monkeypatch.setattr(em, "_home_tickers", (at - em.HOME_TICKERS_RETRY_SEC - 1, kept))
        later = await em._home_ticker_set(redis)
        return first, soon, later, loop.time()

    first, soon, later, _ = asyncio.run(run())
    assert first == frozenset() and soon == frozenset() and later == frozenset({"NVDA"}) and raw.calls == 2


# N15 -------------------------------------------------------------------------------------------------------------------

def test_short_forms_read_as_the_tables_own_name() -> None:
    assert entities_in("UK inflation falls", "", {}) == ["United Kingdom"]
    assert entities_in("S. Korean stocks open higher", "", {}) == ["South Korea"]
    assert entities_in("Northern Ireland power-sharing deal", "", {}) == ["United Kingdom"]
    assert entities_in("DR Congo rebels take town", "", {}) == ["Democratic Republic of the Congo"]
    assert sorted(entities_in("Uganda votes; Kosovo talks", "", {})) == ["Kosovo", "Uganda"]


def test_abbreviation_letters_are_not_read_as_a_korea() -> None:
    assert entities_in("U.S. Korea talks resume", "", {}) == []
    assert entities_in("U.N. Korea vote delayed", "", {}) == []
    assert entities_in("(LEAD) U.N. adopts N. Korean human rights resolution", "", {}) == ["North Korea"]


def test_the_united_states_and_ambiguous_names_stay_out() -> None:
    for text in ("US stocks rise", "America first", "Georgia runoff", "Jordan scores 40", "Jersey Shore", "Niger Delta",
                 "Iceland Foods sales rise", "Verstappen wins in Monaco"):
        assert entities_in(text, "", {}) == [], text


def test_old_names_still_read_and_longer_names_win() -> None:
    assert entities_in("South Sudan fighting", "", {}) == ["South Sudan"]
    assert entities_in("American Samoa storm", "", {}) == ["American Samoa"]
    assert country_code("United Kingdom") == "GB" and country_code("U.K.") == "GB" and country_code("LD") is None


def test_a_country_primary_in_any_spelling_becomes_a_subject() -> None:
    assert "subject:country:GB" in subjects_of("headline", [], "UK", "country", "Ryanair data breach", {})
    assert "subject:country:KR" in subjects_of("headline", [], "S. Korea", "country", "Exports rise", {})


def test_wire_tags_are_removed_only_from_the_front() -> None:
    assert strip_wire_tags("(2nd LD) U.N. adopts resolution") == "U.N. adopts resolution"
    assert strip_wire_tags("(LEAD) (URGENT) Seoul says") == "Seoul says"
    assert strip_wire_tags("[News Focus] Markets") == "Markets"
    assert strip_wire_tags("Apple (AAPL) rises") == "Apple (AAPL) rises"
    # A stock in brackets at the front is the ticker reader's, not a wire tag (code review, 17 Dec 2026).
    assert strip_wire_tags("(NVDA) Nvidia jumps") == "(NVDA) Nvidia jumps"
    assert strip_wire_tags("[TSLA] Tesla recalls cars") == "[TSLA] Tesla recalls cars"
    assert strip_wire_tags("(3rd LD) (EDITORIAL from Korea Herald on Dec. 17) Text") == "Text"
    assert strip_wire_tags(None) == ""


def test_the_news_reader_reads_names_without_the_wire_tag() -> None:
    from services.enrichment.enrichers import news
    src = inspect.getsource(news)
    assert "name_text = f\"{strip_wire_tags(title)} {summary}\"" in src
    assert "RE_TICKER_EXTRACT.findall(name_text[:600])" in src
    # spaCy went onto a worker thread in PR-10 so it stops blocking the loop, so the
    # call is no longer spelled nlp(...). What this line is about is that both readers
    # see the tag-stripped text, not how the slow one is dispatched.
    assert "nlp, name_text[:500]" in src or "nlp(name_text[:500])" in src


# N16 -------------------------------------------------------------------------------------------------------------------

def test_an_alert_from_a_graded_rule_is_tagged_once() -> None:
    retired = {"rule_event"}
    assert with_noise_tag("rule_event (NVDA)", ["x"], retired) == ["x", GRADED_NOISE_TAG]
    assert with_noise_tag("rule_event", [GRADED_NOISE_TAG], retired) == [GRADED_NOISE_TAG]
    assert with_noise_tag("other_rule", ["x"], retired) == ["x"]
    assert with_noise_tag("other_rule", None, set()) == []


def test_the_save_path_tags_before_it_saves() -> None:
    from services.correlation import main
    src = inspect.getsource(main)
    i = src.index("async def _persist_then_publish")
    body = src[i:i + 1500]
    assert body.index("with_noise_tag(") < body.index("store.save_correlation(cluster)")


def test_the_funnel_flags_graded_families_and_counts_tagged_alerts() -> None:
    rows = [{"rule_name": "rule_event (NVDA)", "alert_tier": 1, "n": 6, "entities": 1, "noise": 2},
            {"rule_name": "other", "alert_tier": 2, "n": 4, "entities": 1, "noise": 0}]
    out = build(rows, {"rule_event"})
    fam = {f["family"]: f for f in out["families"]}
    assert fam["rule_event"]["graded_noise"] is True and fam["rule_event"]["noise_tagged"] == 2
    assert fam["other"]["graded_noise"] is False
    assert out["graded_noise"] == {"families": 1, "correlations": 6, "share": 0.6, "tagged": 2}


def test_the_noise_share_counts_only_graded_rules_not_their_whole_family() -> None:
    # Code review, 17 Dec 2026: one graded variant flagged the family, and every rule in it was counted as noise.
    rows = [{"rule_name": "rule_event (NVDA)", "alert_tier": 1, "n": 2, "entities": 1, "noise": 2},
            {"rule_name": "rule_event (AAPL)", "alert_tier": 2, "n": 8, "entities": 1, "noise": 0}]
    out = build(rows, {"rule_event (NVDA)"})
    fam = out["families"][0]
    assert fam["graded_noise"] is True and fam["correlations"] == 10 and fam["graded_noise_correlations"] == 2
    assert out["graded_noise"]["correlations"] == 2 and out["graded_noise"]["share"] == 0.2


def test_unreadable_grades_are_not_shown_as_no_noise() -> None:
    out = build([{"rule_name": "rule_event", "alert_tier": 1, "n": 3, "entities": 1}])
    assert out["graded_noise"] is None and out["families"][0]["graded_noise"] is None
