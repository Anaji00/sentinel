"""Phase 1: every event says what it bears on one way (shared/utils/subject_links.py)."""
from pathlib import Path

from shared.utils.subject_links import MAX_SUBJECTS, subjects_of

NAMES = {"boeing": "BA", "nvidia": "NVDA"}


def test_a_market_on_the_world_joins_a_country_a_theme_and_never_confers_an_exposure() -> None:
    got = subjects_of("prediction_market_trade", [], "will-china-raise-tariffs-on-boeing", "unknown",
                      "Will China raise tariffs on Boeing before July?", NAMES)
    assert {"subject:stock:BA", "subject:country:CN", "subject:theme:tariffs_and_trade"} <= set(got)
    assert not [t for t in got if t.startswith("exposes:")]


def test_a_bet_on_a_price_is_only_about_the_coin() -> None:
    assert subjects_of("prediction_market_trade", [], "btc-updown-15m-1", "unknown", "Bitcoin up or down?", NAMES) == ["subject:coin:BTC"]


def test_a_sector_story_is_about_the_theme_not_each_stock_in_its_bundle() -> None:
    got = subjects_of("headline", ["sector:semiconductors", "exposes:SOXX", "exposes:NVDA", "exposes:TSM"], "seeking", "media_source",
                      "Chip shortage deepens", NAMES)
    assert got == ["subject:theme:semiconductors"]


def test_fields_give_subjects_without_any_text() -> None:
    assert subjects_of("options_flow", [], "AVGO", "company", "AVGO calls", NAMES) == ["subject:stock:AVGO"]
    assert subjects_of("vessel_sts", ["exposes:CL=F", "zone:gulf_hormuz"], "271010160", "vessel", "a transfer", NAMES) == [
        "subject:commodity:CL=F", "subject:zone:gulf_hormuz"]
    assert subjects_of("crypto_trade", [], "BTCUSDT", "crypto_wallet", None, NAMES) == ["subject:coin:BTC"]
    assert subjects_of("headline", [], "yahoo_finance", "media_source", "Markets drift", NAMES) == []


def test_subjects_are_capped_and_the_enricher_adds_them_before_the_event_is_stored() -> None:
    many = [f"zone:z{i}" for i in range(30)]
    assert len(subjects_of("vessel_dark", many, "1", "vessel", None, NAMES)) == MAX_SUBJECTS
    src = Path("services/enrichment/main.py").read_text(encoding="utf-8")
    # The helper moved to shared/utils/subject_tagging.py on 15 Dec 2026 so the two writers outside the loop share it.
    assert 0 < src.index("add_subjects(e, subject_names)") < src.index("write_events_batch(batch_to_write)")


def test_a_word_that_is_also_a_ticker_or_a_coin_is_not_one() -> None:
    assert subjects_of("headline", [], "TRUMP", "unknown", "Trump meets leaders", NAMES) == []
    assert subjects_of("headline", [], "AEMRF", "company", None, NAMES) == []


def test_writers_outside_the_loop_and_range_bets_get_subjects() -> None:
    """15 Dec 2026: dark vessels, Alpaca news and index or bitcoin range bets carried no subject."""
    from types import SimpleNamespace

    from shared.utils.subject_tagging import tag_event, with_subjects

    assert "subject:stock:NVDA" in with_subjects("headline", ["stock_news", "exposes:NVDA"], {})
    dark = SimpleNamespace(type="vessel_dark", tags=["exposes:CL=F"], region="Persian Gulf", headline=None,
                           primary_entity=SimpleNamespace(id="271010160", type="vessel"))
    tag_event(dark, {})
    assert "subject:commodity:CL=F" in dark.tags
    assert subjects_of("prediction_market_trade", [], "KXINXY-26DEC31-B6000", "unknown", "S&P 500 range", NAMES) == [
        "subject:market:SPY"]
    assert subjects_of("prediction_market_trade", [], "KXNASDAQ100Y-26DEC31", "unknown", None, NAMES) == ["subject:market:QQQ"]
    assert subjects_of("prediction_market_trade", [], "will-the-price-of-bitcoin-be-between-90k-and-92k", "unknown", None,
                       NAMES) == ["subject:coin:BTC"]


def test_more_countries_without_the_ambiguous_names() -> None:
    assert "subject:country:BR" in subjects_of("headline", [], None, None, "Brazil cuts rates", NAMES)
    assert "subject:country:HK" in subjects_of("headline", [], None, None, "Hong Kong stocks slide", NAMES)
    assert not [s for s in subjects_of("headline", [], None, None, "Jordan and Georgia sign a deal", NAMES) if "country" in s]


def test_a_share_class_gives_way_to_its_common_share() -> None:
    from shared.utils.market_entities import name_index

    idx = name_index({"ORCL": ["oracle"], "ORCL-PD": ["oracle"], "MET-PF": ["metlife"], "MET": ["metlife"], "XYZ-PA": ["xyzco"]})
    assert idx["oracle"] == "ORCL" and idx["metlife"] == "MET" and idx["xyzco"] == "XYZ-PA"


def test_insider_dollars_under_a_million_are_not_zero() -> None:
    from shared.utils.insider_history import dollars

    assert dollars(17_637) == "$18K" and dollars(2_500_000) == "$2.5M"
