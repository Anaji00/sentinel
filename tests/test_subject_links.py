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
    assert 0 < src.index("subjects_of(") < src.index("write_events_batch(batch_to_write)")


def test_a_word_that_is_also_a_ticker_or_a_coin_is_not_one() -> None:
    assert subjects_of("headline", [], "TRUMP", "unknown", "Trump meets leaders", NAMES) == []
    assert subjects_of("headline", [], "AEMRF", "company", None, NAMES) == []
