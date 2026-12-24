"""15 Dec 2026: dark vessels and Alpaca news were written outside the enrichment loop and carried no subject tags."""
from types import SimpleNamespace

from shared.utils.insider_history import dollars
from shared.utils.market_entities import COUNTRIES, entities_in, name_index
from shared.utils.subject_links import subjects_of
from shared.utils.subject_tagging import tag_event, with_subjects


def _event(event_type: str, tags: list, region: str, pid: str = "1", ptype: str = "vessel") -> SimpleNamespace:
    return SimpleNamespace(type=event_type, tags=list(tags), region=region, headline=None,
                           primary_entity=SimpleNamespace(id=pid, type=ptype))


def test_a_dark_vessel_gets_its_zone_and_its_commodity_subject() -> None:
    e = _event("vessel_dark", ["dark_vessel", "exposes:BZ=F"], "Strait of Hormuz")
    tag_event(e, {})
    assert "subject:commodity:BZ=F" in e.tags
    assert any(t.startswith("zone:") for t in e.tags)


def test_tagging_twice_adds_nothing() -> None:
    e = _event("vessel_dark", ["exposes:CL=F"], "Strait of Hormuz")
    tag_event(e, {})
    once = list(e.tags)
    tag_event(e, {})
    assert e.tags == once


def test_alpaca_news_rows_get_a_stock_subject() -> None:
    got = with_subjects("headline", ["stock_news", "tone_positive", "exposes:POWB"], {})
    assert "subject:stock:POWB" in got and got[:3] == ["stock_news", "tone_positive", "exposes:POWB"]


def test_range_bets_are_about_the_index_or_the_coin() -> None:
    assert subjects_of("prediction_market_trade", [], "KXINXY-26DEC31H1600-B7100", "unknown", None, {}) == ["subject:market:SPY"]
    assert subjects_of("prediction_market_trade", [], "KXNASDAQ100Y-26DEC31H1600-T19000", "unknown", None, {}) == ["subject:market:QQQ"]
    assert subjects_of("prediction_market_trade", [], "will-the-price-of-bitcoin-be-between-44000-46000-on-december-15-2026",
                       "unknown", None, {}) == ["subject:coin:BTC"]


def test_the_country_table_has_the_new_names_and_not_the_ambiguous_ones() -> None:
    assert len(COUNTRIES) >= 60
    assert {"Hong Kong", "Australia", "Iraq", "Brazil", "Indonesia", "Colombia", "Gaza"} <= set(COUNTRIES)
    assert not {"Georgia", "Jordan", "Guinea", "Chad", "Niger", "Congo"} & set(COUNTRIES)
    assert "subject:country:AU" in subjects_of("headline", [], "x", "media_source", "Australia raises rates", {})


def test_a_preferred_share_name_maps_to_the_common_ticker() -> None:
    index = name_index({"ORCL": ("oracle",), "ORCL-PD": ("oracle",), "MET-PF": ("metlife",), "MET": ("metlife",)})
    assert index["oracle"] == "ORCL" and index["metlife"] == "MET"
    assert entities_in("Will Oracle beat earnings?", "oracle-q", index) == ["ORCL"]


def test_insider_dollars_show_thousands_under_a_million() -> None:
    assert dollars(17_637) == "$18K" and dollars(49_973) == "$50K" and dollars(1_250_000) == "$1.2M"


def test_a_country_a_metal_or_an_everyday_word_is_no_company() -> None:
    """24 Dec 2026: with FUND cut from the alias table, "China" was the China Fund (CHN), "gold" New Gold and "nova" Nova Ltd."""
    from shared.utils.discovery import company_names
    aliases = {"CHINA FUND INC": "CHN", "CHINA": "CHN", "TAIWAN FUND INC": "TWN", "TAIWAN": "TWN", "KOREA FUND INC": "KF", "KOREA": "KF",
               "NEW GOLD INC": "NGD", "GREENLAND TECHNOLOGIES HOLDING CORP": "GTEC", "GREENLAND TECHNOLOGIES": "GTEC", "NOVA LTD": "NVMI",
               "SPIRIT AIRLINES INC": "SAVEQ", "SPIRIT AIRLINES": "SAVEQ", "APPLE INC": "AAPL", "VORNADO REALTY TRUST": "VNO"}
    names = company_names(aliases, set(aliases.values()))
    index = name_index(names)
    for text in ("China warns Taiwan over arms sales", "Korea chip exports hit record", "Gold hits record as dollar slips",
                 "Greenland rejects sale talk", "Nova Scotia fishermen protest quota", "Spirit of the season lifts retail sales"):
        assert not {"CHN", "TWN", "KF", "NGD", "GTEC", "NVMI", "SAVEQ"} & set(entities_in(text, "", index)), text
    # The names that do identify them still do.
    assert index["china fund"] == "CHN" and index["spirit airlines"] == "SAVEQ" and index["apple"] == "AAPL"
    assert index["vornado realty trust"] == "VNO"
    # A mover's own page keeps its one-word name: there the stock is already known (theme watch, alert context).
    assert "nova" in names["NVMI"]


def test_a_company_the_name_finder_calls_a_place_is_refiled() -> None:
    from shared.utils.subject_tagging import stock_from_tags
    names = {"cisco": "CSCO", "las vegas sands": "LVS"}
    assert stock_from_tags("Cisco", "country", "reuters", ["subject:stock:CSCO"], names) == "CSCO"
    assert stock_from_tags("Las Vegas Sands", "country", "reuters", ["subject:stock:LVS"], names) == "LVS"
    # A real place stays the subject, whichever stock the story also names.
    assert stock_from_tags("Taiwan", "country", "reuters", ["subject:stock:TSM"], names) is None
    assert stock_from_tags("Texas", "country", "reuters", ["subject:stock:CSCO"], names) is None
    assert stock_from_tags("Cisco", "country", "reuters", ["subject:stock:CSCO", "subject:stock:LVS"], names) is None
