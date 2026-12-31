"""ORDINARY_NAMES_NEED_CONTEXT: "frontline" in war news is not the tanker owner Frontline (log check, 31 Dec 2026)."""
import sys
from datetime import datetime, timezone
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from shared.utils import discovery as dc                                  # noqa: E402
from shared.utils import theme_story as ts                                # noqa: E402
from shared.utils.ordinary_names import is_only_a_word                    # noqa: E402
from shared.utils.subject_links import subjects_of                        # noqa: E402
from shared.utils.switches import ORDINARY_NAMES_NEED_CONTEXT as SWITCH   # noqa: E402

ADVERT = "Frontline Report delivers fast, verified war and geopolitics updates.📊 Join now for real-time conflict intel"
VILLAGE = "How a ground robot helps Ukraine evacuate civilians from frontline village"
COMPANY = ["Frontline sees strongest quarter in two decades as Hormuz crisis reshapes tanker trade", "Record profits for Frontline as tanker fundamentals "
           "take a back seat", "Frontline PLC names new chief", "Frontline’s shares fall 4%", "Frontline (FRO) falls"]
NAMES = {"frontline": "FRO", "boeing": "BA"}
READ = {"FRO": ("frontline",), "BA": ("boeing",)}


def _tagged(text):
    return "subject:stock:FRO" in subjects_of("social_signal", [], None, None, text, NAMES)


def _quoted(text):
    line = ts.Headline("1", text, "telegram", datetime(2026, 12, 27, tzinfo=timezone.utc))
    return dc.mentions([line], dc.speaks_of(READ, {}, ["FRO"]))["FRO"] == [line]


def test_war_news_and_an_advert_name_the_stock_today_and_not_with_the_switch(monkeypatch):
    monkeypatch.delenv(SWITCH, raising=False)
    assert _tagged(ADVERT) and _quoted(ADVERT) and _quoted(VILLAGE), "the fault as it was seen"
    monkeypatch.setenv(SWITCH, "1")
    assert not (_tagged(ADVERT) or _quoted(ADVERT) or _quoted(VILLAGE))
    assert is_only_a_word("FRO", "Russia urges its citizens in Cuba to stock up on food and water. 🟥 Frontline report")


@pytest.mark.parametrize("text", COMPANY)
def test_news_about_the_company_still_counts(monkeypatch, text):
    monkeypatch.setenv(SWITCH, "1")
    assert _tagged(text) and _quoted(text)


def test_no_other_company_is_touched(monkeypatch):
    monkeypatch.setenv(SWITCH, "1")
    assert not is_only_a_word("BA", ADVERT) and not is_only_a_word("FRO", None) and not is_only_a_word("FRO", "Tanker rates rise")
    assert "subject:stock:BA" in subjects_of("headline", [], None, None, "Boeing machinists reach a deal", NAMES)


def test_the_switch_is_documented():
    assert f"\n{SWITCH}=\n" in (ROOT / ".env.example").read_text(encoding="utf-8")


def test_the_news_enricher_does_not_expose_the_stock_to_it(monkeypatch):
    """The third reader: a name the name finder calls an organisation, looked up among listed companies."""
    import asyncio

    from services.enrichment.enrichers import news
    from shared.models import RawEvent

    class Scorer:
        async def score_news(self, *_a, **_k):
            return 0.6, []

        def record_hawkes_event(self, *_a):
            return None

    async def found(_names, _redis):
        return ["FRO"]

    monkeypatch.setattr(news, "quoted_company_tickers", found)
    raw = RawEvent(source="telegram", occurred_at=datetime.now(timezone.utc), raw_payload={"title": ADVERT, "summary": ADVERT, "source_type": "primary_social"})

    def tags():
        return asyncio.run(news.NewsEnricher(Scorer(), None, None).enrich(raw)).tags

    monkeypatch.delenv(SWITCH, raising=False)
    assert "exposes:FRO" in tags()
    monkeypatch.setenv(SWITCH, "1")
    assert "exposes:FRO" not in tags() and "named_company" not in tags()


@pytest.mark.parametrize("ticker,text,company", [
    ("NDAQ", "Nasdaq falls 2% as chip stocks slide", False),
    ("NDAQ", "Gamehaus receives Nasdaq notice on minimum bid price", False),
    ("NDAQ", "Hub Group (NASDAQ: HUBG) to report results", False),
    ("NDAQ", "Nasdaq stock futures rise ahead of jobless claims", False),
    ("NDAQ", "Nasdaq reports record quarterly revenue", True),
    ("NDAQ", "Nasdaq to acquire risk software firm", True),
    ("NDAQ", "Exchange operator NDAQ raises dividend", True),
    ("V", "US to tighten student visa rules", False),
    ("V", "H-1B visa fee raised to $100,000", False),
    ("V", "Visa and Mastercard settle swipe fee case", True),
    ("V", "Visa shares fall after antitrust suit", True),
    ("V", "Visa to acquire payments firm", True),
])
def test_the_index_and_a_travel_visa_are_not_the_companies(monkeypatch, ticker, text, company):
    from shared.utils.switches import INDEX_AND_VISA_NEED_CONTEXT

    monkeypatch.setenv(SWITCH, "1")
    monkeypatch.delenv(INDEX_AND_VISA_NEED_CONTEXT, raising=False)
    assert not is_only_a_word(ticker, text), "the switch for Frontline does not turn this on"
    monkeypatch.setenv(INDEX_AND_VISA_NEED_CONTEXT, "1")
    assert is_only_a_word(ticker, text) is not company
