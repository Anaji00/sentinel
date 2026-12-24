"""The generated company-name table (24 Dec 2026), off behind NEWS_COMPANY_TABLE, and the script that decides whether it may be switched on."""
import asyncio
import json
from datetime import datetime, timezone

import pytest

from scripts import company_label_sample as sample
from shared.utils.company_table import build, companies_in

ALIASES = {
    "HONEYWELL INTERNATIONAL INC": "HON", "SCHWAB CHARLES CORP": "SCHW", "PRICE T ROWE GROUP INC": "TROW", "HUNT J B TRANSPORT SERVICES INC": "JBHT",
    "GENERAL ELECTRIC CO": "GE", "GE VERNOVA INC.": "GEV", "VERTEX PHARMACEUTICALS INC / MA": "VRTX", "VERTEX, INC.": "VERX",
    "CAPITAL ONE FINANCIAL CORP": "COF", "CAPITAL SOUTHWEST CORP": "CSWC", "LAS VEGAS SANDS CORP": "LVS", "CHINA FUND, INC.": "CHN", "CHINA": "CHN",
    "NEW GOLD INC. /FI": "NGD", "DOW INC.": "DOW", "DOMINOS PIZZA INC": "DPZ", "ESTEE LAUDER COMPANIES INC": "EL", "NORTHERN TRUST CORP": "NTRS",
    "NOVA LTD.": "NVMI", "NVIDIA CORP": "NVDA", "NAKAMOTO INC.": "NAKA", "BERKSHIRE HATHAWAY INC": "BRK-B", "AT&T INC.": "T", "NEWS CORP": "NWSA",
    "BOEING CO": "BA", "BOEING CO PREFERRED": "BA-PA", "TINY WIDGETS INTERNATIONAL INC": "TWI", "EBAY INC": "EBAY", "MORGAN STANLEY": "MS",
}
LARGE = {"HON", "SCHW", "TROW", "JBHT", "GE", "GEV", "VRTX", "COF", "LVS", "DOW", "DPZ", "EL", "NTRS", "NVDA", "BRK-B", "T", "BA", "EBAY", "MS", "NWSA"}
TABLE = build(ALIASES, LARGE)


def named(headline, table=TABLE):
    return [t for t, _ in companies_in(headline, table)]


@pytest.mark.parametrize("headline, tickers", [
    ("Honeywell beats estimates", ["HON"]),
    ("Charles Schwab adds accounts", ["SCHW"]),
    ("T. Rowe Price sees outflows", ["TROW"]),
    ("J.B. Hunt misses on freight", ["JBHT"]),
    ("GE Vernova raises outlook", ["GEV"]),
    ("GE Aerospace wins engine order", ["GE"]),
    ("Vertex wins FDA approval", ["VRTX"]),
    ("Capital One closes its deal", ["COF"]),
    ("Las Vegas Sands posts record quarter", ["LVS"]),
    ("Domino's opens 100 stores", ["DPZ"]),
    ("Estée Lauder cuts jobs", ["EL"]),
    ("Northern Trust fined by regulator", ["NTRS"]),
    ("eBay to buy resale site", ["EBAY"]),
    ("AT&T raises its dividend", ["T"]),
    ("Boeing's 737 output slows", ["BA"]),
    ("Buffett's Berkshire Hathaway sells shares", ["BRK.B"]),
    ("Nvidia and Boeing sign a deal", ["NVDA", "BA"]),
    ("Chipmaker (NASDAQ: NVDA) slides", ["NVDA"]),
    ("Tiny Widgets International wins contract", ["TWI"]),
])
def test_a_company_is_found_as_a_headline_writes_it(headline, tickers) -> None:
    assert named(headline) == tickers


@pytest.mark.parametrize("headline", [
    "China warns Taiwan over arms sales", "Gold hits record as dollar slips", "Las Vegas hotels fill up for the race", "Dow falls 300 points",
    "Nova Scotia fishermen protest quota", "Mystery inventor Satoshi Nakamoto may be revealed at last by film", "General strike halts Paris",
    "Capital controls return to Nigeria", "Tiny homes sell out", "nvidia-like margins are rare", "Morgan Stanley downgrades a rival",
    "Late news from the coast", "",
])
def test_a_place_a_word_or_a_person_is_no_company(headline) -> None:
    assert named(headline) == []


def test_with_no_size_known_only_registered_names_match() -> None:
    table = build(ALIASES, set())
    assert named("Honeywell beats estimates", table) == [] and named("Honeywell International beats estimates", table) == ["HON"]


# ── Wiring: off by default, and used whole when on ──

class _Raw:
    def __init__(self, aliases):
        self.aliases = aliases

    async def hgetall(self, key):
        return self.aliases if "alias" in key else {}


class _Redis:
    def __init__(self, aliases):
        self.raw = _Raw(aliases)


def _fresh(monkeypatch, on):
    from services.enrichment import company_table_cache as cache
    monkeypatch.setattr(cache, "ENABLED", on)
    monkeypatch.setattr(cache, "_held", (float("-inf"), None))
    monkeypatch.setattr(cache, "_reading", asyncio.Lock())
    return cache


def test_the_switch_is_off_by_default_and_missing_names_leave_the_older_readers(monkeypatch) -> None:
    cache = _fresh(monkeypatch, False)
    assert asyncio.run(cache.company_table(_Redis(ALIASES))) is None
    cache = _fresh(monkeypatch, True)
    assert asyncio.run(cache.company_table(_Redis({}))) is None
    cache = _fresh(monkeypatch, True)
    assert "NVIDIA" in asyncio.run(cache.company_table(_Redis(ALIASES))).names


@pytest.mark.parametrize("on, primary", [(True, "GEV"), (False, "GE")])
def test_the_enricher_reads_the_table_only_when_switched_on(monkeypatch, on, primary) -> None:
    from services.enrichment.enrichers import news
    from shared.models import RawEvent

    class Scorer:
        async def score_news(self, *_a, **_k):
            return 0.6, []

        def get_hawkes_intensity(self, _domain):
            return 1.0

        def record_hawkes_event(self, _domain):
            pass

    async def table(_redis):
        return TABLE if on else None

    monkeypatch.setattr(news, "nlp", None)
    monkeypatch.setattr(news, "company_table", table)
    raw = RawEvent(source="reuters", occurred_at=datetime.now(timezone.utc), raw_payload={"title": "GE Vernova raises outlook on turbines"})
    e = asyncio.run(news.NewsEnricher(Scorer(), None, None).enrich(raw))
    assert e.primary_entity.id == primary
    if on:
        assert "GE" not in e.named_entities and "GE" not in e.tags and "exposes:GEV" in e.tags


# ── The 300-headline test ──

def test_todays_answer_is_the_stored_subject_and_its_stock_tags() -> None:
    row = {"pid": "NVDA", "kind": "company", "tags": ["subject:stock:GOOG", "subject:country:US", "chips"]}
    assert sample.todays_answer(row) == {"NVDA", "GOOGL"}
    assert sample.todays_answer({"pid": "Taiwan", "kind": "country", "tags": None}) == set()


def test_the_gate_needs_both_marks() -> None:
    labels = {str(i): {"NVDA"} for i in range(100)}
    new = sample.score({str(i): {"NVDA"} for i in range(96)} | {str(i): {"AMD"} for i in range(96, 100)}, labels)
    old = sample.score({str(i): {"NVDA"} for i in range(80)}, labels)
    assert new["precision"] == 0.96 and new["recall"] == 0.96 and 0.89 < new["precision_at_least"] < 0.96
    assert sample.passes(old, new) and not sample.passes(new, old)
    assert not sample.passes(old, {**new, "precision": 0.94}) and not sample.passes(old, sample.score({}, labels))


def test_the_sheet_shows_no_answer_and_a_blank_is_not_none(tmp_path) -> None:
    out, sheet = tmp_path / "sample.txt", tmp_path / "labels.csv"
    rows = [{"event_id": "a", "source": "x", "headline": "Nvidia, up", "today": [], "table": ["NVDA"]},
            {"event_id": "b", "source": "x", "headline": "Rain", "today": ["RAIN"], "table": []}]
    out.write_bytes("\n".join("ROW " + json.dumps(r) for r in rows).encode("utf-16"))        # as PowerShell redirects
    assert sample.read_rows(str(out)) == rows
    sample.write_sheet(rows, str(sheet))
    assert "NVDA" not in sheet.read_text(encoding="utf-8-sig")
    with pytest.raises(SystemExit):
        sample.write_sheet(rows, str(sheet))
    sheet.write_text('event_id,headline,tickers\na,"Nvidia, up",nvda\nb,Rain,\n', encoding="utf-8")
    assert sample.read_labels(str(sheet)) == ({"a": {"NVDA"}}, 1)
    sheet.write_text('event_id,headline,tickers\na,"Nvidia, up",nvda\nb,Rain,-\n', encoding="utf-8")
    labels, blank = sample.read_labels(str(sheet))
    assert labels == {"a": {"NVDA"}, "b": set()} and blank == 0 and sample.report(rows, labels, blank)
