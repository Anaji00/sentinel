"""SEC enforcement feeds: parsing, candidate matching precision, second-field corroboration, and failures counted."""

import asyncio
import pathlib
import sys

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from shared.utils import entity_resolution as er  # noqa: E402
from shared.utils import quiet_failures as qf  # noqa: E402
from shared.utils import sec_enforcement as se  # noqa: E402

FEED = """<?xml version="1.0" encoding="utf-8"?>
<rss xmlns:dc="http://purl.org/dc/elements/1.1/" version="2.0"><channel><title>Litigation Releases</title>
<item><title>Freedom Holding Corp. and Timur Turlov</title>
<link>https://www.sec.gov/enforcement-litigation/litigation-releases/lr-26699
</link><pubDate>Fri, 04 Dec 2026 08:30:34 -0500</pubDate><dc:creator>LR-26699</dc:creator></item>
<item><title>GulfSlope Energy, Inc.</title><link>https://www.sec.gov/files/litigation/admin/2026/34-107057.pdf
</link><pubDate>Thu, 03 Dec 2026 17:21:49 -0500</pubDate><dc:creator>34-107057</dc:creator></item>
<item><title></title><link>https://x</link><pubDate>Thu, 03 Dec 2026 17:21:49 -0500</pubDate><dc:creator>BAD-1</dc:creator></item>
<item><title>No date</title><link>https://x</link><pubDate>not a date</pubDate><dc:creator>BAD-2</dc:creator></item>
</channel></rss>"""

# What a registry of listed issuers looks like (names as the SEC lists them, tickers as symbols).
ISSUERS = {
    "FRHC": "Freedom Holding Corp.", "RRD": "RR Donnelley & Sons Co", "MS": "Morgan Stanley", "HUSA": "Houston American Energy Corp",
    "GSPE": "GulfSlope Energy, Inc.", "APLE": "Apple Hospitality REIT, Inc.", "AAPL": "Apple Inc.", "F": "Ford Motor Co",
    "NDAQ": "Nasdaq, Inc.", "COIN": "Coinbase Global, Inc.", "SMCI": "Super Micro Computer, Inc.", "KO": "Coca-Cola Co",
    "TSLA": "Tesla, Inc.", "BA": "Boeing Co",
}


def resolver() -> er.CorporateGraphIndex:
    idx = er.CorporateGraphIndex(load_default_overrides=False)
    for ticker, name in ISSUERS.items():
        idx.register_entity(er.CanonicalEntityRecord(
            canonical_id=ticker, name=name, entity_type="Company", identifiers={"ticker": ticker},
            parent_ticker=ticker, source="sec_company_tickers"))
    return idx


# (feed title, ticker that is correct to credit, or None). Labelled by hand from SEC feed titles of Oct-Dec 2026 and from what
# a careless matcher would get wrong: people, subsidiaries, funds and shells that share a word with an issuer.
LABELLED = [
    ("Freedom Holding Corp. and Timur Turlov", "FRHC"),
    ("R.R. Donnelley & Sons Company", "RRD"),     # a known miss: normalize_name keeps "R.R." as two tokens, so no candidate (safe side)
    ("Houston American Energy Corp., John F. Terwilliger, Jr., Undiscovered Equities Inc., and Kevin T. McKnight", "HUSA"),
    ("GulfSlope Energy, Inc.", "GSPE"),
    ("Morgan Stanley", "MS"),
    ("Apple Hospitality REIT, Inc.", "APLE"),
    ("Tesla, Inc. and Elon Musk", "TSLA"),
    ("Coinbase Global, Inc.", "COIN"),
    ("Boeing Company", "BA"),
    ("Super Micro Computer, Inc.", "SMCI"),
    ("Morgan Stanley Capital Services LLC, Morgan Stanley & Co. International PLC, and Morgan Stanley Europe SE", None),
    ("The Nasdaq Stock Market LLC", None),
    ("Nathan Fuller", None),
    ("Ronald Cordas; Christophe Dong; Dev Durai; and Samy Khouadja", None),
    ("Alexander Mashinsky", None),
    ("Shravan Parsi and American Ventures, LLC", None),
    ("Albert Vagnozzi, Alec Vagnozzi, and Michael Tierney", None),
    ("Visium Asset Management, LP", None),
    ("Michael P. Hanlon and J. Streicher Financial, LLC", None),
    ("TJGC Group Limited", None),
    ("Happy City Holdings Limited", None),
    ("TechCreate Group Ltd.", None),
    ("JM Group Limited", None),
    ("Magnitude International Ltd", None),
    ("MaxsMaking Inc.", None),
    ("Apple Fund Management LLC", None),
    ("Ford Motor Credit Company LLC", None),
    ("Coca-Cola Bottling Consolidated Group", None),
    ("Tesla Cars of Boca Raton Inc.", None),
    ("Boeing Employees Credit Union", None),
    ("Mark Ford and Ford Wealth Partners", None),
    ("Super Micro Capital Partners", None),
    ("Nasdaq Private Market", None),
    ("Jones Day", None),
    ("Alpha Coinbase Trading Corp", None),
    ("Freedom Capital Group Inc.", None),
]


def test_feed_items_are_parsed_and_bad_ones_counted() -> None:
    items, rejected = se.parse_feed(FEED, "litigation_release")
    assert rejected == 2
    assert [(i.doc_id, i.parties[0]) for i in items] == [("LR-26699", "Freedom Holding Corp"), ("34-107057", "GulfSlope Energy")]
    assert items[0].published.isoformat() == "2026-12-04T13:30:34+00:00"
    assert items[1].title == "GulfSlope Energy, Inc."


def test_a_raw_ampersand_in_a_title_is_survived() -> None:
    items, rejected = se.parse_feed("<rss><channel><item><title>A & B Corp</title><link>l</link><pubDate>Fri, 04 Dec 2026 08:30:34 -0500</pubDate>"
                                    "<dc:creator xmlns:dc='http://purl.org/dc/elements/1.1/'>34-1</dc:creator></item></channel></rss>", "administrative_proceeding")
    assert [i.title for i in items] == ["A & B Corp"] and rejected == 0


def test_a_feed_that_is_not_xml_raises() -> None:
    with pytest.raises(ValueError):
        se.parse_feed("<html>Access denied", "trading_suspension")


def test_titles_split_into_respondents_without_legal_suffix_fragments() -> None:
    assert se.split_parties("Visium Asset Management, LP") == ["Visium Asset Management"]
    assert se.split_parties("Mark Ford and Ford Wealth Partners") == ["Mark Ford", "Ford Wealth Partners"]
    assert se.split_parties("") == []


def test_matching_precision_on_the_labelled_titles() -> None:
    idx = resolver()
    assert len(LABELLED) >= 30
    credited = correct = positives = 0
    wrong = []
    for title, expected in LABELLED:
        got = se.candidate(se.split_parties(title), idx)
        positives += expected is not None
        if got:
            credited += 1
            if got.ticker == expected:
                correct += 1
            else:
                wrong.append((title, got.ticker, expected))
    precision = correct / credited
    assert precision >= 0.9, wrong
    assert correct / positives >= 0.8       # and it still finds most of the real ones
    assert not wrong


def test_the_feed_title_alone_never_credits() -> None:
    cand = se.candidate(["Freedom Holding Corp"], resolver())
    assert cand is not None and cand.corroboration is None
    assert se.credit(cand, None).corroboration is None
    assert se.credit(cand, "").corroboration is None


@pytest.mark.parametrize("text,expected", [
    ("The SEC charged Freedom Holding Corp., a U.S. public company, and its CEO with fraud.", "issuer_language"),
    ("Freedom Holding Corp. (Nasdaq: FRHC) said it would contest the complaint.", "ticker_with_exchange"),
    ("Freedom Holding Corp. is a Nevada corporation with offices in Almaty.", None),
    ("A public company paid Freedom Holding Corp. a fee.", None),            # issuer words sit before the name, not after it
    ("Freedom Holding Corp. (NYSE: ABCD) was named.", None),                  # a different ticker is not agreement
    ("The defendants misled investors in a private offering.", None),
])
def test_second_field_must_agree(text: str, expected) -> None:
    cand = se.candidate(["Freedom Holding Corp"], resolver())
    assert se.credit(cand, text).corroboration == expected


def test_release_page_text_is_taken_from_main() -> None:
    page = "<nav>menu</nav><main><h1>Litigation Release</h1><p>Freedom&nbsp;Holding Corp., a public company</p></main><footer>x</footer>"
    assert se.page_text(page) == "Litigation Release Freedom Holding Corp., a public company"


class _Db:
    def __init__(self) -> None:
        self.rows: list = []

    async def query(self, sql: str, *params):
        return []

    async def execute_many(self, sql: str, rows) -> None:
        self.rows.extend(rows)


class _Resp:
    def __init__(self, status: int, body: str) -> None:
        self.status, self.body = status, body

    async def __aenter__(self):
        return self

    async def __aexit__(self, *a) -> None:
        return None

    def raise_for_status(self) -> None:
        import aiohttp
        if self.status >= 400:
            raise aiohttp.ClientError(f"HTTP {self.status}")

    async def text(self) -> str:
        return self.body


class _Session:
    def __init__(self, feeds: dict, page: str = "", page_status: int = 200) -> None:
        self.feeds, self.page, self.page_status = feeds, page, page_status

    def get(self, url: str, **kw) -> _Resp:
        if url in self.feeds:
            return self.feeds[url]
        return _Resp(self.page_status, self.page)


def _shell():
    sys.path.insert(0, str(ROOT / "services" / "collector-civic"))
    import regulatory_feeds
    return regulatory_feeds


def _run(session: _Session, monkeypatch):
    shell = _shell()
    monkeypatch.setenv("SEC_USER_AGENT", "test agent test@example.com")

    async def no_wait() -> None:
        return None
    monkeypatch.setattr(shell, "sec_slot", no_wait)
    db = _Db()
    result = asyncio.run(shell.sec_enforcement_pass(db, session, resolver=resolver()))
    return result, db


def test_a_credited_release_is_stored_with_its_reason(monkeypatch) -> None:
    def feed(title: str, doc_id: str, link: str) -> str:
        return ('<rss xmlns:dc="http://purl.org/dc/elements/1.1/"><channel><item><title>' + title + "</title><link>" + link
                + "</link><pubDate>Fri, 04 Dec 2026 08:30:34 -0500</pubDate><dc:creator>" + doc_id + "</dc:creator></item></channel></rss>")

    feeds = {se.FEEDS["litigation_release"]: _Resp(200, feed("Freedom Holding Corp. and Timur Turlov", "LR-26699", "https://www.sec.gov/lr-26699")),
             se.FEEDS["administrative_proceeding"]: _Resp(200, feed("GulfSlope Energy, Inc.", "34-107060", "https://www.sec.gov/files/34-107060.pdf")),
             se.FEEDS["trading_suspension"]: _Resp(200, "<rss><channel></channel></rss>")}
    page = "<main>Freedom Holding Corp., a U.S. public company, is charged.</main>"
    (stored, uncredited), db = _run(_Session(feeds, page), monkeypatch)
    by_id = {r[0]: r for r in db.rows}
    assert by_id["LR-26699"][6:] == ("FRHC", "FRHC", "issuer_language", True)
    assert by_id["34-107060"][6:] == ("GSPE", None, None, False)       # a PDF: candidate only
    assert (stored, uncredited) == (2, 1)


def test_failures_are_counted_not_silent(monkeypatch) -> None:
    qf.reset()
    feeds = {se.FEEDS["litigation_release"]: _Resp(200, FEED),
             se.FEEDS["administrative_proceeding"]: _Resp(503, ""),
             se.FEEDS["trading_suspension"]: _Resp(200, "<html>blocked")}
    (stored, _), db = _run(_Session(feeds, page_status=500), monkeypatch)
    snap = qf.snapshot()
    assert any("sec_enforcement.administrative_proceeding" in k for k in snap)
    assert any("sec_enforcement.trading_suspension" in k for k in snap)
    assert any("sec_enforcement.page" in k for k in snap)               # the release page failed: counted, row kept uncredited
    assert "collector.civic.sec_enforcement" in snap                    # the two items that failed validation were counted
    assert {r[0]: r[7] for r in db.rows}["LR-26699"] is None and stored == 2
    qf.reset()
