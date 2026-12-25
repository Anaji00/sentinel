"""House members' trade reports. The row layouts are the ones in filings 20026590 (2025), 20033921, 20035143 and 20035275 (2026), read on 25 Dec 2026."""
from __future__ import annotations

import asyncio
import io
import zipfile
from collections import Counter
from datetime import date
from typing import List
from unittest.mock import AsyncMock, MagicMock

import pytest

from shared.utils import collection_switches, house_ptr
from shared.utils import public_accountability as pa
from tests.collection_fakes import Resp, Session, load

HEADING = "ID Owner Asset Transaction\nType\nDate Notification\nDate\nAmount Cap.\nGains >\n$200?\n"
REPORT = (
    "Filing ID #20035143\nName: Hon. Example Member\nStatus: Member\nState/District: CA11\n" + HEADING +
    "SP Alphabet Inc. - Class A Common\nStock (GOOGL) [OP]\nP 01/14/2025 01/14/2025 $250,001 -\n$500,000\nF S: New\n"
    "D: Purchased 50 call options with a strike price of $150 and an\nexpiration date of 1/16/26.\n"
    "SP Apple Inc. - Common Stock (AAPL)\n[ST]\nS (partial) 12/31/2024 12/31/2024 $5,000,001 -\n$25,000,000\nF S: New\nD: Sold 31,600 shares.\n"
    "DC BJ's Wholesale Club Holdings, Inc.\nCommon Stock (BJ) [ST]\nS (partial) 01/28/2026 02/01/2026 $1,001 - $15,000\nF S: New\n"
    "Filing ID #20035143\n" + HEADING +
    "SP REOF XXV, LLC [AB]\nP 07/24/2026 07/24/2026 $1,000,001 -\n$5,000,000\nF S: New\n"
    "Berkshire Hathaway Inc. New (BRK.B) [ST]\nE 07/24/2026 07/28/2026 $1,001 - $15,000\nF S: New\nS O: Family Trust\n"
    "* For the complete list of asset type abbreviations, please visit the site.\n")


def test_every_row_of_a_report_is_read_with_its_kind() -> None:
    trades = house_ptr.parse_trades(REPORT)
    assert [(t.ticker, t.asset_type, t.side, t.amount) for t in trades] == [
        ("GOOGL", "OP", "buy", "$250,001 - $500,000"), ("AAPL", "ST", "sell", "$5,000,001 - $25,000,000"), ("BJ", "ST", "sell", "$1,001 - $15,000"),
        (None, "AB", "buy", "$1,000,001 - $5,000,000"), ("BRK.B", "ST", "exchange", "$1,001 - $15,000")]
    assert [t.asset for t in trades] == ["Alphabet Inc. - Class A Common Stock", "Apple Inc. - Common Stock",
                                         "BJ's Wholesale Club Holdings, Inc. Common Stock", "REOF XXV, LLC", "Berkshire Hathaway Inc. New"]


def test_a_row_without_a_ticker_never_takes_the_next_one() -> None:
    rows = pa.parse_house_ptr_pdf_text(REPORT, doc_id="house:2026:1", member="A B", state="CA", filed_date=date(2026, 8, 1))
    assert [(r["doc_id"], r["ticker"]) for r in rows] == [("house:2026:1:tx1", "GOOGL"), ("house:2026:1:tx2", "AAPL"), ("house:2026:1:tx3", "BJ"),
                                                         ("house:2026:1:tx5", "BRK.B")]
    assert "50 call options" in rows[0]["asset_description"] and rows[1]["asset_description"] == "Apple Inc. - Common Stock (AAPL)"
    assert rows[1]["traded_date"] == date(2024, 12, 31)


NOTE_ABOVE = ("SP Tesla Inc (TSLA) [ST]\nP 01/02/2026 01/03/2026 $1,001 -\n$15,000\nF S: New\nD: Bought as part of a wider\nmove out of (NVDA) and others\n"
              "Private Holdings Class A [ST]\nS 01/02/2026 01/03/2026 $1,001 - $15,000\nF S: New\n"
              "SP Apple Inc (AAPL)\n[ST]\nP 01/02/2026 01/03/2026 $1,001 - $15,000\nF S: Amended\n")


def test_a_ticker_in_the_note_above_is_not_the_next_trades() -> None:
    """25 Dec 2026: the private holding was stored as a sale of NVDA."""
    trades = house_ptr.parse_trades(NOTE_ABOVE)
    assert [(t.ticker, t.stray_ticker, t.status) for t in trades] == [("TSLA", False, "new"), (None, True, "new"), ("AAPL", False, "amended")]
    rows = pa.parse_house_ptr_pdf_text(NOTE_ABOVE, doc_id="d", member="A B", state="CA", filed_date=date(2026, 1, 5))
    assert [(r["doc_id"], r["ticker"], r["filing_status"]) for r in rows] == [("d:tx1", "TSLA", "new"), ("d:tx3", "AAPL", "amended")]


@pytest.mark.parametrize("words, kind", [
    ("Sold 10 call options with a strike price of $350 and an\nexpiration date of 3/19/2027.", "OP"),
    ("Bought 20 put options, expiring in March.", "OP"),
    ("Purchased 50 contracts at a\nstrike price of $350.", "OP"),
    ("Exercised 50 call options purchased 1/14/25 at a strike price of $150.", "ST"),
    ("Sold 31,600 shares.", "ST"),
    ("Sold shares to put money aside", "ST"),
])
def test_an_option_filed_under_the_shares_code_is_not_a_trade_in_the_share(words: str, kind: str) -> None:
    """25 Dec 2026: report 20037978 holds the same sale of MSFT twice, once in call options."""
    trade = "SP Microsoft Corporation (MSFT) [ST]\nS 11/02/2026 11/02/2026 $1,001 - $15,000\nF S: New\n"
    text = f"{trade}D: {words}\nPut Option Partners Fund (POPF) [EF]\nP 11/02/2026 11/02/2026 $1,001 - $15,000\nF S: New\n{trade}"
    assert [(t.ticker, t.asset_type) for t in house_ptr.parse_trades(text)] == [("MSFT", kind), ("POPF", "EF"), ("MSFT", "ST")]


def test_a_corrected_trade_is_stored_and_counted_once() -> None:
    sqlite3 = pytest.importorskip("sqlite3")
    db = sqlite3.connect(":memory:")
    db.execute("CREATE TABLE t (id, asset_type, filing_status)")
    db.executemany("INSERT INTO t VALUES (?,?,?)", [("senate", None, None), ("stored before", "ST", None), ("first", "ST", "new"), ("fix", "ST", "amended"),
                                                    ("option", "OP", "new")])
    assert [r[0] for r in db.execute(f"SELECT id FROM t WHERE {house_ptr.live_rows_sql()}")] == ["senate", "stored before", "first"]


def test_the_check_of_stored_rows_lists_what_the_report_does_not_hold() -> None:
    from scripts import house_trade_rows_check as check

    read = pa.parse_house_ptr_pdf_text(NOTE_ABOVE, doc_id="d", member="A B", state="CA", filed_date=date(2026, 1, 5))
    stored = [{**r, "traded_date": str(r["traded_date"])} for r in read]
    wrong = {**stored[0], "doc_id": "d:tx2", "ticker": "NVDA"}
    assert check.compare(stored, read) == ([], [])
    gone, differ = check.compare([wrong, {**stored[0], "side": "sell"}, stored[1]], read)
    assert [r["doc_id"] for r in gone] == ["d:tx2"] and differ == [{"doc_id": "d:tx1", "side": ["sell", "buy"]}]


def test_an_unreadable_report_stops_taking_a_place(monkeypatch: pytest.MonkeyPatch) -> None:
    """25 Dec 2026: such a report was downloaded on every pass for good, and as many as a pass may read would have blocked all the others."""
    civic = load("services/collector-civic/public_expansion.py", "civic_expansion_house_parked")
    year = civic.datetime.now(civic.timezone.utc).year
    entry = ("<Member><First>A</First><Last>B</Last><FilingType>P</FilingType><StateDst>CA11</StateDst><FilingDate>{}/{}</FilingDate><DocID>{}</DocID></Member>")
    blob = io.BytesIO()
    with zipfile.ZipFile(blob, "w") as z:
        z.writestr("FD.xml", "<F>" + entry.format("12/20", year, 1) + entry.format("12/20", year, 2) + entry.format("11/01", year, 3) + "</F>")
    asked: List[str] = []

    class Raw(Resp):
        def __init__(self, data: bytes):
            super().__init__()
            self._data = data

        async def read(self) -> bytes:
            return self._data

    def answer(url: str, _p: object) -> Resp:
        if url.endswith(".pdf"):
            asked.append(url.rsplit("/", 1)[1])
            return Resp(500) if asked[-1] == "2.pdf" else Raw(b"not a pdf" if asked[-1] == "1.pdf" else _pdf(ROW))
        return Raw(blob.getvalue()) if url == civic.HOUSE_FD_ZIP_URL.format(year=year) else Resp(404)

    monkeypatch.setattr(civic, "PTR_PDFS_PER_YEAR", 2)
    monkeypatch.setattr(civic, "label_committee_conflicts", AsyncMock(return_value=0))
    monkeypatch.setattr(civic.asyncio, "sleep", AsyncMock())
    for _ in range(civic.PTR_MAX_TRIES + 2):
        asyncio.run(civic.congress_trades_pass(MagicMock(execute_many=AsyncMock()), Session(answer)))
    assert Counter(asked) == {"1.pdf": civic.PTR_MAX_TRIES, "2.pdf": civic.PTR_MAX_TRIES, "3.pdf": 1}


def test_amounts_outside_the_usual_ranges_and_a_missing_code() -> None:
    trades = house_ptr.parse_trades("Acme (ACME) P 01/02/2026 01/03/2026 Over $50,000,000\nSP Acme (ACME) [ST]\nS 01/02/2026 01/03/2026 "
                                    "Spouse/DC Over $1,000,000\nJT Acme (ACME) [ST]\nS 01/02/2026 01/03/2026 $812.50\n")
    assert [t.amount for t in trades] == ["Over $50,000,000", "Spouse/DC Over $1,000,000", "$812.50"]
    assert trades[0].asset_type == house_ptr.UNKNOWN_TYPE       # never empty: an empty type means the row is not from a report


def _pdf(lines: List[str]) -> bytes:
    """A PDF as the Clerk's are made: text as glyph numbers of an embedded font with a map back to letters, in a compressed stream."""
    pypdf = pytest.importorskip("pypdf")        # in requirements-base.txt; a host that runs only the tests may not have it
    from pypdf.generic import ArrayObject, DecodedStreamObject, DictionaryObject, NameObject, NumberObject, TextStringObject

    def stream(data: str) -> DecodedStreamObject:
        out = DecodedStreamObject()
        out.set_data(data.encode())
        return out.flate_encode()

    chars = sorted(set("".join(lines)))
    glyph = {c: i + 3 for i, c in enumerate(chars)}
    cmap = ("/CIDInit /ProcSet findresource begin\nbegincmap\n1 begincodespacerange\n<0000> <FFFF>\nendcodespacerange\n"
            + "".join(f"1 beginbfchar\n<{g:04X}> <{ord(c):04X}>\nendbfchar\n" for c, g in glyph.items()) + "endcmap\nend\n")
    writer = pypdf.PdfWriter()
    page = writer.add_blank_page(612, 792)
    name = NameObject
    descendant = writer._add_object(DictionaryObject({
        name("/Type"): name("/Font"), name("/Subtype"): name("/CIDFontType2"), name("/BaseFont"): name("/ABCDEF+Body"), name("/DW"): NumberObject(500),
        name("/CIDSystemInfo"): DictionaryObject({name("/Registry"): TextStringObject("Adobe"), name("/Ordering"): TextStringObject("Identity"),
                                                  name("/Supplement"): NumberObject(0)})}))
    font = writer._add_object(DictionaryObject({
        name("/Type"): name("/Font"), name("/Subtype"): name("/Type0"), name("/BaseFont"): name("/ABCDEF+Body"), name("/Encoding"): name("/Identity-H"),
        name("/DescendantFonts"): ArrayObject([descendant]), name("/ToUnicode"): writer._add_object(stream(cmap))}))
    page[name("/Resources")] = DictionaryObject({name("/Font"): DictionaryObject({name("/F1"): font})})
    body = "BT /F1 9 Tf 12 TL 40 760 Td " + " ".join(f"<{''.join(f'{glyph[c]:04X}' for c in line)}> Tj T*" for line in lines) + " ET"
    page[name("/Contents")] = writer._add_object(stream(body))
    out = io.BytesIO()
    writer.write(out)
    return out.getvalue()


ROW = ["SP Apple Inc. - Common Stock (AAPL)", "[ST]", "P 12/01/2026 12/05/2026 $1,001 - $15,000", "F\x00\x00 S\x00: New"]


def test_the_text_of_a_real_kind_of_pdf_is_read_without_null_characters() -> None:
    text = house_ptr.pdf_text(_pdf(ROW))
    assert "\x00" not in text
    assert [(t.ticker, t.side) for t in house_ptr.parse_trades(text)] == [("AAPL", "buy")]


def test_a_file_too_large_is_refused_before_it_is_parsed(monkeypatch: pytest.MonkeyPatch) -> None:
    pytest.importorskip("pypdf")
    monkeypatch.setattr(house_ptr, "MAX_PDF_BYTES", 10)
    with pytest.raises(ValueError):
        house_ptr.pdf_text(b"x" * 11)


def test_the_collector_stores_the_trades_and_tells_a_scan_from_an_unread_layout(monkeypatch: pytest.MonkeyPatch) -> None:
    civic = load("services/collector-civic/public_expansion.py", "civic_expansion_house")
    member = ("<Member><First>A</First><Last>B</Last><FilingType>P</FilingType><StateDst>CA11</StateDst><FilingDate>12/16/2026</FilingDate>"
              "<DocID>{}</DocID></Member>")
    blob = io.BytesIO()
    with zipfile.ZipFile(blob, "w") as z:
        z.writestr("FD.xml", "<FinancialDisclosure>" + "".join(member.format(i) for i in (1, 2, 3)) + "</FinancialDisclosure>")
    files = {"1.pdf": _pdf(ROW), "2.pdf": _pdf([" "]), "3.pdf": _pdf(["Fund without a ticker"])}

    class Raw(Resp):
        def __init__(self, data: bytes):
            super().__init__()
            self._data = data

        async def read(self) -> bytes:
            return self._data

    drops: List[str] = []
    monkeypatch.setattr(civic, "_record_drop", lambda site, _why: drops.append(site.rsplit(".", 1)[1]))
    monkeypatch.setattr(civic, "label_committee_conflicts", AsyncMock(return_value=0))
    monkeypatch.setattr(civic.asyncio, "sleep", AsyncMock())
    db = MagicMock(execute_many=AsyncMock())
    session = Session(lambda url, _p: Raw(files[url.rsplit("/", 1)[1]]) if url.endswith(".pdf")
                      else Raw(blob.getvalue()) if url in (civic.HOUSE_FD_ZIP_URL.format(year=civic.datetime.now(civic.timezone.utc).year),) else Resp(404))
    asyncio.run(civic.congress_trades_pass(db, session))
    rows = [r for call in db.execute_many.await_args_list for r in call.args[1]]
    assert all(len(r) == 15 for r in rows)
    assert [(r[5], r[7], r[13], r[14]) for r in rows if ":tx" in r[0]] == [("AAPL", "buy", "ST", "new")]
    assert all(r[13] is None for r in rows if ":tx" not in r[0])
    assert sorted(d for d in drops if d.startswith("congress_ptr")) == ["congress_ptr_no_trades", "congress_ptr_scanned"]


def test_the_switch_is_on_unless_set_to_0_and_never_lets_an_option_count_as_the_stock(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(collection_switches.HOUSE_TRADES_LIVE, "0")
    assert house_ptr.live_rows_sql() == "asset_type IS NULL"
    for value in ("", "1"):
        monkeypatch.setenv(collection_switches.HOUSE_TRADES_LIVE, value)
        assert house_ptr.live_rows_sql() == "(asset_type IS NULL OR (asset_type IN ('ST', 'EF') AND coalesce(filing_status, 'new') = 'new'))"
    for name in set(collection_switches.ALL) - {collection_switches.HOUSE_TRADES_LIVE}:
        monkeypatch.delenv(name, raising=False)
        assert not collection_switches.on(name)


def test_every_reader_of_the_table_is_gated_or_only_shows_it() -> None:
    """A new reader has to choose, so that HOUSE_TRADES_LIVE=0 always takes the trades out of everything but the pages."""
    from pathlib import Path

    root = Path(__file__).resolve().parents[1]
    readers = {p.relative_to(root).as_posix(): p.read_text(encoding="utf-8") for d in ("services", "shared") for p in (root / d).rglob("*.py")}
    readers = {name: text for name, text in readers.items() if "FROM congress_trades" in text}
    shows_only = {"services/api_gateway/routes/public_data.py", "services/collector-civic/public_expansion.py"}       # the pages; the committee labels
    assert {name for name, text in readers.items() if "live_rows_sql()" not in text} == shows_only
