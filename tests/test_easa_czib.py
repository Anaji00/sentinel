"""EASA conflict-zone bulletins: parsing, joining the feed to the JSON download, zone tags, and failures counted."""

import asyncio
import json
import pathlib
import sys
from datetime import date

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from shared.utils import conflict_zones as cz  # noqa: E402
from shared.utils import easa_czib as ez  # noqa: E402
from shared.utils import quiet_failures as qf  # noqa: E402

FEED = """<?xml version="1.0" encoding="utf-8"?>
<rss xmlns:dc="http://purl.org/dc/elements/1.1/" version="2.0"><channel><title>Conflict Zones Advisories</title>
<item><title>Airspace of the Persian Gulf and Gulf of Oman</title>
<link>https://www.easa.europa.eu/domains/air-operations/czibs/czib-2026-07r4</link>
<pubDate>Tue, 14 Jul 2026 00:00:00 +0300</pubDate><guid isPermaLink="false">143899 on Tue, 14 Jul 2026 00:00:00 +0300</guid></item>
<item><title>Airspace of Iran</title><link>https://www.easa.europa.eu/domains/air-operations/czibs/czib-2026-04-r3</link>
<pubDate>Wed, 08 Jul 2026 00:00:00 +0300</pubDate><guid isPermaLink="false">143861 on Wed, 08 Jul 2026 00:00:00 +0300</guid></item>
<item><title>Airspace of Iran</title><link>https://www.easa.europa.eu/domains/air-operations/czibs/2025-03</link>
<pubDate>Mon, 07 Jul 2025 00:00:00 +0300</pubDate><guid isPermaLink="false">142201 on Mon, 07 Jul 2025 00:00:00 +0300</guid></item>
<item><title>Airspace of Jordan</title><link>https://x/czib-2026-08-r4</link><pubDate>garbled</pubDate><guid>143944 on x</guid></item>
<item><title></title><link>https://x/y</link><pubDate>Wed, 08 Jul 2026 00:00:00 +0300</pubDate><guid>1 on x</guid></item>
</channel></rss>"""

EXPORT = json.dumps({"conflict_zones": [
    {"Nid": "143861", "issued_date": "2026-07-08T00:00:00+0300", "valid_until_date": "31/01/2027", "name": "Airspace of Iran",
     "status": "Active", "country": "Iran"},
    {"Nid": "143899", "issued_date": "2026-07-14T00:00:00+0300", "valid_until_date": "", "name": "Airspace of the Persian Gulf and Gulf of Oman",
     "status": "Active", "country": ""},
    {"Nid": "20599", "issued_date": "2017-03-31T00:00:00+0300", "valid_until_date": "30/04/2027", "name": "Airspace of Syria",
     "status": "Active", "country": "Syria"},
    {"Nid": "", "name": "No id"},
    {"Nid": "9", "name": "Bad date", "issued_date": "31/31/2026", "valid_until_date": "99/99/9999"},
]})


def test_bulletin_ids_and_revisions_come_from_the_address() -> None:
    assert ez.bulletin_id("https://e/czibs/czib-2026-04-r3") == ("2026-04", 3)
    assert ez.bulletin_id("https://e/czibs/czib-2026-07r4") == ("2026-07", 4)
    assert ez.bulletin_id("https://e/czibs/2026-03-r14") == ("2026-03", 14)
    assert ez.bulletin_id("https://e/czibs/2025-03/") == ("2025-03", 0)
    assert ez.bulletin_id("https://e/czibs/about") == (None, 0)


def test_feed_is_parsed_and_bad_items_counted() -> None:
    items, rejected = ez.parse_feed(FEED)
    assert rejected == 2
    assert [(i.nid, i.czib_id, i.revision) for i in items] == [("143899", "2026-07", 4), ("143861", "2026-04", 3), ("142201", "2025-03", 0)]
    assert items[1].published.isoformat() == "2026-07-07T21:00:00+00:00"


def test_export_dates_are_read_day_first_and_bad_rows_counted() -> None:
    records, rejected = ez.parse_export(EXPORT)
    assert rejected == 2
    iran = next(r for r in records if r.nid == "143861")
    assert (iran.issued, iran.valid_until, iran.country, iran.status) == (date(2026, 7, 8), date(2027, 1, 31), "Iran", "Active")
    assert next(r for r in records if r.nid == "143899").valid_until is None


@pytest.mark.parametrize("text", ["<html>", "{}", '{"conflict_zones": 5}x', ""])
def test_unexpected_payloads_raise(text: str) -> None:
    with pytest.raises(ValueError):
        ez.parse_export(text)
    with pytest.raises(ValueError):
        ez.parse_feed(text)


def test_merge_joins_on_node_id_and_tags_zones() -> None:
    items, _ = ez.parse_feed(FEED)
    records, _ = ez.parse_export(EXPORT)
    rows = {c.nid: c for c in ez.merge(items, records)}
    assert set(rows) == {"143899", "143861", "142201", "20599"}
    iran = rows["143861"]
    assert (iran.czib_id, iran.revision, iran.valid_until, iran.zone_ids) == ("2026-04", 3, date(2027, 1, 31), ["gulf_hormuz"])
    assert rows["143899"].zone_ids == ["gulf_hormuz"]              # "Persian Gulf" and "Gulf of Oman" are that zone's keywords
    assert rows["20599"].czib_id is None and rows["20599"].link is None and rows["20599"].zone_ids == ["israel_levant"]
    assert rows["142201"].issued is None                            # in the feed but not in the download


def test_linking_a_bulletin_does_not_touch_the_zones() -> None:
    before = [(z.zone_id, z.prior, z.keywords, z.regions) for z in cz.ZONES]
    ez.zone_ids("Airspace of Iran", "Iran")
    assert [(z.zone_id, z.prior, z.keywords, z.regions) for z in cz.ZONES] == before


class _Db:
    def __init__(self) -> None:
        self.rows: list = []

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
    def __init__(self, feed: _Resp, export: _Resp) -> None:
        self.by_url = {ez.FEED_URL: feed, ez.EXPORT_URL: export}

    def get(self, url: str, **kw) -> _Resp:
        return self.by_url[url]


def _shell():
    sys.path.insert(0, str(ROOT / "services" / "collector-civic"))
    import regulatory_feeds
    return regulatory_feeds


def test_the_pass_stores_rows_and_counts_a_failed_source() -> None:
    qf.reset()
    shell, db = _shell(), _Db()
    stored, rejected = asyncio.run(shell.easa_czib_pass(db, _Session(_Resp(200, FEED), _Resp(200, EXPORT))))
    assert (stored, rejected) == (4, 4) and len(db.rows) == 4
    assert "collector.civic.easa_czib" in qf.snapshot()               # the four bad rows were counted
    qf.reset()
    db = _Db()
    stored, _ = asyncio.run(shell.easa_czib_pass(db, _Session(_Resp(200, FEED), _Resp(503, ""))))
    assert stored == 3                                                 # feed rows still stored with the download down
    assert "collector.civic.easa_czib.export" in qf.snapshot()
    qf.reset()
    stored, _ = asyncio.run(shell.easa_czib_pass(_Db(), _Session(_Resp(200, "<html>blocked"), _Resp(200, "nope"))))
    assert stored == 0
    snap = qf.snapshot()
    assert "collector.civic.easa_czib.feed" in snap and "collector.civic.easa_czib.export" in snap
    qf.reset()
