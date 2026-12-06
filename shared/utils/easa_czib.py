"""
EASA conflict-zone information bulletins (CZIBs): the advisories EASA publishes for airspace over conflict zones.

Terms read 5 Dec 2026 (easa.europa.eu/copyright-disclaimer, robots.txt): "Reproduction is authorised, provided the source is
acknowledged"; robots.txt does not exclude the CZIB pages, and EASA's own CZIB page links the RSS feed (czibs/feed.xml) and a JSON
download (czibs/export-json), which are the only two addresses read, a few times a day. Source stays recorded on every row.
Pure parsing only; the I/O shell is services/collector-civic/regulatory_feeds.py. Record only: the link to a conflict zone is a
tag on the stored row and changes no zone's score.

The feed carries the title, the bulletin address (which holds the id and revision) and the publication date; the JSON download
carries the status, country, issue date and validity date. They are joined on EASA's node id, which is the first token of the
feed's guid.
"""
from __future__ import annotations

import json
import re
import xml.etree.ElementTree as ET
from datetime import date, datetime, timezone
from email.utils import parsedate_to_datetime
from typing import Dict, List, Optional, Sequence, Tuple

from pydantic import BaseModel, Field, ValidationError

from shared.utils.conflict_zones import zones_for_text

FEED_URL = "https://www.easa.europa.eu/en/domains/air-operations/czibs/feed.xml"
EXPORT_URL = "https://www.easa.europa.eu/en/domains/air-operations/czibs/export-json?page&_format=json"
SOURCE = "EASA Conflict Zone Information Bulletins"

_ID = re.compile(r"(?:czib-)?(\d{4})-(\d{2})(?:-?r(\d+))?$", re.I)


class FeedItem(BaseModel):
    nid: str = Field(min_length=1)
    czib_id: Optional[str] = None          # "2026-04"
    revision: int = 0
    title: str = Field(min_length=1)
    link: str = Field(min_length=1)
    published: datetime


class ExportRecord(BaseModel):
    nid: str = Field(min_length=1)
    name: str = Field(min_length=1)
    status: Optional[str] = None
    country: Optional[str] = None
    issued: Optional[date] = None
    valid_until: Optional[date] = None


class Czib(BaseModel):
    nid: str
    czib_id: Optional[str]
    revision: int
    title: str
    link: Optional[str]
    status: Optional[str]
    country: Optional[str]
    issued: Optional[date]
    valid_until: Optional[date]
    published: Optional[datetime]
    zone_ids: List[str]


def bulletin_id(link: str) -> Tuple[Optional[str], int]:
    """('2026-04', 3) from a bulletin address ending czib-2026-04-r3; (None, 0) when the slug has no id."""
    m = _ID.search(link.rstrip("/").rsplit("/", 1)[-1])
    return (f"{m.group(1)}-{m.group(2)}", int(m.group(3) or 0)) if m else (None, 0)


def parse_feed(xml_text: str) -> Tuple[List[FeedItem], int]:
    """(items, rejected). A feed that is not XML raises ValueError; an item that does not validate is counted."""
    try:
        root = ET.fromstring(xml_text)
    except ET.ParseError as e:
        raise ValueError(f"CZIB feed is not XML: {e}") from e
    items: List[FeedItem] = []
    rejected = 0
    for node in root.iter("item"):
        try:
            link = (node.findtext("link") or "").strip()
            when = parsedate_to_datetime((node.findtext("pubDate") or "").strip())
            if when.tzinfo is None:
                when = when.replace(tzinfo=timezone.utc)
            cid, rev = bulletin_id(link)
            items.append(FeedItem(
                nid=(node.findtext("guid") or "").split(" ", 1)[0].strip(),
                czib_id=cid, revision=rev, title=(node.findtext("title") or "").strip(),
                link=link, published=when.astimezone(timezone.utc),
            ))
        except (ValidationError, TypeError, ValueError):
            rejected += 1
    return items, rejected


def _date(raw: object) -> Optional[date]:
    text = str(raw or "").strip()
    if not text:
        return None
    if re.fullmatch(r"\d{2}/\d{2}/\d{4}", text):
        return datetime.strptime(text, "%d/%m/%Y").date()
    return datetime.fromisoformat(text[:10]).date()


def parse_export(json_text: str) -> Tuple[List[ExportRecord], int]:
    """(records, rejected) from the JSON download. Malformed JSON raises ValueError; a bad row is counted."""
    try:
        rows = json.loads(json_text)["conflict_zones"]
    except (json.JSONDecodeError, KeyError, TypeError) as e:
        raise ValueError(f"CZIB export is not the expected JSON: {e}") from e
    out: List[ExportRecord] = []
    rejected = 0
    for row in rows if isinstance(rows, list) else []:
        try:
            out.append(ExportRecord(
                nid=str(row.get("Nid") or "").strip(), name=str(row.get("name") or "").strip(),
                status=row.get("status") or None, country=row.get("country") or None,
                issued=_date(row.get("issued_date")), valid_until=_date(row.get("valid_until_date")),
            ))
        except (ValidationError, TypeError, ValueError, AttributeError):
            rejected += 1
    return out, rejected


def zone_ids(title: str, country: Optional[str]) -> List[str]:
    """The conflict zones whose keywords the bulletin's title or country names; empty when none does."""
    return zones_for_text(f"{title} {country or ''}")


def merge(items: Sequence[FeedItem], records: Sequence[ExportRecord]) -> List[Czib]:
    """One row per node id from either source, the feed's id, revision and address with the download's dates and status."""
    feed: Dict[str, FeedItem] = {i.nid: i for i in items}
    rec: Dict[str, ExportRecord] = {r.nid: r for r in records}
    out: List[Czib] = []
    for nid in sorted(set(feed) | set(rec)):
        f, r = feed.get(nid), rec.get(nid)
        title = (f.title if f else r.name) if (f or r) else ""
        country = r.country if r else None
        out.append(Czib(
            nid=nid, czib_id=f.czib_id if f else None, revision=f.revision if f else 0, title=title,
            link=f.link if f else None, status=r.status if r else None, country=country,
            issued=r.issued if r else None, valid_until=r.valid_until if r else None,
            published=f.published if f else None, zone_ids=zone_ids(title, country),
        ))
    return out
