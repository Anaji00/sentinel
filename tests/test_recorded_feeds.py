"""Each feed's own words through the parser that reads it. The recordings are real answers (scripts/record_feed_samples.py), cut to a few rows; a feed with
no recording is listed by test_which_feeds_have_no_recording_yet, not passed over."""
from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List
from urllib.parse import urlsplit

import pytest

from scripts import record_feed_samples as rec

ROOT = Path(__file__).resolve().parents[1]
FEEDS = {f.name: f for f in rec.feeds(datetime(2026, 12, 24, 12, tzinfo=timezone.utc))}


def _recordings() -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    for path in sorted((ROOT / "tests" / "recorded").glob("*.json")):
        raw = path.read_bytes()             # a file made with `>` in PowerShell is UTF-16
        out += json.loads(raw.decode("utf-16" if raw[:2] in (b"\xff\xfe", b"\xfe\xff") else "utf-8-sig"))
    return out


RECORDED = _recordings()


@pytest.mark.parametrize("sample", RECORDED, ids=[f"{r['feed']}-{r['recorded_at'][:10]}" for r in RECORDED])
def test_the_parser_reads_what_the_feed_really_sends(sample: Dict[str, Any]) -> None:
    assert FEEDS[sample["feed"]].parse(sample["body"]), f"{sample['url']} was recorded, but its parser finds nothing in it"


def test_the_first_recordings_are_there() -> None:
    assert {"indeed_postings", "plane_alert", "congress_rosters"} <= {r["feed"] for r in RECORDED}


def test_which_feeds_have_no_recording_yet() -> None:
    missing = sorted(FEEDS.keys() - {r["feed"] for r in RECORDED})
    if missing:
        pytest.skip(f"not recorded yet, run scripts/record_feed_samples.py where the feeds answer: {', '.join(missing)}")


def test_the_recorder_asks_the_sites_the_collectors_ask() -> None:
    """A feed that moves has to move here too, or the recordings prove nothing."""
    source = "".join(p.read_text(encoding="utf-8") for d in ("services", "shared") for p in (ROOT / d).rglob("*.py"))
    for feed in FEEDS.values():
        parts = urlsplit(feed.url)
        assert f"{parts.netloc}/" in source, feed.name
        assert not any(k in parts.query.lower() for k in ("token", "key=", "apikey")), feed.name


def test_a_sample_is_cut_but_still_whole() -> None:
    assert rec.rows({"a": list(range(50)), "b": "x" * 9000}) == {"a": list(range(rec.ROWS)), "b": "x" * rec.TEXT_LIMIT}
    feed = "<rss><channel>" + "".join(f"<item><title>{i}</title></item>" for i in range(20)) + "</channel></rss>"
    cut = rec.entries(feed)
    assert cut.count("<item>") == rec.ROWS and cut.endswith("</channel></rss>")
