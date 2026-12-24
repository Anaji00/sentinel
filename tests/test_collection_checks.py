"""Alpaca's stock tags against the live headlines, and results against the 8-K that carries them. Offline."""
from __future__ import annotations

import asyncio
from datetime import date, datetime, timedelta, timezone

from services.agents.collection_checks_job import CollectionChecksJob
from shared.utils import earnings_release as er
from shared.utils import news_tag_check as nt

AT = datetime(2026, 12, 22, 15, tzinfo=timezone.utc)
NVDA = "Nvidia unveils new data center chip for sovereign clouds"


def _live(headline: str, minutes: float = 7, tags=(), eid: str = "e1", **row) -> nt.Live:
    return nt.live_headline({"event_id": eid, "source": "feed", "headline": headline, "collected_at": AT + timedelta(minutes=minutes), "tags": list(tags), **row})


def _news(headline: str = NVDA, symbols=("NVDA",), nid: int = 1) -> dict:
    return {"id": nid, "created_at": AT, "symbols": list(symbols), "headline": headline}


def _one(news: dict, live: list, ranked=("NVDA", "BRK-B")) -> dict:
    rows = nt.compare([news], live, ranked)
    assert len(rows) == 1
    return rows[0]


def test_a_story_we_tagged_the_same_way_and_how_much_later() -> None:
    row = _one(_news(), [_live("Nvidia unveils data center chip for sovereign clouds", tags=["exposes:NVDA"])])
    assert (row["result"], row["live_minutes_later"]) == (nt.AGREES, 7.0)


def test_the_same_story_without_our_tag_and_with_another_companys() -> None:
    assert _one(_news(), [_live(NVDA)])["result"] == nt.NO_TAG
    assert _one(_news(), [_live(NVDA, tags=["exposes:AMD"])])["result"] == nt.OTHER_TAG


def test_loose_wording_counts_only_when_we_name_the_company() -> None:
    reworded = "Nvidia aims data center chip at governments"
    assert _one(_news(), [_live(reworded, tags=["exposes:NVDA"])])["result"] == nt.AGREES
    assert _one(_news(), [_live(reworded)])["result"] == nt.NOT_FOUND


def test_a_report_a_day_apart_is_another_story() -> None:
    assert _one(_news(), [_live(NVDA, minutes=25 * 60)])["result"] == nt.NOT_FOUND


def test_a_share_class_is_one_stock_and_keeps_the_ranked_spelling() -> None:
    text = "Berkshire Hathaway buys stake in Tokyo insurer"
    row = _one(_news(text, ("BRK.B",)), [_live(text, primary_entity_id="BRK-B", primary_entity_type="company")])
    assert (row["ticker"], row["result"]) == ("BRK-B", nt.AGREES)


def test_roundups_and_unranked_stocks_are_left_out() -> None:
    assert nt.compare([_news(symbols=("NVDA", "AMD", "MU")), _news(symbols=("ZZZ",))], [_live(NVDA)], ["NVDA"]) == []


def test_the_summary_counts_and_takes_the_median() -> None:
    rows = [{"result": nt.AGREES, "live_minutes_later": m} for m in (-5, 10)] + [{"result": nt.NOT_FOUND, "live_minutes_later": None}]
    assert nt.summary(rows) == ({nt.AGREES: 2, nt.NOT_FOUND: 1}, 2.5)
    assert nt.summary([]) == ({}, None)


def _filing(filed: datetime, form: str = "8-K", accession: str = "a", ticker: str = "MU") -> dict:
    return {"accession": accession, "ticker": ticker, "form": form, "filed_at": filed}


def _result(ticker: str = "MU") -> dict:
    return {"ticker": ticker, "report_date": date(2026, 12, 23), "seen_at": datetime(2026, 12, 23, 22, 4, tzinfo=timezone.utc), "vendor_session": "amc"}


def test_a_result_takes_the_filings_time_and_session() -> None:
    row = er.rows([_result()], [_filing(datetime(2026, 12, 23, 21, 4, tzinfo=timezone.utc)), _filing(datetime(2026, 9, 23, 21, tzinfo=timezone.utc))])[0]
    assert (row["accession"], row["session"], row["minutes_to_platform"]) == ("a", "amc", 60.0)


def test_an_after_close_filing_belongs_to_its_new_york_day() -> None:
    late = _filing(datetime(2026, 12, 24, 1, tzinfo=timezone.utc), accession="late")        # 20:00 in New York on the 23rd
    next_day = _filing(datetime(2026, 12, 24, 14, tzinfo=timezone.utc), accession="next")
    assert er.rows([_result()], [next_day, late])[0]["accession"] == "late"


def test_an_amendment_or_another_company_is_no_match() -> None:
    at = datetime(2026, 12, 23, 21, tzinfo=timezone.utc)
    row = er.rows([_result()], [_filing(at, form="8-K/A"), _filing(at, ticker="NVDA")])[0]
    assert row["accession"] is None and row["released_at"] is None and row["minutes_to_platform"] is None


class _Db:
    def __init__(self, ranked, news):
        self.ranked, self.news, self.written = ranked, news, []

    async def query(self, sql, *_a):
        if "factor_scores_daily" in sql:
            return self.ranked
        if "FROM stock_news" in sql:
            return self.news
        return [{"day": date(2026, 12, 20)}, {"day": date(2026, 12, 21)}] if "news_tag_check_daily" in sql else []

    async def execute(self, sql, *args):
        self.written.append(("day", args))

    async def execute_many(self, sql, rows):
        self.written.append(("rows", rows))


def test_a_day_is_compared_once_its_late_reports_are_in() -> None:
    db = _Db([{"ticker": "NVDA"}], [_news()])
    assert asyncio.run(CollectionChecksJob(db).news_tags_due(datetime(2026, 12, 24, 8, tzinfo=timezone.utc))) == [date(2026, 12, 22)]
    assert [k for k, _ in db.written] == ["rows", "day"]        # the day row marks it done, so it goes last


def test_a_day_without_ranks_is_not_recorded_as_nothing_missed() -> None:
    db = _Db([], [_news()])
    assert asyncio.run(CollectionChecksJob(db).news_tags(date(2026, 12, 22))) == 0 and db.written == []
