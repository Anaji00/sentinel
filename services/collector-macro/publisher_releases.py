"""
services/collector-macro/publisher_releases.py

Fetches the live release series from their publishers (shared/utils/macro_publishers.py). BLS is asked within its daily allowance, the BEA files
are downloaded only when they have changed, and a fetch that fails raises so the calendar counts it.
"""
from __future__ import annotations

import json
import logging
import os
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from typing import Any, Awaitable, Callable, Dict, List, Optional

from pydantic import BaseModel

from shared.utils import altdata_publishers as pub
from shared.utils import macro_publishers as mp
from shared.utils.quiet_failures import swallowed

logger = logging.getLogger("feed.macro_publishers")

BLS_API_KEY = os.getenv("BLS_API_KEY")
BLS_URL = "https://api.bls.gov/publicAPI/{version}/timeseries/data/"
BEA_URL = "https://apps.bea.gov/national/Release/TXT/{name}"
EFFR_URL = "https://markets.newyorkfed.org/api/rates/unsecured/effr/last/{n}.json"
FOMC_FEED = "https://www.federalreserve.gov/feeds/press_monetary.xml"
CURVE_URL = ("https://home.treasury.gov/resource-center/data-chart-center/interest-rates/daily-treasury-rates.csv/{year}/all"
             "?type=daily_treasury_yield_curve&field_tdr_date_value={year}&page&_format=csv")
HEADERS = {"User-Agent": "Sentinel-Intelligence-Platform/1.0"}
BLS_CALLS_KEY = "sentinel:macro:bls_calls:{day}"
FOMC_STATEMENT_KEY = "sentinel:macro:fomc_statement"

Record = Callable[[List[pub.Value]], Awaitable[None]]


class Reading(BaseModel):
    observations: List[mp.Observation]
    published: Optional[datetime] = None         # when the publisher says it posted this, where it says
    source: str


class Statement(BaseModel):
    link: str
    published: datetime
    upper: float


class _BeaFile(BaseModel):
    etag: Optional[str] = None
    modified: Optional[str] = None
    values: List[pub.Value]


async def _text(session: Any, url: str) -> str:
    async with session.get(url, headers=HEADERS, timeout=_timeout(60)) as resp:
        if resp.status != 200:
            raise RuntimeError(f"HTTP {resp.status} from {url.split('?')[0]}")
        return await resp.text()


def _timeout(seconds: int) -> Any:
    import aiohttp
    return aiohttp.ClientTimeout(total=seconds)


class ReleaseFeeds:
    def __init__(self, redis: Any = None, record: Optional[Record] = None):
        self.redis = getattr(redis, "raw", redis)
        self.record = record
        self._bls: List[pub.Value] = []
        self._bls_asked: Optional[datetime] = None
        self._bea: Dict[str, _BeaFile] = {}

    async def read(self, session: Any, series_id: str, limit: int, now: datetime) -> Optional[Reading]:
        """The newest observations of a series, or None when there is nothing to say yet (BLS not due and nothing held)."""
        if series_id in mp.BLS_IDS:
            await self._read_bls(session, now)
            if not self._bls:
                return None
            return Reading(observations=mp.observations(self._bls, series_id, limit), source="bls")
        if series_id in mp.BEA_IDS:
            held = await self._read_bea(session, mp.BEA_IDS[series_id])
            return Reading(observations=mp.observations(held.values, series_id, limit), source="bea",
                           published=parsedate_to_datetime(held.modified).astimezone(timezone.utc) if held.modified else None)
        if series_id == pub.FED_TARGET:
            return await self._read_target(session, limit)
        return await self._read_curve(session, series_id, limit, now)

    async def _read_bls(self, session: Any, now: datetime) -> None:
        keyed = bool(BLS_API_KEY)
        if not mp.bls_due(now, self._bls_asked, keyed):
            return
        if self.redis is not None:                   # counted across restarts: the allowance is per day, not per process
            key = BLS_CALLS_KEY.format(day=now.date().isoformat())
            used = await self.redis.incr(key)
            await self.redis.expire(key, 2 * 86400)
            if used > (mp.BLS_DAILY_CAP_KEYED if keyed else mp.BLS_DAILY_CAP):
                self._bls_asked = now
                raise RuntimeError(f"BLS daily allowance used up ({used - 1} requests today)")
        self._bls_asked = now
        body: Dict[str, Any] = {"seriesid": list(pub.BLS_SERIES), "startyear": str(now.year - 3), "endyear": str(now.year)}
        if keyed:
            body["registrationkey"] = BLS_API_KEY
        url = BLS_URL.format(version="v2" if keyed else "v1")
        async with session.post(url, json=body, headers=HEADERS, timeout=_timeout(60)) as resp:
            if resp.status != 200:
                raise RuntimeError(f"BLS HTTP {resp.status}")
            self._bls = pub.parse_bls(await resp.json(content_type=None))

    async def _read_bea(self, session: Any, name: str) -> _BeaFile:
        held = self._bea.get(name)
        headers = dict(HEADERS)
        if held and held.etag:
            headers["If-None-Match"] = held.etag
        if held and held.modified:
            headers["If-Modified-Since"] = held.modified
        async with session.get(BEA_URL.format(name=name), headers=headers, timeout=_timeout(240)) as resp:
            if resp.status == 304 and held:
                return held
            if resp.status != 200:
                raise RuntimeError(f"BEA HTTP {resp.status} for {name}")
            scanner = mp.BeaScanner(mp.BEA_FILES[name])
            async for chunk in resp.content.iter_chunked(1 << 18):
                scanner.feed(chunk)
            held = _BeaFile(etag=resp.headers.get("ETag"), modified=resp.headers.get("Last-Modified"), values=scanner.values())
        self._bea[name] = held
        if self.record:
            try:
                await self.record(held.values)
            except Exception as e:                   # the record of first-published figures; the release itself still goes out
                swallowed("collector_macro.publishers_record", e, logger)
        return held

    async def _read_target(self, session: Any, limit: int) -> Reading:
        async with session.get(EFFR_URL.format(n=limit), headers=HEADERS, timeout=_timeout(60)) as resp:
            if resp.status != 200:
                raise RuntimeError(f"New York Fed HTTP {resp.status}")
            values = pub.parse_effr(await resp.json(content_type=None))
        history = mp.observations(values, pub.FED_TARGET, limit)
        statement = await self._statement(session)
        if statement is None:
            return Reading(observations=history, source="nyfed")
        merged, ahead = mp.with_statement(history, statement.published, statement.upper)
        if ahead:
            return Reading(observations=merged, published=statement.published, source="federalreserve")
        return Reading(observations=merged, source="nyfed")

    async def _statement(self, session: Any) -> Optional[Statement]:
        """The last FOMC statement read. Kept in Redis: if it were forgotten while the New York Fed still showed the old range, the old range
        would be announced as a second, false, decision. A failure to read the store therefore raises."""
        held = None
        if self.redis is not None:
            stored = await self.redis.get(FOMC_STATEMENT_KEY)
            if stored:
                held = Statement(**json.loads(stored))
        try:
            newest = mp.newest_statement(await _text(session, FOMC_FEED))
            if newest and (held is None or newest[1] > held.published):
                held = Statement(link=newest[0], published=newest[1], upper=mp.statement_upper(await _text(session, newest[0])))
                if self.redis is not None:
                    await self.redis.set(FOMC_STATEMENT_KEY, held.model_dump_json())
        except Exception as e:                       # the New York Fed still reports the decision, a day or two later
            swallowed("collector_macro.fomc_statement", e, logger)
        return held

    async def _read_curve(self, session: Any, series_id: str, limit: int, now: datetime) -> Reading:
        texts = [await _text(session, CURVE_URL.format(year=now.year))]
        if len(mp.curve_observations(texts, series_id, limit)) < limit:            # early January: the week-ago value is in last year's file
            texts.append(await _text(session, CURVE_URL.format(year=now.year - 1)))
        return Reading(observations=mp.curve_observations(texts, series_id, limit), source="treasury")


__all__ = ["BLS_CALLS_KEY", "FOMC_STATEMENT_KEY", "Reading", "ReleaseFeeds"]
