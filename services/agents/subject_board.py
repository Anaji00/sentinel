"""The subject board (13 December 2026): which subjects have several independent kinds of data unusual at once.

Hourly. Stores one row per finished day, subject and kind (never overwritten), lists the subjects unusual in the last 24 hours,
records each one's first appearance and grades it against stocks that had just moved as much. It raises no alert and calls no
model: it runs beside the existing alerts until the grade says otherwise
(reports/Subject board pre-registration - 13 Dec.md). Once a week it also runs the model test and logs the result.
"""
from __future__ import annotations

import asyncio
import json
import logging
import math
import statistics
from datetime import date, datetime, time, timedelta, timezone
from typing import Any, Dict, List, Mapping, Optional, Sequence, Set, Tuple

from shared.utils import level_readings as lr
from shared.utils import subject_grading as grading
from shared.utils import subject_model
from shared.utils import subject_readings as sr
from shared.utils.alert_move_model import usual_move
from shared.utils.development_calls import as_time
from shared.utils.discovery import company_names
from shared.utils.entity_resolution import load_aliases
from shared.utils.market_entities import name_index
from shared.utils.paper_ledger import entry_session
from shared.utils.quiet_failures import swallowed
from shared.utils.subject_links import FUNDS, PREFIX, subjects_of

logger = logging.getLogger("agent.subject_board")

INTERVAL_SEC = 3600
FIRST_RUN_DELAY_SEC = 240
BACKFILL_DAYS = 35
# The control pool: the most traded names over $50m a day, funds left out. A hashed sample of all tickers was mostly
# illiquid names that move more than liquid stocks of the same band, which biased the test against the board (15 Dec 2026).
CONTROL_NAMES = 1000
MIN_DOLLAR_VOLUME = 50e6
# A kind whose day total is under this share of its usual total (same kind of day) was partly down: its "*" row is left
# out, so that day is not history for it. Hours with events alone miss one collector being down (15 Dec 2026).
LOW_KIND_SHARE = 0.25
LOW_KIND_MIN_USUAL = 20
# Kinds whose events gained subjects on this date (instrument-typed entities). Their earlier days counted the same events
# as untagged, so they are not history: those kinds are judged again once MIN_HISTORY days have built up.
RETAGGED = {kind: date(2026, 12, 16) for kind in
            ("market_anomaly", "insider_trade", "insider_cluster", "equity_block", "earnings_reaction")}
EVALUATE_EVERY_SEC = 7 * 86400
EVALUATED_KEY = "sentinel:subjects:evaluated"
GRADE_DAYS = 30
REENTRY_DAYS = 8                    # five sessions from the next open have run: no second entry for one episode before that
JUDGED_AT_SESSIONS = 60
# A day with events in fewer hours than this was partly down (host asleep, stack stopped): it is stored, marked, and never
# used as history, so its low counts cannot make the days after it look unusual.
MIN_COVERED_HOURS = 20
COVERAGE = ("~", "coverage")          # one row per stored day: the hours that had events
GRADE_EVERY_SEC = 20 * 3600
GRADED_KEY = "sentinel:subjects:graded"
EVALUATE_DAYS = 182
BOARD_KEY = sr.BOARD_KEY
BOARD_TTL_SEC = 6 * 3600
# The wider board (17 Dec 2026): the same board with five more kinds that are one figure a day (shared/utils/level_readings.py).
# Only entries the new kinds add are stored, in their own table, and graded the same way; the main board, its key and its
# test are unchanged, and nothing reads the wider key into a model or an alert (reports/Wider subject board
# pre-registration - 17 Dec.md).
WIDE_TABLE = "subject_board_wide"
WIDE_BOARD_KEY = "sentinel:subjects:board_wide"
WIDE_GRADED_KEY = "sentinel:subjects:graded_wide"
LEVELS_EVERY_SEC = 6 * 3600
# A short-interest report counts on the board for a day from when the job first sees it, and only if it is recent enough to
# be news (FINRA publishes about 8 business days after settlement): the report already stored at deploy is not.
SI_SEEN_KEY = "sentinel:subjects:si_seen:"
SI_NEWS_DAYS = 16

# By when an event became known (collected_at): 19% of earnings reactions and 12% of regulatory events arrive a day or more
# after the time they carry (15 Dec 2026), and a stored day is never rewritten. The occurred_at bound keeps the scan to recent
# chunks: collected_at has no index.
_EVENTS_SQL = """
    SELECT event_id, type, tags, primary_entity_id, primary_entity_type, anomaly_score, headline,
           extract(hour FROM collected_at AT TIME ZONE 'UTC')::int AS hour FROM events
    WHERE occurred_at >= $1::timestamptz - interval '3 days' AND collected_at >= $1 AND collected_at < $2 AND type = ANY($3::text[])
"""
_DONE_DAYS_SQL = "SELECT DISTINCT day FROM subject_readings WHERE day >= $1"
_HISTORY_SQL = "SELECT day, subject, kind, events FROM subject_readings WHERE day >= $1 AND day < $2"
_SAVE_READING = """
    INSERT INTO subject_readings (day, subject, kind, events, strong, top_score, expected, surprise, history)
    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9) ON CONFLICT DO NOTHING
"""
_SAVE_ENTRY = """
    INSERT INTO subject_board (day, subject, entered_at, groups, score, detail)
    SELECT $1::date, $2::text, $3::timestamptz, $4::text[], $5::double precision, $6::jsonb
    WHERE NOT EXISTS (SELECT 1 FROM subject_board WHERE subject = $2::text AND day > $1::date - $7::int)
    ON CONFLICT DO NOTHING
"""
# The wider board's entry: a subject already on either board within the re-entry window is not entered again, so a move the
# main board flagged is never graded a second time as one the new kinds added (code review, 17 Dec 2026).
_SAVE_WIDE_ENTRY = """
    INSERT INTO subject_board_wide (day, subject, entered_at, groups, score, detail)
    SELECT $1::date, $2::text, $3::timestamptz, $4::text[], $5::double precision, $6::jsonb
    WHERE NOT EXISTS (SELECT 1 FROM subject_board_wide WHERE subject = $2::text AND day > $1::date - $7::int)
      AND NOT EXISTS (SELECT 1 FROM subject_board WHERE subject = $2::text AND day > $1::date - $7::int)
    ON CONFLICT DO NOTHING
"""
_UNGRADED = """
    SELECT day, subject, entered_at, ratio_1 FROM subject_board
    WHERE ratio_5 IS NULL AND entered_at > $1 AND subject LIKE 'stock:%'
"""
_SAVE_GRADE = """
    UPDATE subject_board SET ratio_1 = $3, control_1 = $4, ratio_5 = $5, control_5 = $6, entry_day = $7, earnings_days = $8
    WHERE day = $1 AND subject = $2
"""
_GRADED = "SELECT entry_day, ratio_1, control_1, ratio_5, control_5, earnings_days FROM subject_board WHERE ratio_1 IS NOT NULL"
# The wider board's stocks: those with a numbers card on its latest day (about 1,945), so a day's reads stay near 130k rows.
_CARD_STOCKS = "SELECT ticker FROM stock_numbers_daily WHERE day = (SELECT max(day) FROM stock_numbers_daily)"
_LEVEL_SQL: Dict[str, str] = {
    "borrow": f"""SELECT ticker, day, fee_rate FROM borrow_rates
                  WHERE day > $1::date - 95 AND day <= $1::date AND ticker IN ({_CARD_STOCKS})""",
    "iv": f"""SELECT ticker, day, atm_iv FROM option_iv_history
              WHERE day > $1::date - 95 AND day <= $1::date AND ticker IN ({_CARD_STOCKS})""",
    "views": f"""SELECT ticker, day, views FROM wiki_pageviews_daily
                 WHERE day > $1::date - 95 AND day <= $1::date AND ticker IN ({_CARD_STOCKS})""",
    "short": f"""SELECT ticker, settlement_date, short_qty, prev_short_qty, avg_daily_volume FROM short_interest
                 WHERE settlement_date = (SELECT max(settlement_date) FROM short_interest WHERE settlement_date <= $1::date)
                   AND ticker IN ({_CARD_STOCKS})""",
    "sho": "SELECT DISTINCT list_date, symbol FROM reg_sho_threshold WHERE list_date > $1::date - 120 AND list_date <= $1::date",
}
_BARS_SQL = "SELECT ticker, day, open, close FROM daily_bars WHERE ticker = ANY($1::text[]) AND day >= $2 ORDER BY ticker, day"
_LIQUID_SQL = """
    SELECT ticker FROM daily_bars WHERE day >= $1
    GROUP BY ticker HAVING count(*) >= 10 AND avg(close * volume) >= $2 ORDER BY avg(close * volume) DESC LIMIT $3
"""
# Report dates as the calendar showed them on or before the day each was looked up.
_EARNINGS_SQL = """
    SELECT ticker, report_date, min(snap_day) AS first_seen FROM earnings_estimates
    WHERE ticker = ANY($1::text[]) AND report_date BETWEEN $2 AND $3 GROUP BY ticker, report_date
"""


def event_cells(rows: Sequence[Mapping[str, Any]], names: Mapping[str, str]) -> Dict[Tuple[str, str], sr.Cell]:
    """The window's events as one cell per subject and kind."""
    cells: Dict[Tuple[str, str], sr.Cell] = {}
    for r in rows:
        tags = list(r["tags"] or [])
        subjects = [t for t in tags if t.startswith(PREFIX)] or subjects_of(
            r["type"], tags, r["primary_entity_id"], r["primary_entity_type"], r["headline"], names)
        sr.add(cells, r["type"], subjects, str(r["event_id"]), r["primary_entity_id"], r["headline"], r["anomaly_score"])
    return cells


def readings_for(cells: Mapping[Tuple[str, str], sr.Cell], day: date,
                 history: Sequence[Mapping[str, Any]]) -> List[sr.Reading]:
    ran: Dict[str, Set[date]] = {}
    counts: Dict[Tuple[str, str], Dict[date, int]] = {}
    for h in history:
        if h["subject"] == sr.ALL and h["day"] >= RETAGGED.get(h["kind"], date.min):
            ran.setdefault(h["kind"], set()).add(h["day"])
        counts.setdefault((h["subject"], h["kind"]), {})[h["day"]] = int(h["events"])
    return [sr.reading(subject, kind, cell, day, ran.get(kind, set()), counts.get((subject, kind), {}))
            for (subject, kind), cell in cells.items()]


def price_reading(subject: str, series: grading.Series, spy: grading.Spy, latest: date) -> Optional[sr.Reading]:
    """Where the stock's move in the latest market session ranks among the 60 before it. `latest` is that session's date
    (from SPY): a calendar-day test skipped every Monday and every day after a holiday."""
    days, opens, closes = series
    i = len(days) - 1
    if i < 1 or days[i] < latest:
        return None
    usual = usual_move(days, opens, closes, spy, i)
    moves = []
    for t in range(max(0, i - 60), i + 1):
        s = spy.get(days[t])
        if s and opens[t] and closes[t] and s[0] and s[1]:
            moves.append(abs(math.log(closes[t] / opens[t]) - math.log(s[1] / s[0])))
    # A stock whose opens equal its closes (halted, pending a merger, stale bars) has no usual move to compare with.
    if usual is None or usual <= 0 or len(moves) < 31:
        return None
    last, past = moves[-1], moves[:-1]
    bigger = sum(1 for m in past if m >= last)
    return sr.Reading(subject, "price", 1, 1, round(min(1.0, last / usual / 5), 3), round(usual, 5),
                      round(-math.log10((bigger + 0.5) / (len(past) + 1)), 2), len(past))


class SubjectBoardJob:
    def __init__(self, db: Any, redis: Any):
        self.db = db
        self.raw = getattr(redis, "raw", redis)
        self._levels: Tuple[Optional[datetime], List[sr.Reading]] = (None, [])

    async def run(self) -> None:
        await asyncio.sleep(FIRST_RUN_DELAY_SEC)
        while True:
            now = datetime.now(timezone.utc)
            for step, name in ((self.store_days, "days"), (self.board_now, "board"), (self.grade, "grade"),
                               (self.grade_wide, "grade_wide")):
                try:
                    await step(now)
                except Exception as exc:
                    swallowed(f"agents.subject_board.{name}", exc, logger)
            try:
                if await self.raw.set(EVALUATED_KEY, now.isoformat(), ex=EVALUATE_EVERY_SEC, nx=True):
                    logger.info("Subject model test: %s", await evaluate(self.db))
            except Exception as exc:
                swallowed("agents.subject_board.evaluate", exc, logger)
            await asyncio.sleep(INTERVAL_SEC)

    async def _names(self) -> Mapping[str, str]:
        aliases = await load_aliases(self.raw)
        if not aliases:
            return {}
        # About 0.1 s of work: off the loop, which the agents share.
        return await asyncio.to_thread(lambda: name_index(company_names(aliases, set(aliases.values()))))

    async def _cells(self, start: datetime, end: datetime,
                     names: Mapping[str, str]) -> Tuple[Dict[Tuple[str, str], sr.Cell], int]:
        """The window's cells, and how many distinct hours had any event."""
        rows = await self.db.query(_EVENTS_SQL, start, end, list(sr.GROUPS)) or []
        hours = len({r["hour"] for r in rows if r.get("hour") is not None})
        return await asyncio.to_thread(event_cells, rows, names), hours

    async def store_days(self, now: datetime) -> int:
        """Finished days not yet stored, oldest first so each has its history; returns how many were stored."""
        first = now.date() - timedelta(days=BACKFILL_DAYS)
        done = {r["day"] for r in await self.db.query(_DONE_DAYS_SQL, first) or []}
        missing = [first + timedelta(days=i) for i in range(BACKFILL_DAYS)]
        missing = [d for d in missing if d not in done]
        if not missing:
            return 0
        names = await self._names()
        stored = 0
        for day in missing:
            start = datetime.combine(day, time(0), tzinfo=timezone.utc)
            cells, hours = await self._cells(start, start + timedelta(days=1), names)
            history = await self.db.query(_HISTORY_SQL, day - timedelta(days=sr.BASELINE_DAYS), day) or []
            readings = readings_for(cells, day, history)
            short = short_kinds(cells, day, history)
            if hours < MIN_COVERED_HOURS or short:
                # Without its "*" row a kind "did not run" that day; the coverage row marks the day done.
                readings = [r for r in readings if r.subject != sr.ALL or (hours >= MIN_COVERED_HOURS and r.kind not in short)]
                if short:
                    logger.info("Subject readings %s: kinds partly down, not history: %s", day, sorted(short))
            rows = [(day, r.subject, r.kind, r.events, r.strong, r.top_score, r.expected, r.surprise, r.history) for r in readings]
            rows.append((day, *COVERAGE, hours, 0, None, None, None, 0))
            # One transaction: a day half written would count as done, and its missing kinds as not having run.
            await self.db.execute_many(_SAVE_READING, rows)
            stored += 1
        if stored:
            logger.info("Subject readings stored for %d day(s)", stored)
        return stored

    async def _bars(self, tickers: Sequence[str], since: date) -> Dict[str, grading.Series]:
        out: Dict[str, grading.Series] = {}
        for r in await self.db.query(_BARS_SQL, list(tickers), since) or []:
            series = out.setdefault(str(r["ticker"]), ([], [], []))
            series[0].append(r["day"])
            series[1].append(float(r["open"] or 0))
            series[2].append(float(r["close"] or 0))
        return out

    async def board_now(self, now: datetime) -> List[sr.Entry]:
        """The subjects unusual in the last 24 hours, published to Redis and recorded on first appearance."""
        cells, _ = await self._cells(now - timedelta(hours=24), now, await self._names())
        day = now.date()
        # The window is compared with the kind of day most of it covers: early on Saturday it holds Friday's events.
        covered = (now - timedelta(hours=12)).date()
        history = await self.db.query(_HISTORY_SQL, covered - timedelta(days=sr.BASELINE_DAYS), covered) or []
        readings = readings_for(cells, covered, history)
        flagged = {r.subject for r in readings if r.unusual and r.subject.split(":")[0] in ("stock", "market")}
        if flagged:
            bars = await self._bars([s.split(":", 1)[1] for s in flagged] + ["SPY"], day - timedelta(days=140))
            spy = _spy(bars)
            latest = max(spy) if spy else None
            for subject in flagged:
                series = bars.get(subject.split(":", 1)[1])
                got = price_reading(subject, series, spy, latest) if series and latest else None
                if got:
                    readings.append(got)
        entries = sr.board(readings)
        listed = [sr.as_dict(e, cells) for e in entries]
        for e, item in zip(entries, listed):
            # The pool's codec encodes jsonb: a string passed here was stored as one JSON string.
            await self.db.execute(_SAVE_ENTRY, day, e.subject, now, list(e.groups), e.score, item["readings"], REENTRY_DAYS)
        await self.raw.set(BOARD_KEY, json.dumps({"as_of": now.isoformat(), "subjects": listed}), ex=BOARD_TTL_SEC)
        try:
            await self.board_wide(now, readings, cells, {e.subject for e in entries}, flagged)
        except Exception as exc:
            swallowed("agents.subject_board.wide", exc, logger)
        return entries

    async def _short_report(self, rows: Sequence[Mapping[str, Any]], now: datetime) -> List[Tuple[str, Any, Any, Any]]:
        """The latest short-interest report's rows if it is news: recent, and first seen by this job in the last day."""
        if not rows:
            return []
        settled = rows[0]["settlement_date"]
        if (now.date() - settled).days > SI_NEWS_DAYS:
            return []
        key = SI_SEEN_KEY + settled.isoformat()
        await self.raw.set(key, now.isoformat(), ex=40 * 86400, nx=True)
        seen = await self.raw.get(key)
        first = as_time(seen.decode() if isinstance(seen, bytes) else seen) if seen else now
        if now - first > timedelta(hours=24):
            return []
        return [(str(r["ticker"]), r["short_qty"], r["prev_short_qty"], r["avg_daily_volume"]) for r in rows]

    async def level_readings(self, now: datetime) -> List[sr.Reading]:
        """The wider board's one-figure readings, read again every six hours (the figures are daily)."""
        at, cached = self._levels
        if at is not None and now - at < timedelta(seconds=LEVELS_EVERY_SEC):
            return cached
        reads: Dict[str, List[Mapping[str, Any]]] = {}
        failed = False
        for name, sql in _LEVEL_SQL.items():
            try:
                reads[name] = await self.db.query(sql, now.date()) or []
            except Exception as exc:
                reads[name] = []
                failed = True
                swallowed("agents.subject_board.levels", exc, logger, variant=name)
        sho: Dict[date, Set[str]] = {}
        for r in reads["sho"]:
            sho.setdefault(r["list_date"], set()).add(str(r["symbol"]))
        short = await self._short_report(reads["short"], now)
        got = await asyncio.to_thread(lr.level_readings, lr.daily_series(reads["borrow"], "fee_rate"),
                                      lr.daily_series(reads["iv"], "atm_iv"), lr.daily_series(reads["views"], "views"),
                                      short, sho, now.date())
        # A pass with a failed read is used once and not kept: the next pass reads again instead of six hours without that kind.
        self._levels = (None if failed else now, got)
        return got

    async def board_wide(self, now: datetime, readings: Sequence[sr.Reading], cells: Mapping[Tuple[str, str], sr.Cell],
                         main: Set[str], priced: Set[str]) -> List[sr.Entry]:
        """The board with the five one-figure kinds added. Stored and graded: only the entries that are not on the main board."""
        levels = await self.level_readings(now)
        extra = {r.subject for r in levels if r.unusual} - priced
        prices: List[sr.Reading] = []
        if extra:
            bars = await self._bars([s.split(":", 1)[1] for s in extra] + ["SPY"], now.date() - timedelta(days=140))
            spy = _spy(bars)
            latest = max(spy) if spy else None
            for subject in extra:
                series = bars.get(subject.split(":", 1)[1])
                got = price_reading(subject, series, spy, latest) if series and latest else None
                if got:
                    prices.append(got)
        # Main-board subjects are left out before the board is ranked and cut to its limit, so they cannot crowd out what it adds.
        entries = sr.board([r for r in (*readings, *levels, *prices) if r.subject not in main], groups_of=lr.WIDE_GROUPS)
        listed = [sr.as_dict(e, cells) for e in entries]
        for e, item in zip(entries, listed):
            await self.db.execute(_SAVE_WIDE_ENTRY, now.date(), e.subject, now, list(e.groups), e.score, item["readings"], REENTRY_DAYS)
        await self.raw.set(WIDE_BOARD_KEY, json.dumps({"as_of": now.isoformat(), "subjects": listed,
                                                       "readings": sum(1 for r in levels if r.unusual)}), ex=BOARD_TTL_SEC)
        return entries

    async def grade_wide(self, now: datetime) -> int:
        """The wider board's entries, graded exactly as the main board's."""
        return await self.grade(now, WIDE_TABLE, WIDE_GRADED_KEY)

    async def grade(self, now: datetime, table: str = "subject_board", marker: str = GRADED_KEY) -> int:
        """Fills in the move and the matched control for board entries whose sessions have passed; once a day."""
        rows = await self.db.query(_sql(_UNGRADED, table), now - timedelta(days=GRADE_DAYS)) or []
        if not rows or not await self.raw.set(marker, now.isoformat(), ex=GRADE_EVERY_SEC, nx=True):
            return 0
        since = now.date() - timedelta(days=GRADE_DAYS + 130)
        liquid = await self.db.query(_LIQUID_SQL, now.date() - timedelta(days=30), MIN_DOLLAR_VOLUME, CONTROL_NAMES) or []
        sample = [t for t in (str(r["ticker"]) for r in liquid) if t not in FUNDS]
        wanted = {str(r["subject"]).split(":", 1)[1] for r in rows}
        bars = await self._bars(sorted(wanted | set(sample) | {"SPY"}), since)
        spy = _spy(bars)
        candidates = {t: bars[t] for t in sample if t in bars}
        reports: Dict[str, List[Tuple[date, date]]] = {}
        for e in await self.db.query(_EARNINGS_SQL, sorted(wanted | set(candidates)), since, now.date() + timedelta(days=20)) or []:
            reports.setdefault(str(e["ticker"]), []).append((e["report_date"], e["first_seen"]))
        filled = 0
        for r in rows:
            got = await asyncio.to_thread(_graded, str(r["subject"]).split(":", 1)[1], as_time(r["entered_at"]), bars, candidates,
                                          spy, reports)
            if got and (got[2] is not None or r["ratio_1"] is None):
                await self.db.execute(_sql(_SAVE_GRADE, table), r["day"], r["subject"], *got)
                filled += 1
        if filled:
            graded = await self.db.query(_sql(_GRADED, table)) or []
            # Entries near a report are reported apart and never judged: the test is of the board, not of earnings gaps.
            judged = [g for g in graded if not grading.near_earnings(g["earnings_days"])]
            one = [(g["entry_day"], g["ratio_1"], g["control_1"]) for g in judged if g["control_1"] is not None]
            five = [(g["entry_day"], g["ratio_5"], g["control_5"]) for g in judged
                    if g["ratio_5"] is not None and g["control_5"] is not None]
            # The registration judges this once, at JUDGED_AT_SESSIONS; earlier lines are progress, not a result.
            logger.info("%s grade after %d of %d sessions, 1 session: %s | 5 sessions: %s | %d without a control | "
                        "%d near earnings, not judged", "Board" if table == "subject_board" else "Wider board",
                        len({g["entry_day"] for g in judged}), JUDGED_AT_SESSIONS, grading.verdict(one), grading.verdict(five),
                        len(judged) - len(one), len(graded) - len(judged))
        return filled


def _sql(query: str, table: str) -> str:
    """A board statement for the main table or the wider board's, which has the same columns."""
    if table not in ("subject_board", WIDE_TABLE):
        raise ValueError(table)
    return query if table == "subject_board" else query.replace("subject_board", table)


def _spy(bars: Mapping[str, grading.Series]) -> grading.Spy:
    days, opens, closes = bars.get("SPY", ([], [], []))
    return {d: (o, c) for d, o, c in zip(days, opens, closes)}


def short_kinds(cells: Mapping[Tuple[str, str], sr.Cell], day: date, history: Sequence[Mapping[str, Any]]) -> Set[str]:
    """Kinds whose day total is far under their usual total on the same kind of day: a collector partly down."""
    weekend = day.weekday() >= 5
    past: Dict[str, List[int]] = {}
    for h in history:
        if h["subject"] == sr.ALL and (h["day"].weekday() >= 5) == weekend:
            past.setdefault(h["kind"], []).append(int(h["events"]))
    short = set()
    for kind, totals in past.items():
        usual = statistics.median(totals)
        today = len(cells[(sr.ALL, kind)].keys) if (sr.ALL, kind) in cells else 0
        if usual >= LOW_KIND_MIN_USUAL and 0 < today < LOW_KIND_SHARE * usual:
            short.add(kind)
    return short


def earnings_days(reports: Sequence[Tuple[date, date]], entry: date, looked: date) -> Optional[int]:
    """Calendar days from the first outcome session to the nearest report known by `looked`, within ten days."""
    near = [(report - entry).days for report, seen in reports if seen <= looked and abs((report - entry).days) <= 10]
    return min(near, key=abs) if near else None


def _graded(ticker: str, at: datetime, bars: Mapping[str, grading.Series], candidates: Dict[str, grading.Series],
            spy: grading.Spy, reports: Mapping[str, Sequence[Tuple[date, date]]],
            ) -> Optional[Tuple[float, Optional[float], Optional[float], Optional[float], date, Optional[int]]]:
    series = bars.get(ticker)
    prior = grading.prior_ratio(series, spy, at) if series else None
    if series is None or prior is None:
        return None
    one, five = (grading.outcome(series, spy, at, k) for k in grading.HORIZONS)
    if one is None:
        return None
    want = grading.bucket(prior)
    entry = series[0][entry_session(series[0], at)]
    # Controls reporting around the same session are left out too, whether or not the entry was near one.
    skip = {t for t in candidates if grading.near_earnings(earnings_days(reports.get(t, ()), entry, at.date()))}
    return (one, grading.control(candidates, spy, at, 1, want, ticker, skip), five,
            grading.control(candidates, spy, at, 5, want, ticker, skip) if five is not None else None,
            entry, earnings_days(reports.get(ticker, ()), entry, at.date()))


async def evaluate(db: Any) -> Dict[str, Any]:
    """The learned model against "it moved yesterday", on days whose readings were stored as they happened."""
    # Half a year at most: read whole, the history would grow every week in the agents' shared container.
    rows = await db.query("SELECT day, subject, kind, events, surprise, computed_at FROM subject_readings "
                          "WHERE subject LIKE 'stock:%' AND day >= $1", datetime.now(timezone.utc).date() - timedelta(days=EVALUATE_DAYS)) or []
    live = [r for r in rows if (as_time(r["computed_at"]).date() - r["day"]).days <= 2]
    tickers = sorted({str(r["subject"]).split(":", 1)[1] for r in live})
    if not tickers:
        return {"rows": 0, "weeks": 0, "validated": False, "reason": "no live readings yet"}
    job = SubjectBoardJob(db, None)
    bars = await job._bars(tickers + ["SPY"], min(r["day"] for r in live) - timedelta(days=130))
    data = await asyncio.to_thread(subject_model.rows_from, live, bars, _spy(bars))
    return await asyncio.to_thread(subject_model.walk_forward, data)


__all__ = ["BOARD_KEY", "WIDE_BOARD_KEY", "SubjectBoardJob", "evaluate", "event_cells", "price_reading", "readings_for"]
