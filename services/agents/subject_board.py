"""The subject board (13 December 2026): which subjects have several independent kinds of data unusual at once.

Hourly. Stores one row per finished day, subject and kind (never overwritten), lists the subjects unusual in the last 24 hours,
records each one's first appearance and grades it against stocks that had just moved as much. It raises no alert and calls no
model: it runs beside the existing alerts until the grade says otherwise
(reports/Subject board pre-registration - 13 Dec.md). Once a week it also runs the model test and logs the result.
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import math
from datetime import date, datetime, time, timedelta, timezone
from typing import Any, Dict, List, Mapping, Optional, Sequence, Set, Tuple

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
from shared.utils.subject_links import PREFIX, subjects_of

logger = logging.getLogger("agent.subject_board")

INTERVAL_SEC = 3600
FIRST_RUN_DELAY_SEC = 240
BACKFILL_DAYS = 35
CONTROL_NAMES = 80
EVALUATE_EVERY_SEC = 7 * 86400
EVALUATED_KEY = "sentinel:subjects:evaluated"
GRADE_DAYS = 30
REENTRY_DAYS = 8                    # five sessions from the next open have run: no second entry for one episode before that
JUDGED_AT_SESSIONS = 60
BOARD_KEY = "sentinel:subjects:board"
BOARD_TTL_SEC = 6 * 3600

_EVENTS_SQL = """
    SELECT event_id, type, tags, primary_entity_id, primary_entity_type, anomaly_score, headline FROM events
    WHERE occurred_at >= $1 AND occurred_at < $2 AND type = ANY($3::text[])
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
_UNGRADED = """
    SELECT day, subject, entered_at, ratio_1 FROM subject_board
    WHERE ratio_5 IS NULL AND entered_at > $1 AND subject LIKE 'stock:%'
"""
_SAVE_GRADE = """
    UPDATE subject_board SET ratio_1 = $3, control_1 = $4, ratio_5 = $5, control_5 = $6, entry_day = $7
    WHERE day = $1 AND subject = $2
"""
_GRADED = "SELECT entry_day, ratio_1, control_1, ratio_5, control_5 FROM subject_board WHERE ratio_1 IS NOT NULL"
_BARS_SQL = "SELECT ticker, day, open, close FROM daily_bars WHERE ticker = ANY($1::text[]) AND day >= $2 ORDER BY ticker, day"
_TICKERS_SQL = "SELECT DISTINCT ticker FROM daily_bars WHERE day >= $1"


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
        if h["subject"] == sr.ALL:
            ran.setdefault(h["kind"], set()).add(h["day"])
        counts.setdefault((h["subject"], h["kind"]), {})[h["day"]] = int(h["events"])
    return [sr.reading(subject, kind, cell, day, ran.get(kind, set()), counts.get((subject, kind), {}))
            for (subject, kind), cell in cells.items()]


def price_reading(subject: str, series: grading.Series, spy: grading.Spy, today: date) -> Optional[sr.Reading]:
    """Where the last session's move ranks among the 60 before it; only a session of the last day or so counts."""
    days, opens, closes = series
    i = len(days) - 1
    if i < 1 or days[i] < today - timedelta(days=1):
        return None
    usual = usual_move(days, opens, closes, spy, i)
    moves = []
    for t in range(max(0, i - 60), i + 1):
        s = spy.get(days[t])
        if s and opens[t] and closes[t] and s[0] and s[1]:
            moves.append(abs(math.log(closes[t] / opens[t]) - math.log(s[1] / s[0])))
    if usual is None or len(moves) < 31:
        return None
    last, past = moves[-1], moves[:-1]
    bigger = sum(1 for m in past if m >= last)
    return sr.Reading(subject, "price", 1, 1, round(min(1.0, last / usual / 5), 3), round(usual, 5),
                      round(-math.log10((bigger + 0.5) / (len(past) + 1)), 2), len(past))


class SubjectBoardJob:
    def __init__(self, db: Any, redis: Any):
        self.db = db
        self.raw = getattr(redis, "raw", redis)

    async def run(self) -> None:
        await asyncio.sleep(FIRST_RUN_DELAY_SEC)
        while True:
            now = datetime.now(timezone.utc)
            for step, name in ((self.store_days, "days"), (self.board_now, "board"), (self.grade, "grade")):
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
        return name_index(company_names(aliases, set(aliases.values()))) if aliases else {}

    async def _cells(self, start: datetime, end: datetime, names: Mapping[str, str]) -> Dict[Tuple[str, str], sr.Cell]:
        rows = await self.db.query(_EVENTS_SQL, start, end, list(sr.GROUPS)) or []
        return await asyncio.to_thread(event_cells, rows, names)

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
            cells = await self._cells(start, start + timedelta(days=1), names)
            if not cells:
                continue
            history = await self.db.query(_HISTORY_SQL, day - timedelta(days=sr.BASELINE_DAYS), day) or []
            # One transaction: a day half written would count as done, and its missing kinds as not having run.
            await self.db.execute_many(_SAVE_READING, [
                (day, r.subject, r.kind, r.events, r.strong, r.top_score, r.expected, r.surprise, r.history)
                for r in readings_for(cells, day, history)])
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
        cells = await self._cells(now - timedelta(hours=24), now, await self._names())
        day = now.date()
        # The window is compared with the kind of day most of it covers: early on Saturday it holds Friday's events.
        covered = (now - timedelta(hours=12)).date()
        history = await self.db.query(_HISTORY_SQL, covered - timedelta(days=sr.BASELINE_DAYS), covered) or []
        readings = readings_for(cells, covered, history)
        flagged = {r.subject for r in readings if r.unusual and r.subject.split(":")[0] in ("stock", "market")}
        if flagged:
            bars = await self._bars([s.split(":", 1)[1] for s in flagged] + ["SPY"], day - timedelta(days=140))
            spy = _spy(bars)
            for subject in flagged:
                series = bars.get(subject.split(":", 1)[1])
                got = price_reading(subject, series, spy, day) if series else None
                if got:
                    readings.append(got)
        entries = sr.board(readings)
        listed = [sr.as_dict(e, cells) for e in entries]
        for e, item in zip(entries, listed):
            await self.db.execute(_SAVE_ENTRY, day, e.subject, now, list(e.groups), e.score, json.dumps(item["readings"]), REENTRY_DAYS)
        await self.raw.set(BOARD_KEY, json.dumps({"as_of": now.isoformat(), "subjects": listed}), ex=BOARD_TTL_SEC)
        return entries

    async def grade(self, now: datetime) -> int:
        """Fills in the move and the matched control for board entries whose sessions have passed."""
        rows = await self.db.query(_UNGRADED, now - timedelta(days=GRADE_DAYS)) or []
        if not rows:
            return 0
        since = now.date() - timedelta(days=GRADE_DAYS + 130)
        every = sorted(str(r["ticker"]) for r in await self.db.query(_TICKERS_SQL, now.date() - timedelta(days=7)) or [])
        sample = sorted(every, key=lambda t: hashlib.sha256(t.encode()).hexdigest())[:CONTROL_NAMES]
        wanted = {str(r["subject"]).split(":", 1)[1] for r in rows}
        bars = await self._bars(sorted(wanted | set(sample) | {"SPY"}), since)
        spy = _spy(bars)
        candidates = {t: bars[t] for t in sample if t in bars}
        filled = 0
        for r in rows:
            got = await asyncio.to_thread(_graded, str(r["subject"]).split(":", 1)[1], as_time(r["entered_at"]), bars, candidates, spy)
            if got and (got[2] is not None or r["ratio_1"] is None):
                await self.db.execute(_SAVE_GRADE, r["day"], r["subject"], *got)
                filled += 1
        if filled:
            graded = await self.db.query(_GRADED) or []
            one = [(g["entry_day"], g["ratio_1"], g["control_1"]) for g in graded if g["control_1"] is not None]
            five = [(g["entry_day"], g["ratio_5"], g["control_5"]) for g in graded
                    if g["ratio_5"] is not None and g["control_5"] is not None]
            # The registration judges this once, at JUDGED_AT_SESSIONS; earlier lines are progress, not a result.
            logger.info("Board grade after %d of %d sessions, 1 session: %s | 5 sessions: %s | %d without a control",
                        len({g["entry_day"] for g in graded}), JUDGED_AT_SESSIONS, grading.verdict(one), grading.verdict(five),
                        len(graded) - len(one))
        return filled


def _spy(bars: Mapping[str, grading.Series]) -> grading.Spy:
    days, opens, closes = bars.get("SPY", ([], [], []))
    return {d: (o, c) for d, o, c in zip(days, opens, closes)}


def _graded(ticker: str, at: datetime, bars: Mapping[str, grading.Series], candidates: Dict[str, grading.Series],
            spy: grading.Spy) -> Optional[Tuple[float, Optional[float], Optional[float], Optional[float], date]]:
    series = bars.get(ticker)
    prior = grading.prior_ratio(series, spy, at) if series else None
    if series is None or prior is None:
        return None
    one, five = (grading.outcome(series, spy, at, k) for k in grading.HORIZONS)
    if one is None:
        return None
    want = grading.bucket(prior)
    return (one, grading.control(candidates, spy, at, 1, want, ticker), five,
            grading.control(candidates, spy, at, 5, want, ticker) if five is not None else None,
            series[0][entry_session(series[0], at)])


async def evaluate(db: Any) -> Dict[str, Any]:
    """The learned model against "it moved yesterday", on days whose readings were stored as they happened."""
    rows = await db.query("SELECT day, subject, kind, events, surprise, computed_at FROM subject_readings "
                          "WHERE subject LIKE 'stock:%'") or []
    live = [r for r in rows if (as_time(r["computed_at"]).date() - r["day"]).days <= 2]
    tickers = sorted({str(r["subject"]).split(":", 1)[1] for r in live})
    if not tickers:
        return {"rows": 0, "weeks": 0, "validated": False, "reason": "no live readings yet"}
    job = SubjectBoardJob(db, None)
    bars = await job._bars(tickers + ["SPY"], min(r["day"] for r in live) - timedelta(days=130))
    data = await asyncio.to_thread(subject_model.rows_from, live, bars, _spy(bars))
    return await asyncio.to_thread(subject_model.walk_forward, data)


__all__ = ["BOARD_KEY", "SubjectBoardJob", "evaluate", "event_cells", "price_reading", "readings_for"]
