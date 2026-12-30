"""Where each alert rule's trial stands, from its alerts, its hand checks and the nightly counts (24 Dec 2026). Pure: rows in, one dict a trial out.

A trial can fail at any time and pass only once its evidence is complete, because stopping early on success lets a weak rule through. The
sample is the FIRST evidence after the count began, never the latest, so nobody can wait for a good stretch."""
from __future__ import annotations

import math
from collections import Counter
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

from shared.utils import code_version, producer_grades as pg, rule_placebo
from shared.utils import trial_register as reg
from shared.utils.bar_holes import NY, is_trading_day
from shared.utils.trial_register import Trial

RELEASE_WINDOW_H = 6


def when(value: Any) -> datetime:
    at = value if isinstance(value, datetime) else datetime.fromisoformat(str(value).replace("Z", "+00:00"))      # the store returns times as text
    return at if at.tzinfo else at.replace(tzinfo=timezone.utc)


def ny_day(value: Any) -> date:
    return when(value).astimezone(NY).date()


def sessions_since(start: datetime, now: datetime) -> List[date]:
    """Whole US sessions after the count began: not the day it began on, and not today."""
    day, end, out = ny_day(start) + timedelta(days=1), ny_day(now), []
    while day < end:
        if is_trading_day(day):
            out.append(day)
        day += timedelta(days=1)
    return out


def _conditions(row: Mapping[str, Any], trial: Trial) -> Optional[Tuple[Optional[str], frozenset]]:
    """What decided this alert, as far as this trial cares: its rule text and the switches named for it. None: raised before stamps."""
    stamp = row.get("code_version")
    if not stamp:
        return None
    on = set(str(row.get("code_settings") or "").split(","))
    return code_version.split(str(stamp))[1], frozenset(s for s in trial.switches if s in on)


def current_alerts(trial: Trial, rows: Iterable[Mapping[str, Any]]) -> Tuple[List[Mapping[str, Any]], Optional[datetime]]:
    """(the alerts that count, when an unrecorded change was seen). A change of rule text or switch that nobody recorded restarts the count
    by itself: only alerts since the last differing one are kept."""
    kept = sorted((r for r in rows if when(r["detected_at"]) >= trial.counts_from), key=lambda r: (when(r["detected_at"]), str(r["correlation_id"])))
    seen = [(i, c) for i, c in ((i, _conditions(r, trial)) for i, r in enumerate(kept)) if c is not None]
    if not seen:
        return kept, None
    now = seen[-1][1]
    differ = [i for i, c in seen if c != now]
    if not differ:
        return kept, None
    kept = kept[differ[-1] + 1:]
    return kept, when(kept[0]["detected_at"])


def link_sample(trial: Trial, alerts: Sequence[Mapping[str, Any]]) -> List[Mapping[str, Any]]:
    """The first alerts, at most MAX_PER_DAY from one New York day; every alert for an alarm."""
    if trial.kind == "alarm":
        return list(alerts)
    per_day: Counter = Counter()
    out = []
    for row in alerts:
        day = ny_day(row["detected_at"])
        if per_day[day] < reg.MAX_PER_DAY and len(out) < trial.sample:
            per_day[day] += 1
            out.append(row)
    return out


def load_reading(limit: int, days_of_alerts: Iterable[date], sessions: Sequence[date]) -> Dict[str, Any]:
    """The load mark: alerts in a median session over the first LOAD_SESSIONS. Lost as soon as more than half of all of them are over."""
    window = list(sessions)[:reg.LOAD_SESSIONS]
    per_day = Counter(days_of_alerts)
    counts = sorted(per_day[d] for d in window)
    n = len(counts)
    median = None if not n else (counts[n // 2] if n % 2 else (counts[n // 2 - 1] + counts[n // 2]) / 2)
    full = n >= reg.LOAD_SESSIONS
    lost = sum(c > limit for c in counts) > reg.LOAD_SESSIONS / 2 or bool(full and median is not None and median > limit)
    return {"limit": limit, "median": median, "sessions": n, "needed": reg.LOAD_SESSIONS, "full": full, "lost": lost}


def price_reading(rows: Iterable[Tuple[str, datetime, Optional[float]]], baseline: Iterable[Tuple[str, Optional[float]]], min_base: int = 3,
                  need_days: int = reg.PRICE_DAYS, paired_by_day: bool = False) -> Dict[str, Any]:
    """One price trial. `rows`: (ticker, alert time, move over the next session against the stock's usual). The sample ends with the day on
    which both counts are reached, and nothing about the result is given before that. `paired_by_day`: each day also counts once when the
    alerts are compared with the same stocks' headline days; alerts from one busy day rise and fall together."""
    base = [(t, b) for t, b in baseline if b is not None and math.isfinite(b)]
    names = Counter(t for t, _ in base)
    graded = sorted(((ny_day(at), t, r) for t, at, r in rows if r is not None and math.isfinite(r) and names[t] >= min_base), key=lambda x: (x[0], x[1]))
    days = sorted({d for d, _, _ in graded})
    out: Dict[str, Any] = {"alerts": len(graded), "days": len(days), "complete": False}
    end = next((d for i, d in enumerate(days) if i + 1 >= need_days and sum(x[0] <= d for x in graded) >= reg.PRICE_ALERTS), None)
    if end is None:
        return out
    sample = [x for x in graded if x[0] <= end]
    paired = pg.paired_lift_table([("t", t, r) for _, t, r in sample], base)[0]
    by_day = pg.clustered_ratio_table([("t", t, d.isoformat(), r) for d, t, r in sample], min_days=need_days)[0]
    beats = paired["verdict"] == "beats a headline"
    if paired_by_day:
        usual = {t: sum(b for u, b in base if u == t) / names[t] for t in {t for _, t, _ in sample}}
        gap_rows = pg.clustered_ratio_table(
            [("t", t, d.isoformat(), (r / usual[t]) if usual[t] > 0 else None) for d, t, r in sample],
            min_days=need_days,
        )
        beats = beats and bool(gap_rows) and gap_rows[0]["verdict"] == "moves more"
    return {"alerts": len(sample), "days": len({d for d, _, _ in sample}), "complete": True, "lift": paired["lift"], "verdict": paired["verdict"],
            "by_day_verdict": by_day["verdict"], "by_day_t": by_day["t"],
            "passed": beats and by_day["verdict"] == "moves more"}


def timing_reading(trial: Trial, rows: Iterable[Mapping[str, Any]]) -> Dict[str, Any]:
    """The nightly counts since the trial's count began, read once: at the first day with enough days and enough one-sided matches."""
    start = ny_day(trial.counts_from)
    mine = sorted((r for r in rows if r["rule_id"] == trial.rule_id and _as_day(r["day"]) > start), key=lambda r: str(r["day"]))
    used: List[Mapping[str, Any]] = []
    got: Dict[str, Any] = {}
    one_sided = 0
    for row in mine:
        used.append(row)
        got = rule_placebo.summary(used)[0]
        one_sided = got["matched"] + got["matched_placebo"] - 2 * got["matched_both"]
        if len(used) >= reg.TIMING_DAYS and one_sided >= reg.TIMING_ONE_SIDED:
            ratio = got["matched"] / got["matched_placebo"] if got["matched_placebo"] else math.inf
            real, earlier = got["matched"] - got["matched_both"], got["matched_placebo"] - got["matched_both"]
            passed = ratio >= reg.TIMING_RATIO and rule_placebo.one_sided_p(real, earlier) <= reg.TIMING_P
            return {"days": len(used), "one_sided": one_sided, "complete": True, "times_chance": got["times_chance"], "p": got["p"], "passed": passed}
    return {"days": len(used), "one_sided": one_sided, "complete": False}


def _as_day(value: Any) -> date:
    return value if isinstance(value, date) and not isinstance(value, datetime) else date.fromisoformat(str(value)[:10])


def release_reading(market_days: Iterable[Any], releases: Iterable[Any], sessions: Sequence[date]) -> Dict[str, Any]:
    """Market-day events with a release in the six hours before, against all sessions with a release from 08:00 to 16:00 New York. Read at
    LOAD_SESSIONS sessions with RELEASE_MIN_EVENTS events, else at CAP_SESSIONS, as registered. One market day is one event, however many
    funds moved."""
    times = sorted({when(r) for r in releases})
    first: Dict[date, datetime] = {}
    for at in sorted(when(m) for m in market_days):
        first.setdefault(at.astimezone(NY).date(), at)

    def read(window: Sequence[date]) -> Dict[str, Any]:
        events = [first[d] for d in window if d in first]
        after = sum(any(timedelta(0) <= at - r <= timedelta(hours=RELEASE_WINDOW_H) for r in times) for at in events)
        local = [r.astimezone(NY) for r in times]
        with_release = {r.date() for r in local if 8 <= r.hour < 16}
        usual = sum(d in with_release for d in window) / len(window) if window else 0.0
        share = after / len(events) if events else 0.0
        ratio = share / usual if usual else None
        return {"events": len(events), "after_release": after, "share_pct": round(100 * share), "usual_pct": round(100 * usual),
                "ratio": None if ratio is None else round(ratio, 2), "passed": ratio is not None and ratio >= reg.RELEASE_RATIO}

    for n in (reg.LOAD_SESSIONS, reg.CAP_SESSIONS):
        if len(sessions) >= n:
            got = read(list(sessions)[:n])
            if got["events"] >= reg.RELEASE_MIN_EVENTS:
                return {**got, "complete": True}
    return {"events": sum(d in first for d in sessions), "complete": False}


def progress(trial: Trial, rows_by_rule: Mapping[str, Sequence[Mapping[str, Any]]], checks: Mapping[str, Mapping[str, Any]], now: datetime,
             reading: Optional[Mapping[str, Any]] = None, stored: Iterable[Mapping[str, Any]] = ()) -> Dict[str, Any]:
    """One trial's row. `rows_by_rule`: stored alerts by rule id. `checks`: hand checks by alert id. `reading`: the price, timing or release
    reading. `stored`: results already read for this rule; one read for this count stands whatever the data says now."""
    if trial.paused:                                  # nothing raised, counted or decided meanwhile is evidence
        rows_by_rule, reading, stored = {}, None, ()
    alerts, changed = current_alerts(trial, rows_by_rule.get(trial.rule_id, ()))
    start = changed or trial.counts_from
    sessions = [] if trial.paused else sessions_since(start, now)
    sample = link_sample(trial, alerts) if trial.kind in ("link", "alarm") else []
    verdicts = [checks[str(r["correlation_id"])]["verdict"] for r in sample if str(r["correlation_id"]) in checks]
    right, wrong = verdicts.count("right"), verdicts.count("wrong")
    # Another rule in the same load mark is counted from this trial's own start.
    loads = [ny_day(r["detected_at"]) for rule in (trial.load_with or (trial.rule_id,)) for r in rows_by_rule.get(rule, ())
             if when(r["detected_at"]) >= start]
    load = None if trial.kind == "alarm" else load_reading(trial.load, loads, sessions)
    reading = dict(reading or {})
    if changed:                                       # it was counted from the recorded start, so it mixes two versions
        reading = {"complete": False}
    codes = {code_version.split(str(r["code_version"]))[0] for r in alerts if r.get("code_version")}

    status, why = "collecting", ""
    if trial.paused:
        status, why = "paused", trial.paused
    elif trial.kind == "alarm":
        status = "failed" if wrong >= reg.FALSE_ALARMS else "watching"
        why = f"{wrong} false alarms" if status == "failed" else ""
    elif trial.kind == "link" and wrong > trial.sample - trial.need:
        status, why = "failed", f"{wrong} of {len(verdicts)} checked alerts were wrong; {trial.need} of {trial.sample} had to be right"
    elif load is not None and load["lost"]:
        status, why = "failed", f"more than {trial.load} alerts in a median session"
    else:
        complete = len(verdicts) >= trial.sample if trial.kind == "link" else bool(reading.get("complete"))
        gathered = len(sample) >= trial.sample if trial.kind == "link" else complete
        if complete and trial.kind != "link" and not reading["passed"]:
            status, why = "failed", "the counts did not reach the mark"
        elif complete and load is not None and load["full"]:
            status = "passed"
        elif not gathered and len(sessions) >= reg.CAP_SESSIONS:
            status, why = "too_rare", f"still short of evidence after {reg.CAP_SESSIONS} sessions"

    earlier_fail = False
    for old in stored:
        if when(old["counts_from"]) == start:
            status, why = str(old["status"]), str(old.get("why") or "")
        elif old["status"] == "failed":
            earlier_fail = True
    return {
        "rule_id": trial.rule_id, "title": trial.title, "kind": trial.kind, "right_if": trial.right_if, "source": trial.source,
        "status": status, "why": why, "counts_from": start.isoformat(), "restarts": len(trial.restarts),
        "last_restart": trial.restarts[-1].why if trial.restarts and not changed else None,
        "unrecorded_change": changed is not None, "unsettled": len(trial.restarts) >= reg.UNSETTLED_RESTARTS, "failed_before": earlier_fail,
        "alerts": len(alerts), "code_versions": len(codes), "sessions": len(sessions), "cap": None if trial.kind == "alarm" else reg.CAP_SESSIONS,
        "sampled": len(sample), "checked": len(verdicts), "right": right, "wrong": wrong, "need": trial.need if trial.kind == "link" else None,
        "sample": trial.sample if trial.kind == "link" else None, "load": load, "reading": reading or None,
    }


FINAL = ("passed", "failed", "too_rare")

__all__ = ["FINAL", "current_alerts", "link_sample", "load_reading", "ny_day", "price_reading", "progress", "release_reading", "sessions_since",
           "timing_reading", "when"]
