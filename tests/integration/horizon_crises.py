"""Crises that unfold over minutes, days and weeks, built as the live enrichers build them, through the shipped rules.

The same-day replay (daily_crises.py) asks whether anything is said. These cases run each crisis through one store across its whole
span, as the live correlator would, and ask four things of every stock a case is about: whether an alert named it, how long after
its first sharp move, the oldest evidence any alert used, and the tiers. Written 17 Dec 2026; pass marks and the expected results
were fixed before the replay, in reports/Horizon crisis replays pre-registration - 17 Dec.md.

Dates and moves are the real ones, rounded to the percent. Times are UTC; a US session runs 14:30 to 21:00.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Callable, Dict, List, Optional, Sequence, Tuple

from tests.integration.daily_crises import (
    DAY, HOUR, Said, _candle, _coin, _eps, _filing, _fund, _liq, _macro, _radar, _wire, replay_said,
)
from tests.integration.market_scenarios import Beat

NEW_RULES = ("rule_trial_peer_contagion", "rule_trial_second_leg")


@dataclass
class Horizon:
    name: str
    horizon: str                      # "minutes", "days", "weeks" or "control"
    when: str
    mess: str
    beats: Sequence[Beat]
    tickers: Tuple[str, ...] = field(default_factory=tuple)
    quiet: bool = False               # True: neither new rule may say anything here
    # The case's real last moment (18 Dec 2026). Replayed on its own calendar, so a weekend falls where it fell; None replays it
    # to end at daily_crises.REPLAY_END, as the controls written in relative time do.
    end: Optional[datetime] = None


def _clock(end: str) -> Callable[[str, float], float]:
    """at(day, hour) -> minutes before the case's last moment, so beats are written on the real calendar."""
    last = datetime.fromisoformat(end).replace(tzinfo=timezone.utc)

    def at(day: str, hour: float) -> float:
        then = datetime.fromisoformat(day).replace(tzinfo=timezone.utc).timestamp() + hour * 3600.0
        return (last.timestamp() - then) / 60.0
    at.end = last  # type: ignore[attr-defined]
    return at


def _flash_crash() -> Horizon:
    at = _clock("2025-10-11T02:00")
    return Horizon("crypto flash crash on a tariff threat", "minutes", "10 Oct 2025",
                   "a post in the session; stocks fall by the close, crypto's forced selling comes hours later", [
        _wire("Trump threatens 100% tariffs on China over rare earth export curbs", at("2025-10-10", 14.95)),
        _fund("QQQ", at("2025-10-10", 20.0), -3.5),
        _fund("SPY", at("2025-10-10", 20.0), -2.7),
        _coin("BTC", at("2025-10-10", 21.5), -8.0),
        _liq("BTC", at("2025-10-10", 21.25), 900.0),
        _coin("ETH", at("2025-10-10", 21.5), -13.0),
    ], tickers=("BTCUSDT",), end=at.end)


def _guidance_on_the_call() -> Horizon:
    at = _clock("2024-02-29T16:00")
    return Horizon("guidance cut during the earnings call", "minutes", "28 Feb 2024",
                   "earnings beat; the outlook and the chief executive's exit sink it after hours, the open follows", [
        _eps("SNOW", at("2024-02-28", 21.1), 94.0),
        _wire("Snowflake CEO Frank Slootman to retire; product revenue forecast misses estimates", at("2024-02-28", 21.2), orgs=("Snowflake",)),
        _candle("SNOW", at("2024-02-28", 21.7), -12.0),
        _radar("SNOW", at("2024-02-29", 14.75), -18.0),
    ], tickers=("SNOW",), end=at.end)


def _hacked_wire() -> Horizon:
    at = _clock("2013-04-23T18:00")
    return Horizon("hacked news account reports blasts", "minutes", "23 Apr 2013",
                   "a false wire; the index fell 1% and recovered inside minutes, under the market watch's bar of about 2.5%", [
        _wire("Breaking: Two Explosions in the White House and Barack Obama is injured", at("2013-04-23", 17.12)),
        _wire("AP says its Twitter account was hacked; White House report false", at("2013-04-23", 17.25)),
    ], quiet=True, end=at.end)


def _fake_image() -> Horizon:
    at = _clock("2023-05-22T15:00")
    return Horizon("fake image of a blast near the Pentagon", "minutes", "22 May 2023",
                   "a generated picture shared by verified accounts; the index dipped 0.3%, which the market watch does not report", [
        _wire("Explosion reported near Pentagon, image shows smoke", at("2023-05-22", 14.1)),
        _wire("Arlington fire department says no explosion near the Pentagon", at("2023-05-22", 14.4)),
    ], quiet=True, end=at.end)


def _bank_run() -> Horizon:
    at = _clock("2023-03-13T21:00")
    return Horizon("regional bank run", "days", "8-13 Mar 2023", "the share sale, the closure, a weekend, then the peers", [
        _filing("SIVB", at("2023-03-08", 21.5), "8-K", "strategic actions update", "item:8.01"),
        _wire("SVB Financial launches $2.25 billion share sale after bond losses", at("2023-03-08", 22.0), orgs=("SVB Financial",)),
        _radar("SIVB", at("2023-03-09", 15.0), -60.0),
        _radar("FRC", at("2023-03-09", 17.0), -17.0),
        _radar("SBNY", at("2023-03-09", 17.5), -12.0),
        _wire("Regulators close Silicon Valley Bank", at("2023-03-10", 16.0), orgs=("Silicon Valley Bank",)),
        _radar("FRC", at("2023-03-10", 15.0), -15.0),
        _wire("Regulators close Signature Bank; depositors to be made whole", at("2023-03-12", 22.0), orgs=("Signature Bank",)),
        _radar("FRC", at("2023-03-13", 14.6), -62.0),
        _radar("WAL", at("2023-03-13", 15.0), -47.0),
        _radar("PACW", at("2023-03-13", 15.25), -21.0),
        _radar("ZION", at("2023-03-13", 15.5), -26.0),
    ], tickers=("SIVB", "FRC", "SBNY", "WAL", "PACW", "ZION"), end=at.end)


def _credit_suisse() -> Horizon:
    at = _clock("2023-03-24T21:00")
    return Horizon("Credit Suisse's last week", "days", "14-24 Mar 2023", "a weak report, a backer's refusal, a rescue, then a peer", [
        _wire("Credit Suisse finds material weaknesses in financial reporting", at("2023-03-14", 7.0), orgs=("Credit Suisse",)),
        _wire("Saudi National Bank rules out more Credit Suisse funding", at("2023-03-15", 9.0), orgs=("Saudi National Bank", "Credit Suisse")),
        _radar("CS", at("2023-03-15", 14.6), -24.0),
        _radar("CS", at("2023-03-16", 14.6), 19.0),
        _radar("CS", at("2023-03-17", 15.0), -8.0),
        _wire("UBS agrees to buy Credit Suisse for 3 billion francs", at("2023-03-19", 18.0), orgs=("UBS", "Credit Suisse")),
        _radar("CS", at("2023-03-20", 14.6), -55.0),
        _radar("DB", at("2023-03-24", 14.6), -9.0),
    ], tickers=("CS", "DB"), end=at.end)


def _carry_unwind() -> Horizon:
    at = _clock("2024-08-05T21:00")
    return Horizon("yen carry trade unwinds", "days", "31 Jul - 5 Aug 2024", "a rate rise abroad, a weak jobs report, then a Monday rout", [
        _wire("Bank of Japan raises rates to 0.25% and plans to halve bond buying", at("2024-07-31", 4.0)),
        _wire("Intel to cut 15% of jobs and suspend dividend", at("2024-08-01", 20.5), orgs=("Intel",)),
        _radar("INTC", at("2024-08-02", 14.6), -26.0),
        _macro("PAYEMS", at("2024-08-02", 12.5), -35.0, "US payrolls rise 114,000, below forecasts; unemployment rises to 4.3%"),
        _coin("BTC", at("2024-08-05", 1.0), -9.0),
        _coin("ETH", at("2024-08-05", 2.0), -15.0),
        _fund("SPY", at("2024-08-05", 20.0), -3.0),
        _fund("VIXY", at("2024-08-05", 14.6), 40.0),
    ], tickers=("INTC",), end=at.end)


def _crowdstrike() -> Horizon:
    at = _clock("2024-07-22T21:00")
    return Horizon("faulty update, second day", "days", "19-22 Jul 2024", "the outage, the fall, a weekend of cancellations, a second fall", [
        _wire("Faulty CrowdStrike update crashes Windows computers worldwide", at("2024-07-19", 6.0), orgs=("CrowdStrike",)),
        _radar("CRWD", at("2024-07-19", 14.6), -11.0),
        _wire("Delta cancels more flights as CrowdStrike outage lingers", at("2024-07-21", 15.0), orgs=("Delta Air Lines", "CrowdStrike")),
        _radar("CRWD", at("2024-07-22", 14.6), -13.0),
    ], tickers=("CRWD",), end=at.end)


def _squeeze() -> Horizon:
    at = _clock("2021-01-27T21:00")
    return Horizon("short squeeze", "days", "22-27 Jan 2021", "forum-driven buying; every move is up", [
        _radar("GME", at("2021-01-22", 15.0), 51.0),
        _radar("GME", at("2021-01-25", 15.0), 18.0),
        _radar("GME", at("2021-01-26", 15.0), 93.0),
        _radar("GME", at("2021-01-27", 15.0), 135.0),
        _radar("AMC", at("2021-01-27", 15.0), 301.0),
    ], tickers=("GME", "AMC"), end=at.end)


def _first_republic() -> Horizon:
    at = _clock("2023-05-01T21:00")
    return Horizon("First Republic, seven weeks", "weeks", "9 Mar - 1 May 2023", "falls over two weeks, a rescue, a quiet month, then results", [
        _radar("FRC", at("2023-03-09", 17.0), -17.0),
        _radar("FRC", at("2023-03-10", 15.0), -15.0),
        _radar("FRC", at("2023-03-13", 14.6), -62.0),
        _wire("Big banks deposit $30 billion in First Republic", at("2023-03-16", 17.0), orgs=("First Republic",)),
        _radar("FRC", at("2023-03-17", 15.0), -33.0),
        _radar("FRC", at("2023-03-20", 15.0), -47.0),
        _wire("First Republic says deposits fell more than $100 billion in the first quarter", at("2023-04-24", 20.5), orgs=("First Republic",)),
        _radar("FRC", at("2023-04-25", 14.6), -49.0),
        _radar("FRC", at("2023-04-26", 15.0), -30.0),
        _radar("FRC", at("2023-04-28", 15.0), -43.0),
        _wire("Regulators seize First Republic and sell it to JPMorgan Chase", at("2023-05-01", 8.0), orgs=("First Republic", "JPMorgan Chase")),
    ], tickers=("FRC",), end=at.end)


def _super_micro() -> Horizon:
    at = _clock("2024-10-30T21:00")
    return Horizon("Super Micro, two months", "weeks", "27 Aug - 30 Oct 2024", "a short report, a late filing, a probe, the auditor quits", [
        _wire("Hindenburg Research discloses short position in Super Micro", at("2024-08-27", 13.0), orgs=("Super Micro",)),
        _filing("SMCI", at("2024-08-28", 12.0), "NT 10-K", "late annual report"),
        _radar("SMCI", at("2024-08-28", 14.6), -19.0),
        _wire("Justice Department probes Super Micro Computer, WSJ reports", at("2024-09-26", 15.0), orgs=("Super Micro Computer",)),
        _radar("SMCI", at("2024-09-26", 15.5), -12.0),
        _filing("SMCI", at("2024-10-30", 13.0), "8-K", "change in auditor", "item:4.01"),
        _radar("SMCI", at("2024-10-30", 14.6), -33.0),
    ], tickers=("SMCI",), end=at.end)


def _silvergate() -> Horizon:
    at = _clock("2023-03-09T21:00")
    return Horizon("Silvergate, nine weeks", "weeks", "5 Jan - 9 Mar 2023", "a deposit run, a late filing eight weeks on, then wind-down", [
        _radar("SI", at("2023-01-05", 15.0), -43.0),
        _filing("SI", at("2023-03-01", 21.5), "NT 10-K", "late annual report"),
        _radar("SI", at("2023-03-02", 14.6), -58.0),
        _wire("Silvergate to wind down operations and liquidate bank", at("2023-03-08", 21.5), orgs=("Silvergate",)),
        _radar("SI", at("2023-03-09", 14.6), -42.0),
    ], tickers=("SI",), end=at.end)


def _boeing() -> Horizon:
    at = _clock("2024-03-11T21:00")
    return Horizon("Boeing, a slow story", "weeks", "5 Jan - 11 Mar 2024", "one sharp fall, then two months of smaller ones", [
        _wire("Alaska Airlines grounds 737 MAX 9 jets after door panel blows out", at("2024-01-06", 4.0), orgs=("Alaska Airlines", "Boeing")),
        _radar("BA", at("2024-01-08", 14.6), -8.0),
        _wire("FAA bars Boeing from expanding 737 MAX production", at("2024-01-24", 22.0), orgs=("Boeing",)),
        _radar("BA", at("2024-01-25", 15.0), -6.0),
        _radar("BA", at("2024-03-11", 15.0), -4.0),
    ], tickers=("BA",), end=at.end)


# ── Controls: what the two new rules must leave alone ──────────────────────────────────────────────────────────────────────
def _controls() -> List[Horizon]:
    return [
        Horizon("peers rise together", "control", "any week", "two chip makers up 9-10% a day apart", [
            _radar("NVDA", 2 * DAY, 9.0),
            _radar("AVGO", 1 * DAY, 10.0),
        ], quiet=True),
        Horizon("two unrelated stocks fall on one day", "control", "any day", "a retailer and a software firm, not on each other's lists", [
            _radar("TGT", 4 * HOUR, -10.0),
            _radar("CRWD", 3 * HOUR, -9.0),
        ], quiet=True),
        Horizon("one fall told by repeated candles", "control", "any day", "a falling morning sends a candle every half hour", [
            _candle("SNOW", 6 * HOUR, -9.0),
            _candle("SNOW", 5.5 * HOUR, -10.0),
            _candle("SNOW", 5 * HOUR, -11.0),
            _radar("SNOW", 4 * HOUR, -12.0),
        ], quiet=True),
        Horizon("two falls seven weeks apart", "control", "any quarter", "the same stock, past the six-week look-back", [
            _radar("TGT", 50 * DAY, -10.0),
            _radar("TGT", 1 * DAY, -10.0),
        ], quiet=True),
    ]


HORIZONS: List[Horizon] = [
    _flash_crash(), _guidance_on_the_call(), _hacked_wire(), _fake_image(),
    _bank_run(), _credit_suisse(), _carry_unwind(), _crowdstrike(), _squeeze(),
    _first_republic(), _super_micro(), _silvergate(), _boeing(),
    *_controls(),
]


@dataclass(frozen=True)
class Coverage:
    """What the platform said about one stock across one case."""
    ticker: str
    said: bool
    first_move_hours_ago: Optional[float]   # its first sharp (8%+) move, in hours before the case's end
    lag_hours: Optional[float]               # from that move to the first alert naming it
    oldest_evidence_hours: float             # the oldest evidence any alert on it used
    tiers: Tuple[str, ...]
    rules: Tuple[str, ...]


def coverage(case: Horizon, said: Sequence[Said]) -> Dict[str, Coverage]:
    out: Dict[str, Coverage] = {}
    for t in case.tickers:
        mine = [s for s in said if str(s.entity or "").upper() == t]
        moves = [b.minutes_before / HOUR for b in case.beats
                 if b.entity_id == t and b.move_pct is not None and abs(b.move_pct) >= 8.0]
        first = max(moves) if moves else None
        first_alert = max((s.hours_ago for s in mine), default=None)
        out[t] = Coverage(
            t, bool(mine), first,
            None if first is None or first_alert is None else round(first - first_alert, 2),
            max((s.evidence_hours for s in mine), default=0.0),
            tuple(sorted({s.tier for s in mine})),
            tuple(sorted({s.rule_id for s in mine})),
        )
    return out


async def run(case: Horizon) -> Tuple[List[Said], Dict[str, Coverage]]:
    said = await replay_said(case.beats, end=case.end)
    return said, coverage(case, said)


def new_rule_calls(said: Sequence[Said]) -> List[Tuple[str, Optional[str], float, float]]:
    """(rule, stock, hours before the end, age of the oldest evidence) for each new-rule alert."""
    return [(s.rule_id, s.entity, s.hours_ago, s.evidence_hours) for s in said if s.rule_id in NEW_RULES]


__all__ = ["Coverage", "DAY", "HORIZONS", "Horizon", "NEW_RULES", "coverage", "new_rule_calls", "run"]
