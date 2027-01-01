"""Every alert rule on trial: what it claims, what would pass it, and when its count began (24 Dec 2026).

A trial is read once, when it has enough evidence from the code now running, instead of on a date. The reasons and each pass mark are in
"reports/Trial register - 24 Dec.md". Nothing here switches a rule on or off, and nothing that trades reads it.

When a change alters which alerts a rule raises, or the evidence attached to them, add a Restart with the time it went live and one line on
why, decided WITHOUT looking at the trial's results. tests/test_trial_tracking.py fails when a rule's own text changes and `rule_text` here
does not, so that decision cannot be skipped. A rule changed because it was failing is a new trial under a new rule id."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Dict, Literal, Tuple

from shared.utils import correlation_switches as sw

# link    two events belong together: 20 alerts checked by hand, at most MAX_PER_DAY from one day
# timing  the two events meet more often than a week earlier: the nightly counts (rule_placebo_daily)
# release market days follow economic releases more often than ordinary days do
# price   the stock then moves more: PRICE_ALERTS graded over PRICE_DAYS separate days
# alarm   rare and serious: every alert checked, no deadline
Kind = Literal["link", "timing", "release", "price", "alarm"]

MAX_PER_DAY = 2
LINK_SAMPLE = 20
LOAD_SESSIONS = 20
CAP_SESSIONS = 60              # a trial still short of evidence then is too rare to judge; alarms have no cap
PRICE_ALERTS = 50
PRICE_DAYS = 10
PRICE_DAYS_LONG = 40           # 26 Dec 2026: ten days miss a rule whose stocks really move 25% more in more than half of trials
TIMING_DAYS = 10
TIMING_ONE_SIDED = 20          # matches on one side only, below which the sign test says nothing
TIMING_RATIO = 1.5
TIMING_P = 0.00135             # three standard errors, one-sided, as registered on 1 Dec 2026
RELEASE_MIN_EVENTS = 4
RELEASE_RATIO = 1.5
FALSE_ALARMS = 2               # an alarm rule fails at this many
UNSETTLED_RESTARTS = 3         # its inputs are not stable enough to test: the owner decides


@dataclass(frozen=True)
class Restart:
    at: datetime
    why: str


@dataclass(frozen=True)
class Trial:
    rule_id: str
    title: str
    kind: Kind
    right_if: str                              # what a checker must confirm, or what the counts must show
    started: datetime
    rule_text: str                             # the rule half of code_version.of_rule
    source: str                                # where the mark was registered
    need: int = 0                              # right answers wanted out of `sample` (link only)
    sample: int = LINK_SAMPLE
    days: int = PRICE_DAYS                     # separate days of graded alerts wanted (price only)
    paired_by_day: bool = False                # the comparison with headline days counts each day once too (price only)
    load: int = 10                             # a median session may raise at most this many
    load_with: Tuple[str, ...] = ()            # other rules counted in the same load mark
    switches: Tuple[str, ...] = ()             # switches that change its alerts: turning one starts the count again
    restarts: Tuple[Restart, ...] = ()
    paused: str = ""                           # why it gathers no evidence now; ending a pause needs a Restart

    @property
    def counts_from(self) -> datetime:
        return max([self.started, *(r.at for r in self.restarts)])


def _utc(*parts: int) -> datetime:
    return datetime(*parts, tzinfo=timezone.utc)      # type: ignore[misc]


DEC_1, DEC_13, DEC_16, DEC_17 = _utc(2026, 12, 1), _utc(2026, 12, 13), _utc(2026, 12, 16), _utc(2026, 12, 17)
# The nightly counts of matches against a week earlier did not exist before this deploy.
COUNTS_BEGAN = _utc(2026, 12, 24, 5, 57)
# Three deploys in three days changed these alerts. One count begins after the last of them, before the session of Monday 28 December. If
# that deploy slips past this time, move it.
ROUND_2 = Restart(_utc(2026, 12, 27, 12), "the fixes of 24 Dec and every switch turned on before this time")
# With VESSEL_FACTS_FROM_GRAPH on, a ship the graph knows as a tanker makes a ship-to-ship transfer reportable, so this rule has more to fire on. The
# stamp on an alert holds the correlation switches only, so this restart cannot be found from it.
SHIP_FACTS = Restart(ROUND_2.at, "VESSEL_FACTS_FROM_GRAPH: more ship-to-ship transfers are reported")

# The changes held for the December agent read went live over the New Year closure, together with OFAC_RECENT_ACTIONS. False Target and Federal Register
# names leave the headlines, and OFAC's notices join them. THE GO-LIVE TIME IS THIS ONE VALUE: it must not be earlier than the moment the last of the
# services runs the new code. If the deploy slips past it, move it.
NEW_YEAR = Restart(_utc(2027, 1, 3, 12), "headlines no longer read a sales target as Target, nor a Federal Register phrase as a stock; OFAC notices are read again")
# These three read headlines by country, commodity or coin, so only the OFAC notices reach them.
OFAC_NOTICES = Restart(NEW_YEAR.at, "OFAC_RECENT_ACTIONS: OFAC notices are read again")

# The eleven switches of the second log check, approved by the owner on 31 Dec 2026, 23:30 UTC, go on together. THEIR GO-LIVE TIME IS THIS ONE VALUE. It is
# the New Year update's time, so rule_development_with_activity and the headline trials (INDEX_AND_VISA_NEED_CONTEXT) are restarted once, by that one. If
# these switches go on after it, move this value and add LOG_CHECK_2 to every trial of LOG_CHECK_2_READS: tests/test_trial_tracking.py says so. The
# comparisons of scenario prompts start again then too (stock_section_trial.py). Chosen without looking at any result.
#
# The January batch goes on before the same moment, so that it costs no trial a restart of its own: BIG_BETS_JOINED and EXPIRED_BETS_SET_OFF_NOTHING change
# what the betting-odds trial reads, and the batch's wording reaches scenario prompts. If any of its switches go on after this time, it needs its own
# Restart on rule_trial_asset_move_with_odds. That would be its third, where the owner decides, and COUNTS_FROM in stock_section_trial.py would move too.
LOG_CHECK_2 = Restart(_utc(2027, 1, 3, 12), "BIG_BETS_NEED_MONEY and BIG_BETS_JOINED: a bet of a few dollars no longer counts as unusual, and small trades on "
                                            "one side count as one order")
LOG_CHECK_2_READS = ("rule_development_with_activity", "rule_trial_shock_after_news", "rule_trial_news_after_shock", "rule_trial_story_then_move",
                     "rule_trial_sector_wave_cause", "rule_trial_asset_move_with_news", "rule_crypto_exchange_inflow", "rule_crypto_sharp_move_cause")

# The ship feed has delivered nothing since 23 Dec 2026, 07:56 UTC, and 152 false "went dark" events were stored before that was noticed. Paused by
# the owner on 25 Dec 2026 until a new ship source is live. To end the pause, clear `paused` on the three trials and add a Restart SHIP_LOOKBACK after the
# new source's first message: the nightly counts compare with a week earlier, plus the rules' 72 hours, and that stretch must hold real ship data too.
# rule_trial_asset_move_with_ships counts ships in the Gulf of Oman since January 2027, because TERRITORY_OUTLINES gives Fujairah's anchorage that name
# instead of the strait's. Changed while paused and without looking at any result, so the Restart that ends the pause covers it.
SHIPS_PAUSED = "no ship feed since 23 December 2026"
SHIP_LOOKBACK = timedelta(days=10)
# The same stretch for a rule judged by the nightly counts that reads stock moves: until then the week-earlier side still holds the many false and repeated
# moves of before, and the rule would look worse than chance has it.
THIN_MOVES = Restart(LOG_CHECK_2.at + SHIP_LOOKBACK, "STOCK_MOVES_NEED_TRADING: thin and repeated stock moves are no longer stored; begins once the week compared with is free of them")

_RULES_1DEC = "New correlation rules pre-registration - 1 Dec.md"
_SHOCK = "Stock shock coverage pre-registration - 16 Dec.md"
_CRISIS = "Crisis gap rules pre-registration - 17 Dec.md"
_HORIZON = "Horizon crisis replays pre-registration - 17 Dec.md"
_NEW = "Trial register - 24 Dec.md"

_ANOMALY = (sw.LATE_RADAR, sw.DATED_RELEASES)          # every rule that reads a stock move
_FILINGS = (sw.DATED_RED_FLAGS,)
_SHOCK_RULES = ("rule_trial_shock_after_news", "rule_trial_shock_after_filing", "rule_trial_news_after_shock")
_SAME_CAUSE = "A public report ties the two events to one cause, or says the first led to the second."
_RIGHT_STOCK = "The headline or filing is about this stock, or a company it names as affected."
_MORE_OFTEN = "The two events meet at least 1.5 times as often as a week earlier, too often for chance."
_MOVES_MORE = "Over the next session the stock moves more than on its own headline days, also when each day counts once."

TRIALS: Tuple[Trial, ...] = (
    Trial("rule_trial_dark_then_spoof", "Ship goes dark, then reports a false position", "timing", _MORE_OFTEN, COUNTS_BEGAN, "f081f35a", _RULES_1DEC, load=30,
          paused=SHIPS_PAUSED),
    Trial("rule_trial_spoof_then_transfer", "False position, then a ship-to-ship transfer", "timing", _MORE_OFTEN, COUNTS_BEGAN, "290fc121", _RULES_1DEC, load=30,
          restarts=(SHIP_FACTS,), paused=SHIPS_PAUSED),
    Trial("rule_trial_move_before_filing", "Price move before a company filing", "timing", _MORE_OFTEN, DEC_1, "2d2093f0", _RULES_1DEC, load=30,
          switches=_ANOMALY + _FILINGS, restarts=(ROUND_2, THIN_MOVES)),
    Trial("rule_trial_shock_after_news", "Sharp move after its own news", "link", _RIGHT_STOCK, DEC_16, "68f60af8", _SHOCK, need=18, load=25,
          load_with=_SHOCK_RULES, switches=_ANOMALY, restarts=(ROUND_2, NEW_YEAR)),
    Trial("rule_trial_shock_after_filing", "Sharp move after its own filing", "link", _RIGHT_STOCK, DEC_16, "fb0d6d95", _SHOCK, need=18, load=25,
          load_with=_SHOCK_RULES, switches=_ANOMALY + _FILINGS, restarts=(ROUND_2,)),
    Trial("rule_trial_news_after_shock", "News on a stock already moving sharply", "link", _RIGHT_STOCK, DEC_16, "123c062e", _SHOCK, need=18, load=25,
          load_with=_SHOCK_RULES, switches=_ANOMALY + _FILINGS, restarts=(ROUND_2, NEW_YEAR)),
    Trial("rule_trial_block_then_fall", "Very large block, then a sharp fall", "link",
          "A public report within two days names a block sale, secondary offering or forced sale in this stock.", DEC_17, "59cea091", _CRISIS, need=8,
          sample=10, switches=_ANOMALY + (sw.LATE_FEEDS,), restarts=(ROUND_2,)),
    Trial("rule_trial_story_then_move", "Rating change, stake or strike, then a 5-8% move", "link",
          "The right stock, and the headline is of the kind its tag claims.", DEC_17, "4260d33a", _CRISIS, need=17, load=10, switches=_ANOMALY,
          restarts=(ROUND_2, NEW_YEAR)),
    Trial("rule_trial_release_then_market_day", "Economic release, then an unusual market day", "release",
          "Unusual market days follow a release at least 1.5 times as often as ordinary sessions have one.", DEC_17, "a8ece709", _CRISIS, load=2,
          switches=_ANOMALY, restarts=(ROUND_2,)),
    Trial("rule_trial_peer_contagion", "Sharp fall after a peer's sharp fall", "link",
          "A public report ties the two falls to a shared cause, and no sector wave already covered that sector that day.", DEC_17, "8c34002b", _HORIZON,
          need=14, load=2, switches=_ANOMALY + (sw.JOIN_BEFORE_CUT,), restarts=(ROUND_2,)),
    Trial("rule_trial_second_leg", "Second sharp fall within six weeks", "link", "A public report links the second fall to the first.", DEC_17, "b9c36282",
          _HORIZON, need=14, load=3, switches=_ANOMALY + (sw.LATE_FEEDS,), restarts=(ROUND_2,)),
    # Marks first written on 24 Dec 2026: none of the rules below had one for accuracy.
    Trial("rule_trial_asset_move_with_news", "Commodity or country move, with news", "link", _SAME_CAUSE, DEC_13, "c71f5e58", _NEW, need=14,
          switches=_ANOMALY + (sw.JOIN_BEFORE_CUT,), restarts=(ROUND_2, OFAC_NOTICES)),
    Trial("rule_trial_asset_move_with_ships", "Commodity or country move, with ships", "link", _SAME_CAUSE, DEC_13, "75a9f909", _NEW, need=14,
          switches=_ANOMALY + (sw.JOIN_BEFORE_CUT,), restarts=(ROUND_2,), paused=SHIPS_PAUSED),
    Trial("rule_trial_asset_move_with_odds", "Commodity or country move, with betting odds", "link", _SAME_CAUSE, DEC_13, "a4124a3b", _NEW, need=14,
          switches=_ANOMALY + (sw.JOIN_BEFORE_CUT,), restarts=(ROUND_2, LOG_CHECK_2)),
    Trial("rule_trial_sector_wave_cause", "Sector moving together, with a member's own news", "link", _SAME_CAUSE, DEC_16, "dccbcf03", _NEW, need=14,
          load=3, switches=_ANOMALY + _FILINGS + (sw.JOIN_BEFORE_CUT, sw.ONE_CAUSE_ENOUGH), restarts=(ROUND_2, NEW_YEAR)),
    Trial("rule_trial_insider_sale_and_fall", "Insider sale disclosed around a sharp fall", "link",
          "The sale was a sale by an insider of this company, and it was made or disclosed within the rule's window of the fall.", DEC_13, "e5ffb58b",
          _NEW, need=17, switches=_ANOMALY + (sw.SEPARATE_LABELS,), restarts=(ROUND_2,)),
    Trial("rule_crypto_exchange_inflow", "Whales moving coins onto exchanges", "link", _SAME_CAUSE, DEC_13, "b25394ba", _NEW, need=14,
          switches=_ANOMALY + (sw.JOIN_BEFORE_CUT,), restarts=(ROUND_2, OFAC_NOTICES)),
    Trial("rule_crypto_sharp_move_cause", "Crypto jump or crash with a cause", "link", _SAME_CAUSE, DEC_13, "828831fa", _NEW, need=14,
          switches=_ANOMALY + (sw.JOIN_BEFORE_CUT, sw.ONE_CAUSE_ENOUGH), restarts=(ROUND_2, OFAC_NOTICES)),
    Trial("rule_development_with_activity", "New or changed development, with activity", "link", _SAME_CAUSE, DEC_13, "4c581b7b", _NEW, need=14,
          switches=_ANOMALY + (sw.LATE_FEEDS, sw.JOIN_BEFORE_CUT), restarts=(ROUND_2, NEW_YEAR)),
    Trial("rule_event_opportunistic_insider_buy", "Opportunistic insider buy", "price", _MOVES_MORE, DEC_1, "4207e1cb", _RULES_1DEC,
          days=PRICE_DAYS_LONG, paired_by_day=True, load=30, switches=(sw.SEPARATE_LABELS,), restarts=(ROUND_2,)),
    Trial("rule_event_opening_call_buy", "Opening call buying", "price", _MOVES_MORE, DEC_1, "80827f63", _RULES_1DEC,
          days=PRICE_DAYS_LONG, paired_by_day=True, load=30, switches=(sw.SEPARATE_LABELS, sw.LATE_FEEDS), restarts=(ROUND_2,)),
    Trial("rule_event_activist_stake", "Activist stake filing", "price", _MOVES_MORE, DEC_1, "8694de33", _RULES_1DEC,
          days=PRICE_DAYS_LONG, paired_by_day=True, load=30, restarts=(ROUND_2,)),
    # The 24 Dec deploys left this rule's alerts as they were, so its count goes on.
    Trial("rule_event_insider_buy_cluster", "Insider buying cluster", "price", _MOVES_MORE, DEC_1, "0c369a04", _RULES_1DEC, load=30),
    Trial("rule_event_cross_asset_move", "Unusual day in a commodity or country fund", "alarm",
          "The fund did move that much that day, and the move was not its own dividend.", DEC_13, "d7c0de4b", _NEW, switches=(sw.SEPARATE_LABELS,),
          restarts=(ROUND_2,)),
    Trial("rule_event_development_turn", "Development changed direction", "alarm",
          "Public reports show the development reversed or ended, as the alert says.", DEC_13, "04b10ee2", _NEW, restarts=(ROUND_2,)),
    Trial("rule_event_stablecoin_depeg", "Stablecoin off its dollar peg", "alarm",
          "The coin traded 0.5% or more from a dollar that day on a second source.", DEC_16, "b47c438a", "Everyday coverage pre-registration - 16 Dec.md"),
    Trial("rule_event_trading_halt", "Trading halt pending news or market-wide", "alarm", "The exchange lists the halt, for the reason given.",
          DEC_16, "2cc5da46", _NEW),
    Trial("rule_event_sanctioned_wallet", "Sanctioned wallet moving funds", "alarm",
          "The wallet is on the US Treasury list, and the transfer is on the chain.", DEC_13, "f0bd32fc", _NEW),
)

BY_RULE: Dict[str, Trial] = {t.rule_id: t for t in TRIALS}

__all__ = ["BY_RULE", "CAP_SESSIONS", "COUNTS_BEGAN", "FALSE_ALARMS", "LINK_SAMPLE", "LOAD_SESSIONS", "LOG_CHECK_2", "LOG_CHECK_2_READS", "MAX_PER_DAY", "NEW_YEAR", "OFAC_NOTICES", "PRICE_ALERTS", "PRICE_DAYS",
           "PRICE_DAYS_LONG", "RELEASE_MIN_EVENTS", "RELEASE_RATIO", "ROUND_2", "Restart", "SHIPS_PAUSED", "SHIP_FACTS", "SHIP_LOOKBACK", "THIN_MOVES", "TIMING_DAYS", "TIMING_ONE_SIDED", "TIMING_P", "TIMING_RATIO", "TRIALS",
           "Trial", "UNSETTLED_RESTARTS"]
