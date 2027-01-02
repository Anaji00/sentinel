"""Fixes that change what is alerted or graded, built on 29 Nov 2026. Checked and switched on the same day on the owner's instruction
(reports/Code review verification and recommendations - 29 Nov.md, section 9). Set a variable to 0 to turn that fix off again."""
import os

GRAPH_CONTEXT = "GRAPH_CONTEXT_FIXED"            # the advisory's graph query and the macro engine's exposure query return rows
SCENARIO_NO_LOOKBACK = "SCENARIO_NO_LOOKBACK"    # a scenario is only confirmed or denied by events after it was written
CALIBRATION_SKIP_SELF = "CALIBRATION_SKIP_SELF"  # the similarity calibration ignores the event's own stored vector
SOFT_BACKPRESSURE = "SOFT_BACKPRESSURE_FIXED"    # semantic correlation pauses while reasoning is under pressure
EDGE_STAMP_ALL = "EDGE_STAMP_ALL"                # the link validator marks every link it visits, so it moves on

ALL = (GRAPH_CONTEXT, SCENARIO_NO_LOOKBACK, CALIBRATION_SKIP_SELF, SOFT_BACKPRESSURE, EDGE_STAMP_ALL)


EDGE_LATER_REACTIONS = "EDGE_LATER_REACTIONS_ONLY"  # off unless set to 1: a link's reaction must come after the event that is tested

CRISIS_PLACE_LEVELS = "CRISIS_CHECK_PLACE_LEVELS"   # off unless set to 1: the crisis playbooks also count a strait its place
# page shows below normal, and a crisis at a place widens the range of the stocks that depend on it (shared/utils/place_exposure.py), not of every stock

LEAN_MEASURED_VOTES = "LEAN_MEASURED_VOTES"         # off unless set to 1: the stock page's lean leaves out the trend, insider and squeeze votes that matched nothing
HAZARDS_NEED_ASSETS = "HAZARDS_NEED_ASSETS"         # off unless set to 1: a stock page counts a disaster only where the company has assets, for 30 days

POLICY_LOTS_AS_ONE_TRADE = "POLICY_LOTS_AS_ONE_TRADE"  # off unless set to 1: one member's lots of a stock on one day are one trade in the policy score
STRAITS_NEED_TIES = "STRAITS_NEED_TIES"             # off unless set to 1: a stressed strait counts on a stock page only for the stocks it hurts
STRAITS_BELOW_NORMAL = "STRAITS_BELOW_NORMAL"       # off unless set to 1: a strait far below its level before the crisis is stressed, not only one that moved this month
STRAITS_ONLY_FALLS = "STRAITS_ONLY_FALLS"           # off unless set to 1: a strait busier than its own last 30 days is not a stressed one

MARKET_WATCH_FIXES = "MARKET_WATCH_FIXES"           # off unless set to 1: Barrick under its symbol since May 2025 (B, not GOLD), no
# "today" measured across a missing session or a split (theme_watch.py), and one pattern finding per filing or event, not one a day while it is in view

POLICY_NEWEST_ROWS = "POLICY_NEWEST_ROWS"           # off unless set to 1: the policy score reads a stock's newest 20 filings, awards and rules, not any 20
CFPB_ZERO_DAYS = "CFPB_ZERO_DAYS"                   # off unless set to 1: a small firm's complaint spikes are judged against its quiet days too

POLICY_NO_CONGRESS_POINTS = "POLICY_NO_CONGRESS_POINTS"  # off unless set to 1: trades by members of Congress add nothing to the policy score, nor its lean
SKEW_KNOWS_EARNINGS = "SKEW_KNOWS_EARNINGS"         # off unless set to 1: short options dearer than long ones are not panic when the short ones span the
# next earnings report. Changes the stock page's lean; the scenario prompts keep today's reading
BLOCK_BUYS_AS_SALES = "BLOCK_BUYS_AS_SALES"         # off unless set to 1: enrichment raises a large stock purchase's score as much as a sale's

OFAC_RECENT_ACTIONS = "OFAC_RECENT_ACTIONS"         # off unless set to 1: collector-news reads OFAC's page for the day, in place of the feed OFAC ended
MARKETWATCH_BULLETINS = "MARKETWATCH_BULLETINS"     # off unless set to 1: collector-news reads MarketWatch's bulletins, in place of its dead market pulse feed
DATADOG_STATUS = "DATADOG_STATUS"                   # off unless set to 1: collector-macro reads Datadog's outages from the page's new address
RECALLS_DO_NOT_DRIVE = "RECALLS_DO_NOT_DRIVE"       # off unless set to 1: a recall that says park the car, or park it outside, is severe at any size
CONTRACTS_BWXT = "CONTRACTS_BWXT"                   # off unless set to 1: federal awards to the BWXT units count for BWXT
# off unless set to 1: the vendor score and the scenario writer's lobbying line leave out a report an amendment replaced (lobbying.counted_reports)
LOBBYING_COUNTED_ONCE = "LOBBYING_COUNTED_ONCE"

TERRITORY_OUTLINES = "TERRITORY_OUTLINES"       # off unless set to 1: Dubai is not Iranian, and a ship in Haifa is not on dry land (territory_outlines.py)
SHIP_NUMBERS_CHECKED = "SHIP_NUMBERS_CHECKED"   # off unless set to 1: a nameless transmitter whose number no ship can have is a marker (not_a_ship.py)
SMALL_CRAFT_SET_OFF_NOTHING = "SMALL_CRAFT_SET_OFF_NOTHING"  # off unless set to 1: a fishing, passenger or work craft going quiet sets off no alert (ship_noise.py)
DARK_NEEDS_RECEIVER = "DARK_NEEDS_RECEIVER"     # off unless set to 1: a silent ship is dark only while the receiver that last heard it still hears others
SHIP_SIGNAL_FIXES = "SHIP_SIGNAL_FIXES"         # off unless set to 1: a fishing-net marker is no ship, and "no position" is no place it jumped to

ORDINARY_NAMES_NEED_CONTEXT = "ORDINARY_NAMES_NEED_CONTEXT"  # off unless set to 1: "frontline" in war news is not the tanker owner (ordinary_names.py)
NEWS_NEEDS_A_MOVE = "NEWS_NEEDS_A_MOVE"         # off unless set to 1: a headline alert needs a real move, not against the headline (news_move.py)
ALERT_TITLES_SAY_WHAT_MOVED = "ALERT_TITLES_SAY_WHAT_MOVED"  # off unless set to 1: headline and ship alerts name what moved, when and where (alert_titles.py)
HEADLINE_THEN_MOVE = "HEADLINE_THEN_MOVE"       # off unless set to 1: a headline alert needs the move after the story, and a story raises one (news_then_move.py)
SHIP_ALERTS_BY_AREA = "SHIP_ALERTS_BY_AREA"     # off unless set to 1: one ship alert a day for each stretch of water, counted against normal (ship_area_line.py)
BREAKING_NEWS = "BREAKING_NEWS"                 # off unless set to 1: one alert a story when enough independent outlets carry it, at any hour (breaking_news.py)
BREAKING_NEWS_EARLY = "BREAKING_NEWS_EARLY"     # off unless set to 1: with BREAKING_NEWS, a clear company or strait event is shown at the lowest level from one outlet
OLD_HEADLINE_RULES_OFF = "OLD_HEADLINE_RULES_OFF"  # off unless set to 1: silences the two rules that set a headline beside moves from before it
HEADLINE_RULES_REPAIRED = "HEADLINE_RULES_REPAIRED"  # off unless set to 1: those two rules give way to company news beside its stock's real move, told as before or after it (company_news.py)

GUIDANCE_DIRECTION_FIXED = "GUIDANCE_DIRECTION_FIXED"  # off unless set to 1: a release's guidance is read by pattern only where the guidance itself is what was raised or cut (filing_extract.py)

CUSTOMER_FILINGS_RETRY = "CUSTOMER_FILINGS_RETRY"  # off unless set to 1: an annual report the model could not read stays unread, not done (customer_links_job.py)

MODEL_ANSWERS_WHOLE = "MODEL_ANSWERS_WHOLE"  # off unless set to 1: a model answer cut at its token limit is never taken as finished (ollama.py, agents/base.py)

LONG_ANSWERS_KEPT = "LONG_ANSWERS_KEPT"  # off unless set to 1: a model's sentence over its length is shortened, not the whole answer refused (kept_fields.py)

ALERT_READ_NEXT_ON_TIMEOUT = "ALERT_READ_NEXT_ON_TIMEOUT"  # off unless set to 1: a slow first model no longer costs an alert its reading; the backup is asked (alert_manager/reader.py)

THESIS_CLEAN_HEADLINES = "THESIS_CLEAN_HEADLINES"  # off unless set to 1: the bull and bear case reads headlines cleaned and marked as data (thesis.py)

BRIEFS_BEST_FIRST = "BRIEFS_BEST_FIRST"  # off unless set to 1: news briefs go to the most important stories, spread over the hour, and few go to Telegram (knowledge_graph_engine.py, brief_messages.py)

# Built in the 30 Dec 2026 interface branch, each off unless set to 1 (.env.example says what it changes and which services read it).
ENRICHMENT_SCORE_FIXES = "ENRICHMENT_SCORE_FIXES"   # cyber events get their own detector, a neutral 0.5 is not a cross-domain signal, a price of 0 is a price
DARK_SHIP_FIXES = "DARK_SHIP_FIXES"                 # sanctions and place share one ceiling in a dark ship's score; an unknown speed is not "moored in harbour"
CALIBRATE_RAW_SCORES = "CALIBRATE_RAW_SCORES"       # the nightly score calibration learns from the score before its own cap, not after
GRADE_SYNTH_RULES_BY_ID = "GRADE_SYNTH_RULES_BY_ID"  # a model-written rule is graded under its own id, so it cannot borrow a shipped rule's name and grades
CALL_EVIDENCE_FIXES = "CALL_EVIDENCE_FIXES"         # published calls: insider dollars are not a count of events, an unproven news study is context only
LINK_TEST_STUDENT_T = "LINK_TEST_STUDENT_T"         # price links between stocks are tested with Student's t, which is stricter on short histories
PUBLIC_PREVIEW_PAGES = "PUBLIC_PREVIEW_PAGES"       # /preview, the place list and the methodology answer without a sign-in

# The rule review of 31 Dec 2026. Off unless set to 1.
JOINS_MUST_APPLY = "JOINS_MUST_APPLY"               # a clause whose place or subject join cannot be applied to its trigger matches nothing, instead of everything
RULE_CONDITIONS_CHECKED = "RULE_CONDITIONS_CHECKED"  # a model-written rule with a condition or place name the engine cannot apply is refused, or removed if live
RULE_WRITER_FEEDBACK = "RULE_WRITER_FEEDBACK"       # the rule writer is shown its own live and removed rules and every refusal, and only true repeats are refused
RULE_FLOOD_TIMER = "RULE_FLOOD_TIMER"               # rules on trial that flood are looked for every hour, not only after a rule was written
RULES_JUDGED_ONCE = "RULES_JUDGED_ONCE"             # a model-written rule is judged once, at 40 alert days, under its own id (rule_trial.py); it leaves
# earlier only for firing on too few days or flooding, and a new one is written only into a free place, one a day. Changes position sizes

# Cuba (1 Jan 2027). Off unless set to 1: news of fighting there carries its zone, and ships and aircraft are labelled as in Cuba
CUBA_IN_SIGNALS = "CUBA_IN_SIGNALS"

RADAR_TRADE_LABELS = "RADAR_TRADE_LABELS"           # off unless set to 1: the radar agent is told a block is one trade and a premium is a premium, not a minute's flow

# The second log check of 31 Dec 2026. Off unless set to 1.
BET_HEADLINES_NAME_SIDE = "BET_HEADLINES_NAME_SIDE"  # a bet on NO for one choice of a group says so, and 99.9% is not written as 100% (bet_words.py)
BIG_BETS_NEED_MONEY = "BIG_BETS_NEED_MONEY"         # a bet under $1,000 is never "big", and sets off no rule unless it moved a well-traded market's odds
EXPIRED_BETS_SET_OFF_NOTHING = "EXPIRED_BETS_SET_OFF_NOTHING"  # off unless set to 1: a trade on a market past its deadline sets off no alert and supports none
CRYPTO_NEWS_NAMES_COIN = "CRYPTO_NEWS_NAMES_COIN"   # off unless set to 1: a quantum or theft alert on a story that names nobody is about its coin, not the news site
SWEEP_SKIPS_MATCHES = "SWEEP_SKIPS_MATCHES"         # off unless set to 1: the Polymarket sweep no longer follows sports matches let in by their description
BIG_BETS_JOINED = "BIG_BETS_JOINED"                 # a big bet is $1,000 that came together on an open outcome, never a near bet on a coin's price or a sports match; single
# trades are never big, and a market's day is one line (bet_orders.py). It does not need BIG_BETS_NEED_MONEY, which it goes further than
PEER_MOVES_SAME_SPAN = "PEER_MOVES_SAME_SPAN"       # a five-session divergence lists its peers' five-session moves, not today's
CASCADE_NEEDS_A_PLACE = "CASCADE_NEEDS_A_PLACE"     # filings and data releases do not join a cascade by a country label alone; a release is not geopolitical
STOCK_MOVES_NEED_TRADING = "STOCK_MOVES_NEED_TRADING"  # a stock's bar is a move only with $50,000 traded, and is told once (bar_moves.py)
INDEX_AND_VISA_NEED_CONTEXT = "INDEX_AND_VISA_NEED_CONTEXT"  # "Nasdaq" the index and a travel visa are not the companies (ordinary_names.py)

# Large stock and option trades, and the alerts on them (1 Jan 2027). Off unless set to 1.
STOCK_TRADE_WORDS = "STOCK_TRADE_WORDS"             # a block is a "trade", never a sale or purchase (its side is a guess), and no alert is titled "Dark Pool"
BLOCKS_JOINED = "BLOCKS_JOINED"                     # a block's headline adds up the stock's blocks within five minutes, as a share of a normal day's trading
STOCK_ONE_LINE_A_DAY = "STOCK_ONE_LINE_A_DAY"       # the feed shows a stock's trades as one line a day, and Telegram sends one alert on them unless a more severe one comes
SPREAD_LEGS_NAMED = "SPREAD_LEGS_NAMED"             # an option trade the exchange marks as part of a larger order says so, and is not called a bet
STOCK_ALERTS_NEED_STRONG = "STOCK_ALERTS_NEED_STRONG"  # a block, option or price-cluster alert with no strong item is stored at the lowest level (stock_trades.py)


def set_on(name: str) -> bool:
    """For a change that waits for the owner: off unless the variable is exactly 1."""
    return os.getenv(name, "").strip() == "1"


def on(name: str) -> bool:
    return os.getenv(name, "1").strip() != "0"
