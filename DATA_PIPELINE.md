# Stock and options data: how it is collected and how the model reads it

Audited 22 October 2026. Every source below is free; nothing assumes a paid feed.
Alpaca's free plan is the binding constraint: 200 data requests a minute shared by
every collector, consolidated (SIP) history only once it is 15 minutes old, live
trades and quotes for 30 symbols from one exchange (IEX), unlimited live minute bars
from IEX, and 200 live option quotes on an indicative (not OPRA) feed.

## 1. Sources

| Data | Source | How | Cadence | Table | Since |
|---|---|---|---|---|---|
| Daily bars (split and dividend adjusted, every exchange) | Alpaca SIP | REST, `adjustment=all` (`collector-tradfi/historical_backfill.py`) | Deep load once per name, 10-day top-up each pass, final only after 16:30 New York | `daily_bars` | Jan 2015 (6,737 names); 1,078 names that no longer trade, where Alpaca still serves them |
| Minute bars | Alpaca IEX stream, replaced by SIP once 15 min old | websocket `bars` channel (`alpaca_stream.py`), settle pass every 30 min (`_settle_minute_bars_loop`) | Live | `tradfi_bars` (1-minute base, rollups 5m–1mth), kept 400 days | 60 days deep |
| Trade ticks | Finnhub free websocket | `stream_equities` in `main.py` | Live, **50 symbols**: core macro and equity anchors, then the radar's newest discoveries | Kafka → enrichment | — |
| Snapshots for everything not streamed | Alpaca `/v2/stocks/snapshots` | `poll_extended_hours_equities` | Polled | quote cache, events | — |
| Option chains (live) | Alpaca `/v1beta1/options/snapshots/{ticker}` (indicative) | `poll_options` | Polled | options-flow events, positioning in Redis | — |
| Option implied volatility history | Alpaca option daily bars + raw stock closes | `option_history.py`: monthly expiries, contracts within 25% of spot, 7–60 days out | Once from Feb 2024, then each weekday evening (22:00 UTC, last 7 sessions) | `option_iv_history` (ATM IV, skew, call-put spread, put/call volume) | Feb 2024, 600 most traded names |
| Short sale volume | FINRA daily files | `short_data.py` | Hourly until the day's file posts | `finra_short_volume` | Jan 2021 in the table (FINRA publishes from Aug 2018) |
| Short interest | FINRA, twice a month | `collector-filings/short_interest.py` | Per settlement date | `short_interest` | Dec 2017 |
| Borrow fees and availability | Interactive Brokers' public borrow file | `short_data.py` | Every 2 hours, the day's last kept | `borrow_rates` | Oct 2026 (IB publishes no history) |
| Fundamentals | SEC XBRL company facts | `collector-filings/company_facts.py`, `history.py` | Per filing | `fundamental_facts` (+ `issuer_ticker`) | Filings from Jan 2015 |
| Shares outstanding (vendor) | — | `collector-filings/vendor_shares.py` | Daily | `vendor_shares` | Oct 2026 |
| Industry (SIC) | SEC / Finnhub profile | — | Periodic | `company_profile` | 6,297 names |
| Insider trades (Form 4) | SEC EDGAR atom feed | `poll_form4` in `main.py` | Polled | events | — |
| Earnings calendar, estimates, surprises | Finnhub free | `earnings_estimates.py`, `poll_finnhub_earnings` | Calendar daily, surprises weekly, 20 calls/min | estimate snapshots, events | Our own snapshots (no free estimate history) |
| Company news | Alpaca news | `stock_news.py` | Every 2 minutes, history walked back | `stock_news` (scored by FinBERT in correlation) | Nov 2011 |
| Corporate actions | Alpaca `/v1/corporate-actions` | `_corporate_actions_loop` | Periodic | re-adjusts affected history | — |

## 2. What the model reads (`services/agents/factor_engine.py` `_panel`)

| Model input | Table | Point in time |
|---|---|---|
| Prices, volume, opens (momentum, reversal, volatility, beta, liquidity, overnight/intraday) | `daily_bars` | A bar is stored only once its session is final |
| Short volume share (`svr_20`, `svr_chg`) | `finra_short_volume` | Shifted one row: the file posts after the close |
| Days to cover (`dtc`) | `short_interest` | By settlement date |
| Option measures (`opt_*`) | `option_iv_history` | Evening of the session |
| Fundamentals (`ey`, `quality_ind`, board context) | `fundamental_facts` | Visible 1 day after the filing date |
| Industry (two-digit SIC) | `company_profile` | Static |
| Earnings reaction (`ear`) | `signal_event_archive` earnings events | Event date |
| Market news tone (context only) | `stock_news` | Session |
| Rates and credit context | `daily_bars` TLT, HYG | Same session |
| Shortable today | Alpaca asset list (Redis) | Today only (applied to history: a known limitation) |

The universe each day is the 1,000 most liquid names above $3 and a $3M consolidated
dollar-volume floor, from data up to that day.

## 3. Accuracy checks (22 Oct 2026)

| Check | Result |
|---|---|
| High below low, close or open outside the day's range, nulls, weekend rows | None in 17.6M rows |
| Sessions against SPY's calendar | Every stored day is a SPY session |
| Daily close vs Yahoo, 100-stock daily sample | 0 closes off (2026-10-20, 10-21) |
| Seam between the 2015–21 load and existing history | Same rate of large moves at the seam as elsewhere; 5 names (AHG, DFLI, DXJ, KNDI, SKIN) carried an older split adjustment on one row and were reloaded in full |
| Moves over 60% that reverse the next day, liquid names only | 51 in 11 years, mostly real (GME/AMC Jan 2021, BBBY); a handful of single bad prints remain |
| Option IV history | Was stale from 16 Oct: the evening update asked for today's SIP and option bars before the 15-minute delay and every request was refused (403); a date-only end also means the end of that day in New York, so the same requests failed from midnight to 04:00 UTC. Fixed (`sip_end`); 19–22 Oct refilling |
| Fundamentals | Filing-dated, so no look-ahead |

Known gaps: short volume before 2021 and short interest before 2018 are absent, option
measures before Feb 2024 are absent (the model treats these as missing, not zero);
borrowability is today's list applied to history; adjusted prices know about later
splits; only names Alpaca still serves are recoverable (1,078 no longer trading), so survivorship
bias is reduced, not removed.

### Series that restart (24 Dec 2026)

The collection fixes of 24 December changed what some numbers measure. Do not compare across the date the new code was deployed:

| Series | Before | Since |
|---|---|---|
| `option_daily` (put/call volume, skew, IV spread) | The nearest 1,000 contracts | Every contract; `whole_chain` is true on these rows |
| Radar volume baselines and spike counts | One stale minute bar was counted again on every poll | Each bar once; the Redis baselines restart and need 20 bars |
| Macro surprise scores | A fixed 0.15 whatever the unit | Scaled by the indicator's own past changes |
| `cfpb_complaints_daily.velocity_z` of large banks | Blank, or measured on a few days | 35 days counted by product |
| `congress_trades.committee_conflict` | Guessed from the surname | Current committee rosters |
| 8-K, Telegram, X, news and Federal Register events | Some old items stamped with the collection time | Stamped with their own time; items too old are not published live |

The option features the factor model reads come from `option_iv_history`, which did not change.

### Silence by area, and Open Waters AIS (25 Dec 2026)

- `collector-ais` stores when each area of its ship feed last delivered (`shared/utils/ais_areas.py`) and each day's ships by area, shown on the Operations page (`/radar/ship-areas`).
- `AREA_SILENCE_CHECK=1`: a ship is only dark if others in its area were heard meanwhile; radar contacts are not called silent on a day AIS heard nobody there; an emptied air corridor is only reported while the airspace around it is still busy. At 0 the cases are counted in the logs and nothing else changes.
- `OPEN_WATERS_AIS=1`: reads Open Waters AIS in six small areas instead of AISStream, which stopped delivering on 23 Dec and closed on 31 Dec 2026. In use since 30 Dec. Open Waters lost AISHub's receivers on 1 Jan 2027, 00:00 UTC, and with them the Taiwan Strait, which will not return by itself. Bab el-Mandeb and Suez gave no ships before that either. The collector logs a warning when an area stops being heard, and the pages name it. With the switch at 0 there is no live ship feed at all. Its ships are always judged by area, and its events carry the source `openwaters`.

### Ships without a live feed (Jan 2027)

- `collector-ships` reads 14 areas by photo and radar. Kinmen and Xiamen, Kaohsiung and the middle of the strait stand in for live reports off Taiwan. They stop at 4,500 radar units a month of the 10,000 Copernicus gives, so that Hormuz, Fujairah, Kharg and Bab el-Mandeb keep their share.
- Names come from the public tracker (Gulf, Hormuz, Bab el-Mandeb, Suez) and, four to five days late and without positions, from Global Fishing Watch. Those cannot be matched to ships in the pictures.
- The tracker gives its own time to whatever report it holds. A moving ship whose position, speed and course repeat to the last digit keeps the time it was first given.
- A strait's page warns when the tracker placed no ship inside it in 24 hours, or under a quarter of a good day. That does not show that traffic has stopped.

### Customers named in annual reports (Jan 2027)

`customer_links_job` reads them only through OpenRouter's free models. A percentage the text does not support is refused and the name kept; segments, products and the company itself are not customers. Rows stored before this were not checked the same way.

### What raises an alert (January batch, 2027)

Each switch is 0 in the code and does nothing until it is 1 in `.env` and the services that read it are recreated; `.env.example` names those services.

| Switch | At 1 |
|---|---|
| `BIG_BETS_JOINED`, `SWEEP_SKIPS_MATCHES`, `EXPIRED_BETS_SET_OFF_NOTHING` | A big bet is $1,000 or more placed together at 5% to 95% odds; no short-term coin prices and no sports. Markets past their date set off nothing |
| `STOCK_ALERTS_NEED_STRONG` | A block, option or price-cluster alert that cites nothing strong is stored at the lowest level |
| `STOCK_TRADE_WORDS`, `BLOCKS_JOINED`, `SPREAD_LEGS_NAMED`, `ALERT_TITLES_SAY_WHAT_MOVED`, `STOCK_ONE_LINE_A_DAY` | Wording and grouping of trades and titles; one feed line and one Telegram message a stock and day |
| `HEADLINE_RULES_REPAIRED` | The two old headline rules give way to a large company's own news beside its stock's move against the S&P 500, told as before or after the news |
| `BREAKING_NEWS`, `BREAKING_NEWS_EARLY` | One alert a story once enough independent outlets carry it; a clear company or strait event shows from its first outlet, on the site only |
| `BRIEFS_BEST_FIRST` | News briefs go to the most important stories; Telegram gets severity 4 and 5 only, at most 15 a day |
| `SCENARIO_FROM_BREAKING`, `SCENARIO_TITLE_LAST` | A confirmed story about a large listed company can start a scenario; the title is written after the explanations |
| `SHIP_ALERTS_BY_AREA`, `DARK_NEEDS_RECEIVER`, `SMALL_CRAFT_SET_OFF_NOTHING`, `SHIP_NUMBERS_CHECKED` | One ship alert a day for each water. A silent ship is dark only while the receiver that last heard it still hears others. Small craft and net markers set off nothing |
| `TERRITORY_OUTLINES`, `CUBA_IN_SIGNALS` | Country labels and "Strait of Hormuz" only where they belong; fighting news, ships and aircraft near Cuba carry its zone |
| `CRYPTO_NEWS_NAMES_COIN`, `LOBBYING_COUNTED_ONCE` | A coin story is filed under the coin, not the news site; an amended lobbying report counts once |

`HEADLINE_THEN_MOVE` and `OLD_HEADLINE_RULES_OFF` belong to the same code and stay 0. `BIG_BETS_JOINED` can reach paper position sizes through graded bet rules, and `HEADLINE_RULES_REPAIRED` once its rules are graded.

Without a switch: a sample of each day's alerts is checked against the stored sources (`services/agents/alert_check_job.py`, migration `0172`). It changes no alert.

Counts of bets, blocks, headline and ship alerts do not compare across the day a switch goes on. Nine rule trials and both scenario writer comparisons count from 3 January 2027, 12:00 UTC.

### Daily checks on the collectors (24 Dec 2026)

Stored and published nowhere (`services/agents/collection_checks_job.py`, run by the factor-model service):

- `news_tag_check`, `news_tag_check_daily`: each Alpaca article about a ranked stock against the live headlines. `not_found` means no live headline was worded like it, so it is an upper bound on stories the live feeds missed; the platform has all of them in `stock_news`. `no_tag` and `other_tag` are stories our company tagging read differently.
- `earnings_release_times`: each reported result with the SEC's acceptance time of the 8-K that carries it. The event's own time is unchanged.
- `fdic_bank_stress.change_flag`, `change_reasons`: a bank against its own earlier quarters, beside the fixed limits in `stress_flag`. `FDIC_OWN_HISTORY=1` makes `stress_flag` follow it.
- `times_usual_volume` in a radar event's stored details: the minute against the stock's own average for that half hour, once five sessions are known.

House members' trade reports (PDFs) are read by `shared/utils/house_ptr.py` into `congress_trades` since 25 Dec 2026, up to 40 a year of filings in each 12-hour pass, newest first. `asset_type` is the form's code (`ST` share, `EF` fund, `OP` option) and is NULL on rows from anywhere else. Reports filed on paper are pictures and are counted as `congress_ptr_scanned`. The pages list the trades; alerts, patterns, the company graph, agents and the stock score use only the shares and funds, and none of them with `HOUSE_TRADES_LIVE=0`.

`scripts/record_feed_samples.py` records short real answers from the keyless feeds for `tests/test_recorded_feeds.py`.

## 4. Live focus: where the free live slots go (since 23 Oct 2026)

`shared/utils/live_focus.py` ranks every candidate each 5 minutes and publishes
`sentinel:live_focus`: names the auto-trader trades today, then names entering or
leaving the book, held names reporting earnings today, held names by how extreme
their rank is, then the radar's watched names.

| Slots | Feed | Stored |
|---|---|---|
| 15 symbols, trades and quotes (the plan counts both channels against 30) | Alpaca IEX stream, `alpaca_stream.py`; halves itself if the vendor reports the limit | `tick_trades`, `tick_quotes` (quotes at most every 0.25 s per name, only on change); compressed after a day, kept 90 days |
| 200 option contracts, quotes and trades | Alpaca indicative option stream (MessagePack), `option_stream.py`: the 2 calls and 2 puts nearest the money on the next monthly expiry for the first 50 focus names, re-chosen every 30 minutes | `option_ticks` (indicative, not OPRA), 90 days |
| 25 of Finnhub's 50 trade-tick slots | Finnhub websocket; the other 25 stay with the core macro and market anchors | Kafka → enrichment |

Every evening (after 17:00 New York) `cboe_chains.py` pulls the full delayed chain
from Cboe for the 600-name option universe plus the focus, about one request a
second, into `option_chain_daily`: call and put volume and open interest, put/call
ratios, Cboe's 30-day IV, ATM IV and 25-delta skew on the expiry nearest 30 days.

None of these feed the model yet: each is a candidate for a pre-registered trial.

## 5. Free Public Data Expansion & 6-Layer Bridge (Waves 1–7, added 19–21 Dec 2026)

Thirty-five additional 100% free public datasets were added across `collector-civic`, `collector-macro`, and `collector-filings` (pure parsers in `shared/utils/public_*.py`, migrations `0138_public_data_expansion`, `0139_public_data_wave4_to_6`, and `0140_public_data_wave7`, served via `/api/v1/public-data/*`), and bridged through Kafka (`public_event_bridge.py`), Neo4j (`public_graph_proposals.py → GraphSupervisor`), 6 auto-graded convergence patterns (`shared/patterns/pub_*.py`), PIT `stock_features_daily` trial features + Admiralty `A1` `OSINT_EVIDENCE_KEY` packets (`osint_evidence.py` / `osint_features.py` / `osint_evidence_job.py`), and `intel_hub.py` early-warning radar. All SEC EDGAR calls share `sec_slot()`, all dropped/skipped optional-key passes report to `CollectorMetrics.rejected()`, and **none of these feeds automatically alters `auto_trader.py` sizing or live execution** until promoted through a pre-registered trial.

| Collector | Module | Feeds Collected | Storage |
|---|---|---|---|
| `collector-civic` | `public_expansion.py` | House Clerk STOCK Act PTRs (XML + stdlib PDF line-item extraction), OpenFEC corporate PACs (`DEMO_KEY` or `FEC_API_KEY`), DOJ FARA foreign principals, Socrata municipal checkbooks & MuckRock FOIA surveillance contracts, EPA ECHO & OSHA enforcement, ProPublica IRS Form 990 foundations | `congress_trades`, `fec_pac_contributions`, `fara_foreign_agents`, `municipal_surveillance_contracts`, `environmental_safety_violations`, `nonprofit_990_links` |
| `collector-civic` | `public_wave4.py` | CISA KEV zero-days & optional HHS HIPAA breach CSV, Airplanes.live military/corporate jet sightings, CMS Medicare Part D drug spend & optional Open Payments, DOJ Antitrust/Enforcement RSS (keyless), Trade.gov BIS/OFAC sanctions*, Congress.gov bills*, optional NLRB union CSV, plus `public_bridge_pass` (Kafka + Neo4j `ONTOLOGY_PROPOSALS`) | `cyber_breach_events`, `aviation_intel_sightings`, `healthcare_money_flows`, `trade_labor_policy_events`, Kafka (`events.raw.*`, `ontology.proposals`) |
| `collector-macro` | `public_macro_expansion.py` | EIA v2 hourly RTO power demand & natgas storage*, Hugging Face / PyPI / GitHub dev adoption, USGS river barge gauges & USDA crop progress*, DeFiLlama stablecoins & protocol fees | `alt_series` (`eia_grid`, `eia_natgas`, `hf_models`, `pypi_downloads`, `github_stars`, `usgs_water`, `usda_crops`, `defillama_stables`, `defillama_fees`) |
| `collector-macro` | `public_macro_wave4.py` | US Treasury Fiscal Data DTS, NY Fed ON RRP / SRF / Primary Dealers, NRC daily nuclear fleet, Zillow ZHVI/ZORI & optional Redfin TSV, NOAA Space Weather Kp + NHC hurricanes + TeleGeography submarine cables, Statuspage cloud/AI outages, plus Wave 7 TSA daily pax, ERCOT real-time LMP (`$/MWh`), Steam concurrent players, Apple App Store top charts & optional STB rail CSV | `alt_series` (`treasury_dts`, `nyfed_liquidity`, `nrc_nuclear`, `housing_markets`, `space_weather`, `tsa_travel`, `lmp_power`, `steam_players`, `consumer_apps`, `stb_rail`), `physical_hazard_events`, `cloud_infra_outages` |
| `collector-filings` | `public_corp_expansion.py` | CFPB consumer complaints + 90d velocity z-score, SEC `DEF 14A` XBRL CEO pay ratios (`sec_slot()`), NHTSA & openFDA recalls, optional DOL H-1B LCA & state WARN CSVs, USPTO PatentsView* & optional FCC ID JSON | `cfpb_complaints_daily`, `executive_comp_proxy`, `product_safety_recalls`, `workforce_signals`, `innovation_filings` |
| `collector-filings` | `public_corp_wave4.py` | FDIC BankFind Call Report stress & failures, SEC accounting red flags (`NT 10-K/Q`, `8-K 4.01/4.02/3.01` via `sec_slot()`), Wave 7 SEC capital events (`Form D`/`S-1`/`424B`/`SC 13E-3` via `sec_slot()`), ClinicalTrials.gov v2 Phase 2/3 catalysts, USAspending CHIPS/IRA/DOE federal grants & direct loans | `fdic_bank_stress`, `sec_accounting_red_flags`, `sec_capital_events`, `clinical_trial_catalysts`, `federal_grants_loans` |

*\*Optional free keys (`EIA_API_KEY`, `FEC_API_KEY`, `PATENTSVIEW_API_KEY`, `USDA_NASS_API_KEY`, `TRADE_GOV_API_KEY`, `CONGRESS_API_KEY`, `GITHUB_TOKEN`) or public CSV/JSON URLs (`CONGRESS_TRADES_JSON_URL`, `DOL_H1B_LCA_CSV_URL`, `STATE_WARN_CSV_URLS`, `FCC_GRANTS_JSON_URL`, `OSHA_INSPECTIONS_JSON_URL`, `HHS_BREACH_CSV_URL`, `CMS_OPEN_PAYMENTS_JSON_URL`, `NLRB_CASES_CSV_URL`, `REDFIN_HOUSING_TSV_URL`, `STB_RAIL_CSV_URL`); all other feeds run keyless out of the box.*
