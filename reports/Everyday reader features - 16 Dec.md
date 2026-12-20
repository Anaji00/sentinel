# Everyday reader features: pre-registration, 16 Dec 2026

Written before any code. It lists what Sentinel already holds that an ordinary reader would open the app for each morning, ranks candidate
features by usefulness against cost, and fixes for each feature built here what "working" means and how it is judged. Nothing here is a
trading signal, and nothing here feeds an alert, the factor model or the auto-trader.

## 1. What we hold (read-only inventory, 16 Dec, 30-day window unless stated)

| Store | What is there | Reader use |
|---|---|---|
| `events`, headlines | ~30k headlines from ~70 RSS feeds and Alpaca news. Summaries are short: median 75 to 800 characters by feed, `alpaca_news` carries none. Tags carry `subject:stock:<T>` and `exposes:<T>` for stocks named | Headline check |
| `events`, `fred` `macro_release` | Releases after they land, with actual, prior, surprise (`macro_data`) | "Just out" in the timeline |
| `events`, `sec_edgar` / `sec_13d` | 8-K (3,469), 424B prospectuses, S-1 (56), 13D/13G (1,029). **No Form D.** Filing rows carry no issuer address | Private capital needs a new source |
| `events`, `usaspending` | 54 contract events, headline-only; no place fields | Not enough for county spending |
| `federal_awards` | 2,603 awards matched to surveillance vendors (civic page); **no place-of-performance or county field** | Not usable for county spending |
| `material_federal_contracts` | Contracts large against a listed recipient's revenue | Stock pages already use it |
| `earnings_estimates` | Finnhub snapshot, 111 reports due in the next 14 days | Timeline |
| `treasury_auctions` | Results since 2016 (bid-to-cover, yields). Only auctions already held: no forward schedule | Timeline ("just held") |
| `daily_bars` | ~12,250 tickers through the last session | Headline check (what the stock actually did) |
| `insider_transactions`, `form144_notices`, `inst_holdings_13f`, `lobbying_filings`, `census_retail_releases` | Already shown on the filings, money and civic pages | Not repeated here |
| Neo4j, Qdrant | Ownership graph (shown on Follow the Money), news embeddings | Not needed by these three features |

The macro collector records releases only after they publish (`fred_releases.py`); nothing holds a forward release calendar. Finnhub's
economic calendar is premium and was dropped.

## 2. What readers want, and the free sources that fill the gaps

- Earnings dates are the corporate event retail investors follow most; a wrong or missing date cost 24% of respondents in one broker survey
  (Interactive Brokers, 2024). Release days (jobs, inflation, the Fed) are the market-wide equivalent.
- Many retail readers say social and financial media exaggerate; financial news outlets are still the top source (MarketWise, 1,002
  investors). A reader wants to know whether a "soars" headline held up.
- Local relevance is the gap in market apps: none of the mainstream ones say where federal money lands in the reader's county, or which
  private funds and start-ups in their town raised money.

Free, no-key or already-keyed sources checked on 16 Dec (each answered a live probe):

| Source | Gives | Terms |
|---|---|---|
| USAspending `POST /api/v2/search/spending_by_geography/` | Federal spending per county by place of performance, with population and per-capita | Public, no key |
| USAspending `spending_by_category/awarding_agency` and `spending_by_award` with a county filter | Which agencies, and the largest awards, in one county | Public, no key |
| SEC EDGAR full-text search `efts.sec.gov/LATEST/search-index?forms=D&locationCodes=<ST>` | Form D filings by business state, with city (190 in Texas, 1-15 Dec) | Uses `SEC_USER_AGENT` and `sec_slot()` |
| Form D `primary_doc.xml` | Industry group, fund type (private equity, venture, hedge, real estate), amount sold, offering size, investor count | Same |
| TreasuryDirect `TA_WS/securities/upcoming` | Announced auctions with their close date and size | Public, no key |
| FRED `releases/dates` | Scheduled release dates for named releases | Our existing `FRED_API_KEY` |
| federalreserve.gov FOMC calendar page | Meeting dates for this year and next | Public page |

## 3. Candidates, ranked

| # | Feature | Everyday use | Cost | Decision |
|---|---|---|---|---|
| 1 | **What's coming**: earnings, macro releases, FOMC, Treasury auctions, one timeline, plus what came out in the last three days | High: every morning | Low: three public schedules plus tables we hold | Build |
| 2 | **Headline check**: does the headline's claim match the article text and the stock's actual move | High: every story | Medium: rules only, no model | Build |
| 3 | **Local money**: federal spending by county, and private-capital raises (Form D) by state and city | High novelty, weekly use | Medium: two live public APIs, cached | Build |
| 4 | Activist stakes (13D) by company city | Medium | Needs issuer addresses we don't hold | Build (17 Dec, owner's request): F4 |
| 5 | County jobs and unemployment (FRED/BLS LAUS) | Medium | Series per county; extra key use | Build (17 Dec, owner's request): F5, BLS file, not FRED |
| 6 | Model-written "why it moved" for each headline | Medium | Inference cost on every headline | Not now: inference is scarce |

## 4. Pre-registered features and pass marks

### F1. What's coming

- **Sources.** `earnings_estimates` (latest snapshot; companies worth $10 billion or more, plus the watchlist); BLS's per-release schedule
  pages (jobs report, CPI, PPI, JOLTS, employment cost index); BEA's own release schedule (bea.gov/news/schedule, this year and next) for GDP, personal income and PCE, the trade balance and the current account; the
  Fed's FOMC calendar page; TreasuryDirect upcoming auctions. "Just out": stored `macro_release` events (bls, bea and fred sources) and
  `treasury_auctions` results from the last three days.
- **Changed 16 Dec, before any data was judged.** The first draft read release dates from FRED. FRED is not used, because its terms are
  not accepted (releases moved off it on 4 Dec). BLS's schedule pages refuse automated requests that give no contact address; on 16 Dec the
  owner agreed the job may send the same contact User-Agent it sends the SEC, so BLS dates are collected that way. Census releases (retail sales, housing) did not answer when tried and are left out.
- **Behaviour.** One list grouped by day for the next 14 days. A scheduled job (`services/agents/everyday_job.py`, every 3 hours) collects
  each source into Redis on its own; the page only reads what the job stored. A source that failed is named as "could not be read" and one
  the job has not collected yet as "not collected yet", never shown as "nothing scheduled".
- **Pass mark** (judged 23 Dec from the API response and the page):
  1. Each source (company results, BLS, BEA, FOMC, auctions) is present (not missing) on at least 6 of 7 daily checks.
  2. Every FOMC date and every jobs-report, CPI, GDP and personal-income date in the window matches the publisher's own page
     (federalreserve.gov, bls.gov and bea.gov schedules): zero mismatches.
  3. Every auction listed matches TreasuryDirect's upcoming list for that day: zero mismatches.
  4. No earnings row appears that is not in the latest `earnings_estimates` snapshot.

### F2. Headline check

- **Source.** `events` headlines from the last 36 hours (bounded, at most 1,500 rows) and `daily_bars` closes for the stocks they name.
- **Rules, no model call.** A headline is judged only when it names exactly one stock (`subject:stock:` tag). Four checks:
  0. *Which stock.* A warrant, unit or right tag (`PSQLW`) is read as its common stock when that has bars.
  1. *Stated move vs the close.* A stated percentage ("tumbles 26%") is compared with the close-to-close move of the session it refers to
     (the post's own session; the next session for an after-hours post about after-hours trading). Verdicts: *held* (same direction, at
     least 60% of the stated size), *shrank* (same direction, smaller), *reversed* (opposite direction), *pending* (session not closed).
  2. *Strong word vs the move.* "Shares soar", "stock plunges" and similar with no number (the word must follow "shares" or "stock")
     need a close move of at least 5% and
     at least twice the stock's median daily move over the last 20 sessions; milder words ("jumps", "slides", "tumbles", "rallies") need
     2% and one median move. Below that: *overstated*.
  3. *Number not in the text.* A figure in the headline ($ amount, percentage, multiple) with no match within 2% (or the headline's own
     rounding) in the summary, when the summary has at least 400 characters and the headline is not a question. Otherwise: not judged.
  4. *Dropped hedge.* The summary attributes the claim to unnamed sources or calls it tentative ("people familiar", "reportedly", "in
     talks", "considering") while the headline states it flatly.
  Headlines about a week, month or year ("this week", "year to date") are not judged on the move. Wording is descriptive ("closed up 8%
  after a headline saying 26%"), never "false".
- **Pass mark** (judged 23 Dec by the owner on a sample drawn by a fixed seed):
  1. **Precision**: of 40 random flagged items (shrank, reversed, overstated, number not in text, dropped hedge), at least 30 (75%) are
     judged fair by the owner. Below 30 the flag types under 75% are switched off, not re-tuned on the same sample.
  2. **Coverage**: at least 20% of single-stock headlines over the week get a verdict other than "not judged".
  3. **Held accuracy**: of 20 random *held* verdicts, at least 18 are correct against the publisher's quote page.

### F3. Local money

- **Sources.** USAspending (county totals with per-capita, agency breakdown, largest awards) for the latest complete federal fiscal year and
  the year before; EDGAR full-text search and Form D documents for the reader's state over the last 14 days.
- **Behaviour.** The reader picks a state (kept in their browser only; no place a reader looks up is stored on the server) and sees its
  counties ranked by federal dollars per resident, then a county's agencies and largest awards; and the private raises filed by companies
  and funds in that state, by city, split into private equity, venture, hedge, real estate, other funds, and operating companies. Only the
  issuer, city, industry, amount and investor count are shown; the people named on a Form D and their addresses are not. Nothing is fetched while
  the reader waits: the job collects county totals for every state once a day, agencies and awards for up to 120 counties every 3 hours
  (largest first), and Form D listings for every state plus up to 300 documents every 3 hours, every SEC request through `sec_slot()`. An
  item that fails three times is parked for a week and shown as unavailable. Because every state and county is collected on the same
  schedule, the server never learns which place a reader looked up.
- **Pass mark** (judged 23 Dec):
  1. For 5 counties chosen in advance (Los Angeles CA 06037, Travis TX 48453, Cook IL 17031, King WA 53033, Fairfax VA 51059), the
     county total matches usaspending.gov's own map for the same fiscal year within 1%.
  2. For 20 random Form D rows, issuer, city, fund type and amount sold match the filing on sec.gov: at least 19 of 20.
  3. The state Form D count matches EDGAR full-text search for the same dates and state (exact).
  4. No request exceeds the SEC pace (`sec_slot()` on every SEC call) and no request keeps the reader's place.
- **Changed 17 Dec, before any judging (the Brewster case).** Ranking counties per resident put Brewster County, TX first: about 9,500
  people and $6.59bn in fiscal 2026, 58% of it to one border-wall contractor. Counties are now ranked by total dollars by default.
  Each county's detail also reads its largest recipients for the year (USAspending recipient totals, which are the year's obligations,
  not an award's lifetime value). A county where one recipient got more than half its money is flagged with that recipient and its
  largest award and agency. Per resident is still offered, but a flagged county is ranked there on its dollars per resident without that
  recipient, and counties not yet checked are listed after the checked ones. Added pass mark:
  5. In the per-resident view for Texas, New Mexico, Arizona, Virginia and Alaska, no county whose largest recipient had more than half
     its money (checked by hand on usaspending.gov for the top 10 of each) appears in the top 10 without its flag: zero exceptions.

### F4. Activist and large stakes near you

- **Source.** The 13D and 13G events the platform already stores (`events`, source `sec_13d`, about 900 in 30 days across 660 issuers;
  the activist ones feed `rule_event_activist_stake`). No new collector. Each issuer's business address comes from EDGAR's
  `data.sec.gov/submissions/CIK##########.json`, read by the everyday job through `sec_slot()` with `SEC_USER_AGENT`, at most 200 new
  issuers a run, cached in Redis for 30 days. An issuer whose address can't be read after three tries is parked for a week.
- **Behaviour.** For the reader's state: who filed a 13D (activist, intends to influence) or 13G (passive) on a company headquartered
  there in the last 30 days, the stake and its change, the city, and a link to the filing, grouped by city. A company with no US
  address is left out of every state, not guessed. Display only: nothing feeds an alert, a score or the trader.
- **Pass mark** (judged 31 Dec, after a week of running):
  1. **Address**: of 20 random listed rows (fixed seed), the city and state match the company's business address on its EDGAR page: at
     least 19 of 20.
  2. **Stake**: of the same 20, the stake percentage and form (13D, 13G, amendment) match the filing's cover page: at least 19 of 20.
  3. **Coverage**: on each of 5 daily checks, at least 90% of the `sec_13d` events from the last 30 days that have an issuer CIK have a
     resolved address (US or foreign) or are parked.
  4. **Pace**: every submissions request goes through `sec_slot()` (a test asserts it) and no run looks up more than 200 issuers (the
     job's log line).

### F5. County jobs and unemployment

- **Source.** BLS Local Area Unemployment Statistics flat files at `download.bls.gov/pub/time.series/la/`, sent with the
  `SEC_USER_AGENT` contact header (the owner's BLS yes of 16 Dec). Not FRED. The county file `la.data.64.County` is 339 MB from 1990;
  `la.data.0.CurrentU25-29` holds every area from 2025 on in 42 MB. The job reads the current file (and the previous five-year file when
  the 13-month window reaches back into it), keeps county rows only (`LAUCN` series) for the last 13 months, and takes names from
  `la.area`. It checks the file's Last-Modified date once a day and downloads only when BLS has updated it (about monthly). Parsing runs
  in a thread; the result is kept in Redis per state with a 45-day TTL.
- **Behaviour.** For the reader's state: each county's latest unemployment rate, the change on a year earlier, the labour force and the
  number unemployed, with the month and whether BLS marks it preliminary; a county's 13-month line on request. Counties with no figure
  for the latest month show it as missing, not as zero.
- **Pass mark** (judged 31 Dec):
  1. For the 5 counties chosen in advance for F3 (06037, 48453, 17031, 53033, 51059), the latest-month rate, labour force and
     unemployed match BLS's own series for that county (data.bls.gov, series LAUCN<fips>0000000 followed by 03, 06 and 04): exact, 5 of 5.
  2. **Coverage**: at least 3,100 counties carry a latest-month rate.
  3. **Month**: the latest month shown equals the latest county month BLS has published, on each of 5 daily checks.
  4. **Pace**: at most one data download a day (the job's log); a day with no BLS update downloads nothing.

### F2 dry run, 16 Dec (before the judged week)

The rules were run read-only over the 72 hours to 16 Dec 21:47 UTC: 1,349 unique headlines naming a stock, 1,080 naming exactly one.
The first draft flagged 46. Reading them showed four kinds of wrong flag, fixed before go-live; the judged week (17-23 Dec) is new data:

- A strong word about something other than the share price ("Tanker Sinks After Attack", tagged FRO): word-only claims now need
  "shares" or "stock" before the word.
- A move over several weeks written out ("Fell 23% in Six Weeks") or a year-to-date list ("up 81%, 43% YTD"): spelled-out periods and
  the text just after a stated percentage now count as the horizon.
- Figure checks on short summaries and on question headlines: the floor rose from 200 to 400 characters and questions are skipped.
- Warrant tags (YDESW, FBYDW, PSQLW) compared the warrant's move: read as the common stock.

After the fixes: 26 flagged, 122 check out, 138 of the 1,080 single-stock headlines judged (13%, under the 20% coverage mark; most
single-stock headlines make no move or figure claim). Most flags are stated moves that shrank by the close ("NN gains 13%": closed
+3.6%). Upstream tagging errors remain and will count against precision: a STMicro story tagged AMZN, a BBC licence-fee story tagged
as the stock BBC, a European gas story tagged MWH. Tagging belongs to the enrichment service and is not changed here.

## 5. What is not done here

- No alert, Kafka topic, score or trade uses any of this.
- No model call: all three features are rules and public data.
- Nothing is stored in TimescaleDB; the job keeps public sources in Redis with expiry times (calendar 3 days, county totals 10 days,
  county detail 21 days, Form D documents 30 days).

Sources for section 2: [Interactive Brokers survey](https://www.interactivebrokers.com/campus/?p=211134),
[MarketWise survey coverage](https://www.wsoctv.com/news/fomo-vs-fear/J4NU6ZTMH43OZGKHVVSYTG2MIQ/),
[Betterment retail report](https://www.betterment.com/retail-report),
[USAspending API endpoints](https://api.usaspending.gov/docs/endpoints),
[EDGAR full-text search FAQ](https://www.sec.gov/edgar/search/efts-faq.html).
