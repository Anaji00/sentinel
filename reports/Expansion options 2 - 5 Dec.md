# More expansion options, 5 December 2026

Second pass after `Expansion options - 5 Dec.md` (call it report 1). **Research only.** No code, service or setting changed; nothing committed or run
against the live system. Terms and facts come from search-result summaries unless marked **read**; I opened no page in this pass, so every terms line
below is **search level and must be read on the source's own page before building.** I am not a lawyer. Effort figures are my estimates.

## The short version

1. **The US filings side is already well covered.** I checked the code: 13F (`thirteen_f.py`), 13D/G (`beneficial.py`, `activist_13d_job.py`), Form 144
   (`form144.py`), Form 4 and ownership, FDA approvals (`catalysts.py`, openFDA), the Federal Register (`collector-macro/regulatory.py`), CBOE chains,
   Wikipedia and Reg SHO are all there. Most "new filing source" ideas are not new. Report 1's top three (A, B, C) still stand as the best use of time.
2. **The honest new finds are small:** SEC N-PORT fund holdings, SEC fails-to-deliver, and two event feeds (NHTSA recalls, ClinicalTrials.gov).
3. **The better return is probably features that use data you already hold**: an exposure page for the book, and a source and terms register.
4. **Evidence on emerging-market trading is not encouraging** (below). That supports keeping emerging markets as context, not as a new trading idea.

## What the outside evidence says (search level; I opened none of the papers)

| Finding | Use for Sentinel |
|---|---|
| A 1996-2017 study of country-selection strategies found alphas in value, momentum and liquidity, but transaction costs were "largely lethal" to returns | Do not build a country-ETF trading idea (report 1, option 11). Costs kill it on paper |
| A thesis reports US-traded emerging-market ETF returns predict next-day returns of local indices in 18 countries | Not usable: the book holds US-listed single stocks, not local markets. Not peer reviewed |
| A study back to 1871 finds international market returns mostly unpredictable out of sample, except technical indicators, with more predictability in emerging and frontier markets | Context only; one study, not read |
| A multiverse study says few cross-country factors survive bootstrap and out-of-sample tests (size, dividend yield, short-term momentum, sovereign risk) | Cross-country patterns are fragile; any such idea needs a registered test |

I found no net-of-cost evidence that a free-data emerging-market signal would help a US-listed stock book. I did not search the ADR-premium literature.

## New data options

| Rank | Option | Adds | Source and terms | Effort | Model calls | Memory |
|---|---|---|---|---|---|---|
| 1 | **N-PORT fund holdings** | Which funds hold which names, including emerging-market and country funds holding the foreign names you trade; changes between months | [SEC data sets](https://www.sec.gov/data-research/sec-markets-data/form-n-port-data-sets): quarterly zips, public information, listed on data.gov as public domain (search). SEC use policy not read | 3-4 days | None | Large zips: stream one quarter at a time in a job, not in an API container |
| 2 | **SEC fails-to-deliver** | Settlement stress per name, twice a month, next to short interest and Reg SHO | [SEC page](https://www.sec.gov/data/foiadocsfailsdatahtm): pipe-delimited files since 2004; SEC says no accuracy guarantee and that fails are not evidence of abusive shorting (search). Terms of use not found | 1-2 days | None | Small |
| 3 | **ClinicalTrials.gov** | Trial status and date changes for biotech names, a leading event beside the FDA approvals you already collect | Free JSON API v2, no key (secondary sources). **No official public-domain or rate statement found**; the old terms page asks that automated queries not exceed a human's pace | 2-3 days | None | Small |
| 4 | **NHTSA recalls** | Recall campaigns by make, matched to car makers and suppliers | [NHTSA datasets](https://www.nhtsa.gov/node/102181): keyless API (secondary sources). Terms not read. CPSC and EPA ECHO not checked | 2 days | None | Small |
| 5 | **Form D / Regulation A** | Private raises and small offerings | SEC data sets, public domain (search) | 2 days | None | Small |

Notes on these:
- **None is a return signal.** Nine alternative-data tests failed. Treat each as context or an event record; any claim that it predicts something needs
  its own registered test (write the statistic, the dates and the bar first).
- **N-PORT is slow.** Funds file monthly and the public data comes weeks later, so it describes ownership, not news. Its real use is to see who holds
  the foreign names and how crowded they are. Check first how many of the held foreign names it covers (a read-only join, an afternoon).
- **Fails-to-deliver** joins the short-data family whose terms are already open (FINRA). SEC's side looks cleaner than FINRA's, but I did not read it.
- **Form D and Regulation A:** mostly private companies; weak for a listed-stock book. Listed for completeness, I would skip them.
- Matching manufacturer or sponsor names to tickers is where past feeds went wrong (wrong-company matching was fixed on 5 December). Use curated tables and
  measure match precision on 50 hand-checked cases (bar 0.9) before showing any alert.

## Product features that need no new data

| Rank | Feature | Adds | Measure before trust | Effort | Risk |
|---|---|---|---|---|---|
| 1 | **Country and foreign-filer rows in the existing book exposure** | **Corrected after checking the code:** `/portfolio/b1-exposure` (beta by leg, volatilities, heaviest sectors) and `/portfolio/exposure` (shock to market, rates, oil, metals, dollar) already exist. What is missing is the country-of-business and foreign-filer share, with foreign names flagged by report 1's blind-spot panel | Shares sum to the book; spot-check 20 names against the country table | 1 day once the table exists | Reads positions only. Needs the country table from report 1 (B) |
| 2 | **Source and terms register** | One table: each source, last event, terms status, who decided, date. Makes the terms work durable and shows stale feeds | Row count equals the collector list | 1-2 days | Another page to keep current; keep it generated from a single file |
| 3 | **"As of" replay for a case** | Show exactly what Sentinel knew at a given time for an alert or pick, for review and for judging agents | Rebuild 20 past cases and compare to what was sent | 4-6 days | Part of this may exist in the case files; check before scoping |
| 4 | **Per-input attribution of paper results** | Which model inputs the winning and losing picks leaned on | Attributions sum to the pick's score | 3-4 days | Reading early results as proof; show counts and "too few" |

I did not check how much of 3 already exists in `case_file`, or what `calendar.py` covers (an earnings and event calendar for held names may also exist).

## Third pass: more areas to collect (added later on 5 December)

Existing collectors I confirmed by file name: crypto, retail attention, economic calendar, FRED and publisher releases, Treasury auctions, CFTC, contracts,
Wikipedia, GDELT-based conflict news, ADS-B, AIS, radar, prediction markets. Existing pages: markets, intel, scan, filings, stock, watch, performance,
calls, agents, audit, operations, osint. Existing API routes include screener, calendar/earnings, backtest, reports, sector-week, portfolio risk and exposure.
All terms below are **search level**.

| Area | Source and what search showed | Adds | Verdict |
|---|---|---|---|
| Airport delays and ground stops | FAA [NAS status](https://nasstatus.faa.gov/api/airport-status-information) XML; unauthenticated per third-party summaries; no official terms found | Operational stress for airlines and airports, a cross-check on the ADS-B layer | Cheap (1-2 days), but I could not confirm terms. Low value for a stock book; skip unless airline names become a focus |
| Electricity demand and generation | EIA-930 hourly data through the EIA API; free key; EIA says use follows its [Copyrights and Reuse page](https://www.eia.gov/opendata/documentation.php) (not read) | Regional demand and generation mix as context for utilities and energy names; you already collect EIA oil data, so the key and habit may exist (not checked) | Context only; worth a look if utilities matter. 2-3 days |
| Bank health | FDIC BankFind API, listed on data.gov under the US public-domain label; Fed H.8 weekly bank balance sheet (terms not found) | Slow bank-sector stress context (deposits, loans, unrealised losses) next to the sector-week page | Slow data, but legally the cleanest of this table. 2-3 days |
| Funding markets | NY Fed reference rates and primary dealer statistics. **Terms are real:** use falls under the NY Fed's [Terms of Use](https://www.newyorkfed.org/privacy/termsofuse), with disclaimers and indemnity, and it does not endorse republication; whether the API needs credentials was not confirmed | A government route to rates data if the FRED question stays open | Read the terms before building |
| Treasury finances | Treasury FiscalData, keyless per third-party summaries; the Fiscal Service's generic API terms reserve the right to change or discontinue it | Debt, cash balance and auction context beyond what the auction collector gives | Low value; skip |
| Consumer product recalls | CPSC recalls API since 1973, XML or JSON; free, a SaferProducts key is requested | Event record for consumer-goods names, same matching risk as NHTSA | Context only, same caution |

**None of these is a return signal; each is context or an event record.** The two I would consider are bank health (cleanest terms) and electricity
demand (context for names you already trade), and only after report 1's A, B and C.

### More features (no new data), after checking what exists

| Feature | Adds | Measure | Catch |
|---|---|---|---|
| Blind-spot panel on the stock page | Which inputs exist for this name (accounts, filings, news, options, borrow, insiders) | Spot-check 30 names against the tables | Same as report 1's A, shown on the `stock/[ticker]` page |
| Drawdown post-mortem | For any day the book lost more than X, split the loss by name, sector, beta and foreign filers | The parts sum to the day's change | I did not check whether the performance page already does part of this |
| Alert family scoreboard on the operations page | Fired, followed by a larger move, "too few" where true | Fix the statistic before the first reading | Report 1's option 4; early readings are not proof |
| Source and terms register | As above | Row count equals collector count | Keep it generated from one file |

## What I would not do

| Not this | Why |
|---|---|
| Congressional trade disclosures | The Senate system makes users agree to a bar on obtaining or using reports for **any commercial purpose** (search; 5 U.S.C. 13107). Whether private trading research counts is unclear, and the portal needs an agreement click per session. Ask first or skip |
| Country-ETF momentum as a shadow strategy | Evidence above says costs remove the edge |
| Local emerging-market exchange feeds | Terms (report 1); not needed for a US-listed book |
| Language-model summaries of new feeds | Scarce inference; nothing to grade them against; the filing reader already failed its first test |
| Several new feeds in one release | 24 patterns still have no outcome record; 5 December's work is only now being gated |

## Order I would take

1. Report 1's A (blind-spot panel first), because it also feeds feature 1.
2. Feature 1 (book exposure page) and feature 2 (register): small, use stored data, no claim to test.
3. N-PORT coverage join: one afternoon read-only, then decide.
4. Report 1's B, then C's probe.

Everything waits for the uncommitted work to be gated and committed. None changes sizing, caps, the kill switch or execution.

## Open items that block more than they cost

- **FINRA credential:** the new short-interest collector change is written but FINRA now answers "Account is locked or cancelled" for the credential in
  `.env`. The collector is not deployed with it. Only the owner can unlock or reissue it with FINRA.
- Yahoo, Nasdaq Reg SHO and the unsent emails (report `Terms emails - drafts - 5 Dec.md`) are still the owner's decisions.

## Not done

No page was opened in this pass: all terms are from search summaries. N-PORT coverage of your holdings was not measured. I did not check EPA ECHO, USDA
drought data, TSA throughput or the Fed's H.4.1 and its reuse terms, nor non-US official statistics beyond report 1. The third pass found that part of my
first-pass feature 1 already existed; other ideas here may too, since I read only route names and two route bodies.
