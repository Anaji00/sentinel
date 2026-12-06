# Expansion options, 5 December 2026

Asked for: ways to widen what Sentinel can do (emerging markets, new features, new domains). **Research only.** No code, service, setting or other
file was changed, nothing was committed or restarted, no test was run. Database figures come from small read-only queries on 5 December.

How far to trust the outside facts: terms marked **read** were read on the source's own page (some through a fetch helper that summarises);
**search** means I saw only search-result summaries; **not read** means exactly that. I am not a lawyer. Effort figures are my estimates.

## The short version

1. The biggest gap is not a missing country. **Sentinel already holds foreign stocks it can barely see.** 109 of the 1,000 most traded names are
   foreign filers, and 57 of the 566 symbols the paper account ordered in the last 40 days are foreign filers.
2. Much of the emerging-market price data is **already stored**: country and emerging-bond ETFs, mostly from January 2016.
3. **Before adding sources, check some current ones.** Alpaca's market-data agreement (updated 19 October 2026), Yahoo's terms and FINRA's site
   terms contain clauses that Sentinel's present use may not satisfy.
4. First three: **(A) see the foreign names already held, (B) an emerging-markets view from data already stored, (C) find out whether foreign-company
   accounts can be had.** None needs a model call.

## What I measured

| Measured | Result | How |
|---|---|---|
| Top 1,000 names by median daily dollar volume, last 35 days | 885 domestic, **109 foreign**, 6 partnerships | `daily_bars` joined to `company_profile.issuer_kind` |
| Of those, with an assets, equity or net-income fact filed in the last 200 days, by the model's own join | domestic **860 of 885**, foreign **0 of 109** | `fundamental_facts` joined to `issuer_ticker` |
| Why | The collector keeps only forms 10-K and 10-Q and the `us-gaap` and `dei` vocabularies | `shared/utils/fundamentals_pit.py` `FORMS`; `company_facts.py` `extract` |
| Live SEC filing stream | 8-K, S-1 and 424B only; foreign companies report events on **6-K**, which I found no collector for | `edgar_firehose.py` `FIREHOSE_FORMS`; text search of `services/` |
| Foreign names ordered by the paper account, last 40 days | 57, among them TSM, ASML, BIDU, INFY, HDB, IBN, PBR, NOK, UMC, XP | `auto_trade_orders` (509 domestic, 4 unlabelled) |
| Country, emerging-bond and currency ETFs in `daily_bars` | FXI, MCHI, KWEB, INDA, EWZ, EWT, EWY, EWW, EZA, TUR, KSA, EIDO, THD, EPOL, ECH, EPU, EWM, EPHE, VNM, QAT, UAE, ARGT, EMB, EMLC, PCY, CEW, UUP: 4 Jan 2016 to 4 Dec 2026. **EEM and VWO start only 8 Nov 2021** (cause not looked into) | query by ticker |

"Foreign" means files a 20-F or 40-F and no 10-K. It includes Canadian and European companies, so it is wider than "emerging".

**What this means for the book.** For a foreign name, the model's two accounting inputs have nothing current behind them, and the 09:40 veto on
adverse 8-Ks has no 8-K to see (the divergence veto still applies). I did not measure whether foreign names have done better or worse in the book.

## What already exists, so it is not proposed as new

- Headlines mapped to 12 country ETFs (`headline_mapping.py`); conflict zones with GDELT volume; a country and chokepoint risk index; Nikkei Asia
  and SCMP among the news feeds.
- Ships, flights, Sentinel-1 radar, IMF PortWatch, USGS earthquakes, optional ACLED and NASA FIRMS, Polymarket and Kalshi, OFAC screening,
  CFTC, Treasury auctions, Reg SHO, court dockets, lobbying and federal contracts, and 24 patterns with follow-ups.
- **Tried and failed:** nine alternative-data tests against returns; linked-company drift; news tone as a model input; the model filing reader (T1(b));
  model price calls; fundamentals-style new inputs in the October trials. **Ruled out earlier:** satellite car counts, free card-spending data,
  sector-ETF-against-constituents trading, intraday scanning without a new test. **Removed by the owner:** the cyber domain.

## Ranked options

"Model calls" means language-model inference. Memory figures are guesses to be measured before a limit is set.

| Rank | Option | Kind | Effort | Model calls | Extra memory |
|---|---|---|---|---|---|
| 1 (A) | Foreign-company filing watch and a "what can we see" panel | Emerging markets, risk | 3-5 days | None | Under 100 MB in `collector-filings` (512 MiB, at 238 now) |
| 2 (B) | Emerging-markets view from stored data, plus official FX | Emerging markets, feature | 2-4 days | None | Negligible |
| 3 (C) | Foreign-company accounts: coverage probe | Emerging markets, model | 1-2 days probe | None | One-off job |
| 4 | Alert scoreboard: which alert families were followed by anything | Feature | 2-3 days | None | Negligible |
| 5 | Country page | Feature | 3-4 days after B | None | Negligible |
| 6 | Emerging-country news volume (GDELT) | Domain | 2-3 days | None | Small |
| 7 | Country macro and sovereign context | Emerging markets | 3-5 days | None | Small |
| 8 | Disaster alerts (GDACS) | Domain | 1-2 days | None | Small |
| 9 | Organised-violence record (UCDP) | Domain | 1-2 days plus a token request | None | Small |
| 10 | Farm export sales (USDA) | Domain | 2-3 days | None | Small |
| 11 | Shadow ranking of country ETFs, paper record only | Research | 2 days plus months of waiting | None | Small |

### A. Foreign-company filing watch, and a panel of blind spots

- **Adds:** 6-K, 20-F, F-1/F-3 and delisting notices (Form 25) for foreign names, first for those held or scored. A per-name panel saying which
  inputs exist: accounts, event filings, news, options, borrow, insider reports. It makes the hole visible for every name, not only foreign ones.
- **Source and terms:** SEC EDGAR. Its API page (read) needs no key and allows automated access under SEC's fair-access policy. Use `SEC_USER_AGENT`
  and `sec_slot()`.
- **Also new this year:** directors and officers of foreign private issuers have had to file Forms 3, 4 and 5 since **18 March 2026**
  ([SEC fact sheet](https://www.sec.gov/files/34-104903-fact-sheet.pdf), search). Some may be exempt; reports conflict. Sentinel's Form 4 poll may
  already receive them: **not checked.** Insider history for these names starts only then, so the proven insider cells must not be assumed to carry over.
- **How:** rules on titles and text for a few types (share sale, delisting or deficiency notice, auditor change, restatement, halt). 6-Ks are free
  text with no item codes, which is the hard part.
- **Measure before trusting:** capture at least 99% of 6-Ks listed in EDGAR's daily index for the held names over 20 sessions; hand-check 200
  classified filings and show a type only at precision 0.90 or better; then record the size of the 1 and 5 session move against matched names (t of 2
  or more over at least 40 dates). Write this down before looking.
- **Risks:** many 6-Ks are routine or duplicate a home-market release; non-English exhibits; a weak rule would add noise. Record and warn only.
  **Using it as a veto changes execution and needs your approval.**

### B. Emerging-markets view from data already stored

- **Adds:** one screen: each country ETF's move against the S&P 500 and against emerging markets as a whole, the dollar, emerging dollar bonds (EMB,
  PCY) and local-currency bonds (EMLC), the foreign names held per country, matching headlines and prediction-market odds. Rules and arithmetic only.
- **Sources and terms:** prices are Alpaca data already stored (see the terms section before showing them to anyone else). Official daily FX from the
  [Federal Reserve H.10](https://www.federalreserve.gov/releases/h10/current/): XML download offered, and the Board's
  [disclaimer](https://www.federalreserve.gov/disclaimer.htm) says its site content is public domain, with attribution requested (read). The
  preformatted download packages retire 31 March 2027, so build on the XML file.
- **Needed alongside:** a curated symbol-to-country table for the foreign names (the stored state-of-incorporation code is often a tax domicile such
  as Cayman, so it is not the country of business); find out why EEM and VWO are short.
- **Measure:** it is descriptive. Check the figures against the stored bars; any claim that a country move predicts something needs its own registration.
- **Risks:** ETF moves mix currency, local market and US trading hours. ETFs are **context only**: the traded account never holds them.

### C. Foreign-company accounts: a coverage probe

- **Adds:** knows whether the 109 empty names can be filled. SEC's data service includes the `ifrs-full` vocabulary and XBRL from 20-F, 40-F and 6-K
  (read); it does not say how many 6-Ks carry it.
- **Do first:** a throwaway script over those names: which have facts, in which vocabulary, in which currency, how often, how stale. No writes to
  `fundamental_facts`.
- **Trap:** the model reads that table. **Merely widening the collector's form list would change live model inputs without a test.** Store apart, or
  filter, until a registered walk-forward trial passes and you approve.
- **Other catches:** non-USD reporting needs FX as of the filing date (B's source helps); many file full accounts once a year, and the model drops
  facts older than 200 days; ADS ratios already distort some market caps (`market_cap.py` keeps a curated list).
- **Measure:** probe passes if at least half the 109 have point-in-time annual figures from 2018 on. Then the usual model gate. Honest odds: the
  fill may be partial and the gain small.

### 4. Alert scoreboard

- **Adds:** one page per alert family: how many fired, how many were followed by a larger move than usual, how many dates, "too few" where true.
  Follow-ups have been recorded since 5 December. The gap named in today's pattern plan was that no alert carried a record of what happened next.
- **Terms, cost:** internal data, no model. **Measure:** it is the measure; fix the displayed statistic before the first reading (7 December onwards).
- **Risk:** reading early results as proof.

### 5. Country page

B plus the country risk index, conflict zones, chokepoints, earthquakes and open scenarios for one country. Worth building only if B gets used.
Cheap, no new source, no claim to test. Risk: another screen to maintain; 40 API routes already have none.

### 6. Emerging-country news volume

- **Source and terms:** [GDELT](https://www.gdeltproject.org/about.html): unlimited use including commercial, with a citation and link (search).
- **Adds:** unusual article volume per country against its own history.
- **Catch:** GDELT is already rate-limited for the conflict zones (the collector waits 15 s between calls and backs off). Each country adds calls;
  measure headroom first. **Measure:** the share of spikes a hand check calls a real event, 50 cases, bar 0.7. No return claim.

### 7. Country macro and sovereign context

| Source | Gives | Terms | Verdict |
|---|---|---|---|
| World Bank | Annual and quarterly country indicators, governance, debt | [Dataset terms](https://www.worldbank.org/en/about/legal/terms-of-use-for-datasets) (read): CC BY 4.0 by default, but **the APIs may not be used to facilitate commercial uses**; some series carry third-party terms | Usable for personal research; check each series |
| Banco Central do Brasil | Brazil rates and FX | [Dataset page](https://dadosabertos.bcb.gov.br/dataset/10813-taxa-de-cambio---livre---dolar-americano-compra) (read): ODbL, which has share-alike duties; 10-year query cap | Usable; mind share-alike |
| Banxico | Mexico rates and FX | Needs a token (search); terms not read | Owner sign-up |
| Frankfurter | FX from many central banks | [Site](https://frankfurter.dev/) (read): no key, commercial use and storage allowed; each underlying provider's terms still apply | Backup to H.10 |
| BIS statistics | Credit, debt, policy rates | Search: broad reuse with attribution. Terms page refused the fetch (403) | Read in a browser first |
| ECB | Euro reference rates | Page returned 503 | Not checked |
| IMF | Macro | [Terms](https://www.imf.org/en/about/copyright-and-terms) (search): automated bulk download needs permission; commercial reuse needs permission | Wait for the PortWatch email answer |
| US Treasury TIC | Foreign holdings by country, monthly | Government files (search); terms not read; series break in Feb 2023 | Context only |

**Sovereign risk, plainly:** I found no free, clearly licensed emerging-market sovereign spread series. The usual indices are commercial, and the ICE
spread series on FRED fall under the FRED question already open. The workable proxy is EMB or PCY against US Treasuries from stored bars. It is a
price proxy, **not a spread**, and should be labelled so. Most of this table is slow data: useful as background lines, useless for daily alerts.

### 8-10. New domains, context only

| Option | Adds | Terms | Measure | Risk |
|---|---|---|---|---|
| GDACS | Floods, cyclones, droughts near mapped sites and ports; widens today's earthquake layer | [Quick-start](https://data.gdacs.org/Documents/2025/GDACS_API_quickstart_v1.pdf) (search): free with attribution. [Terms page](https://www.gdacs.org/About/termofuse.aspx) (read) is silent on automated and commercial use | Hand-check 50 site matches | Automatic alerts; low value for a stock book |
| UCDP | A second, academic conflict record | [API page](https://ucdp.uu.se/apidocs/) (read): free, token by email, 5,000 requests a day; **data licence not stated there** | Agreement with GDELT and ACLED | Lags; overlaps what exists |
| USDA export sales | Weekly US farm exports by destination, a real emerging-market demand signal for grains | New query system needs no login (search); use terms not read | Context; a commodity test would need registration | Nine alternative-data tests failed; expect context value only |

### 11. Country ETF shadow ranking

A paper record, never traded, of a plain momentum ranking of the stored country ETFs, registered before the first reading. I found no net-of-cost
evidence in this pass. It adds a trial and needs months. Do it only if emerging markets become a lasting interest.

## First three, in order

1. **A, panel first.** The blind-spot panel is a day and tells you how large the problem is for every holding. Then 6-K capture, then classification.
2. **B.** Cheapest real widening: the data is on disk.
3. **C's probe.** One or two days to learn whether a model trial is even possible.

All three wait for the current uncommitted work to be gated and committed. None changes sizing, caps, the kill switch or execution.

## Terms to settle before expanding (existing sources)

**Superseded in part by `Terms check - 5 Dec.md`:** the Alpaca Market Data agreement in the first row does not appear to govern data that comes with a
brokerage account (its section 2(b)); the Alpaca account agreements do. Read that file for the current position.

This is not an accusation of breach. It is what the texts say and what I did not read.

| Source | What the text says | What Sentinel does | Not established |
|---|---|---|---|
| **Alpaca** [Master Market Data agreement](https://files.alpaca.markets/disclosures/library/Alpaca+-+Market+Data+-+Master+Services+Agreement.pdf), updated 19 Oct 2026 (text extracted and searched, not read whole) | Unless product terms say otherwise: individuals use data for **personal, non-commercial** purposes; **no redistribution**, including derived or delayed forms; "non-display use" includes analytics, automated trading and use by any AI tool; section 9(i) bars giving data to an AI tool that may keep or train on it, and using it to **train or evaluate** an AI tool | Sends market context to hosted models, grades agents against Alpaca prices, offers an optional public frontend | The product terms, the trading API agreement and what a free paper account permits. **Read these first** |
| **Yahoo** [terms](https://legal.yahoo.com/us/en/yahoo/terms/otos/index.html) (read) | No collection by automated means without prior permission; limits on commercial reuse and redistribution | Chart endpoint in `collector-macro`, `commodities.py`, a radar route and the backtester | Whether any permission applies |
| **FINRA** [site terms](https://www.finra.org/terms-of-use) (read) and [API terms](https://developer.finra.org/finra-api-terms-service) (read) | Site: no robots, no storing without consent, non-commercial only. API: allowed with **issued credentials**; no redistribution | Daily short-volume files from `cdn.finra.org`; short interest from `api.finra.org` with no credential in the request headers. **Both feed model inputs** | Whether the site terms cover the daily files (their page names no terms) |
| **Nasdaq Trader** [disclaimer](https://www.nasdaqtrader.com/Trader.aspx?id=CopyDisclaimMain) (read) | No copying or storing without written consent beyond personal single copies | Reg SHO list | Whether the list has its own terms |
| **ACLED** [content usage](https://acleddata.com/contentusage), [EULA](https://acleddata.com/eula) (search) | Commercial users need a licence; AI uses restricted | Optional collector, idle without a key | Read before adding a key |
| Google, Groq free tiers | Not read in this pass | Receive the prompts | Whether prompts are retained or trained on; it bears on the Alpaca clause |

FRED, IMF and FINRA questions were already open; the Alpaca and Yahoo clauses I did not see raised in the reports I read. **If Sentinel is ever shown
to other people or sold, settle all of these first.** That limits "expanding scope" more than any engineering does.

## Limits that apply to every option

- **Inference:** none of the ranked options adds a model call. Anything that later wants one (summarising 6-Ks, translating exhibits) must state its
  trigger, cap, admission check and reader, and the filing reader has already failed its first test.
- **Memory and disk:** Docker has about 25 GiB. Correlation has peaked near its 3.5 GiB limit, the factor model uses 8, and heavy scans have crashed
  the database. `C:` was 91% full with 89-90 GB free. Add collectors to existing services only after measuring, and load history month by month.

## What I would not do

| Not this | Why |
|---|---|
| Scrape local emerging-market exchanges | NSE India's [terms](https://www.nseindia.com/nse-terms-of-use) bar automated collection (search). Other exchanges not read |
| Home-market price against ADR premium | Needs home prices; I found no free source whose terms clearly allow it. Yahoo's do not; Stooq has quotas, a key, and unread terms |
| Add emerging-market names or ETFs to the traded book | The book is single stocks the model ranks; any change of scope needs your approval and a tested reason |
| Let a language model score country or sovereign risk | Scarce inference, nothing to grade it against soon, and no agent has passed its bar |
| OpenSanctions, Cloudflare Radar | Non-commercial licences (search) |
| IODA internet outages | No terms found |
| UN Comtrade feeds | Licence restricts automated redistribution (search); data is slow |
| More alternative-data feeds in the hope of returns | Nine registered tests, nine fails |
| Bring back cyber, or buy any feed | Removed by you; free data only |
| Many new domains at once | Today's 24 patterns have no record yet, and 5 December's work is still being gated |

## Decisions for you

1. Whether to have the Alpaca, Yahoo and FINRA terms checked properly (recommended before any expansion).
2. Whether to build A (recommended), then B, then C's probe.
3. Whether personal-use-only is acceptable for new sources, or each must also allow commercial use.

## Not done

No collector was written or tried against a new source. No IFRS or 6-K sample was pulled. Foreign names' past results in the book were not measured.
Emerging-market return research was barely searched (one search, ADR overnight effects only). I read the main documents and the recent reports in
part, not all 100-odd files, so an idea here may have been raised somewhere I did not open.
