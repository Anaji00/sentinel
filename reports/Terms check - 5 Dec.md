# Terms check on sources Sentinel already uses, 5 December 2026

Asked for after `Expansion options - 5 Dec.md`. Reading and read-only checks; no code, setting or service changed. **I am not a lawyer**; this says
what the texts say, what Sentinel does, and where they appear to differ. Alpaca's agreements were extracted from its PDFs on this machine and
searched; I read the clauses quoted below, not every page. Other pages were read through a fetch helper that summarises.

## Verdict

| Source | Standing for private, personal use | If anyone else sees it, or it earns money | Needs action |
|---|---|---|---|
| FINRA short interest (`api.finra.org`) | **Does not match the terms**: they require FINRA-issued credentials; Sentinel sends none | Not allowed | **Yes** |
| Yahoo (chart endpoint, RSS) | **Does not match**: automated collection needs permission | Not allowed | **Yes** |
| Nasdaq Reg SHO list | **Appears not to match**: site terms bar storing without consent | Not allowed | Yes, small |
| Alpaca market data | Personal use fits | Needs written consent, or notice | **Yes, if others have access** |
| FINRA daily short volume files | Unclear: the files carry no terms of their own | Unclear to not allowed | Ask FINRA |
| Google Gemini free tier | Allowed, but prompts are used by Google and may be read by people | Allowed for business use; paid tier required if users are in the EEA, UK or Switzerland | Know it; decide |
| Groq | Fine: no training on inputs, no retention by default | Allowed inside your own application | No |

## 1. Alpaca: a correction to the earlier report

The earlier report led with the Market Data agreement of 19 October 2026 and its AI-tool clause. **That overstated its reach.** Section 2(b) of that
agreement says market data that comes with a brokerage account, including the Basic and Pro plans, stays governed by the brokerage agreements until
Alpaca says otherwise. So the AI-tool and "non-display" clauses should not apply to Sentinel's Basic data today. Two things not settled: whether a
**paper-only** account counts as a brokerage account (Alpaca's
[paper trading page](https://docs.alpaca.markets/us/docs/paper-trading) does not say), and whether Alpaca has sent any notice moving you over. Also,
that page says a paper-only account is entitled to **IEX data only**, while Sentinel reads consolidated (SIP) history. If your account is paper-only,
that needs checking. A funded or approved brokerage account would be a different case.

What does appear to apply:

| Document | Says |
|---|---|
| [Customer Agreement](https://files.alpaca.markets/disclosures/library/AcctAppMarginAndCustAgmt.pdf) (v26, 2026), section 30 | Market data is for non-professionals; no reproducing, distributing, selling or "commercially exploit" without Alpaca's written consent |
| [Terms and Conditions](https://files.alpaca.markets/disclosures/library/TermsAndConditions.pdf) (file dated 2021 in its metadata) | Personal, non-commercial use. Making it available to others through your own application needs **30 days' written notice** to Alpaca first |
| [NYSE display agreement](https://files.alpaca.markets/disclosures/library/NYSE+Market+Data+Display+Services+Agreement.pdf) (2013), if applicable | Non-professional means personal, non-business use; the subscriber must not pass data to anyone else |

**What Sentinel does:** the API is reachable from the internet now (Tailscale Funnel, `/api/v1` and `/health`, confirmed by `tailscale funnel status`).
Sign-up is closed. The database holds **3 accounts: one admin and two viewers** (last viewer sign-in 4 October). I did not read who they are.

- **Owner confirmed on 5 Dec that all three accounts are theirs**, so this is private use and nothing is needed beyond keeping it that way.
  (Original wording follows.)
- If all three are you: private use; nothing to do beyond keeping it that way.
- If either viewer is someone else: that is showing Alpaca data to others. Disable the account or write to Alpaca.

**The future clause:** if Alpaca ever moves your data to the new agreement, section 9(i) would bar giving it to AI tools that keep or train on it and
using it to evaluate AI tools, unless product terms permit. That would reach agent grading and, on Gemini's free tier, prompts. Worth one email to
`marketdata@alpaca.markets` asking which agreement governs a free account used this way.

## 2. FINRA

- The [equity data terms](https://developer.finra.org/specific-terms-equity-data) cover all datasets in the `otcMarket` group, which is the group in
  Sentinel's address (`short_interest.py`). They require valid access credentials and limit use to non-commercial; onward sharing is allowed only
  for non-commercial use, with attribution and no fee. The [API terms](https://developer.finra.org/finra-api-terms-service) (19 March 2026) likewise
  require FINRA-issued credentials and forbid scraping tools. The code sends none, and its own comment says no key is needed. That the server answers
  without one is not permission.
- **Fix:** you create a free individual account and a "Public" API credential (FINRA says these are not meant for commercial purposes); then a small
  code change adds the token. Days-to-cover is a model input, so the change must return the same rows; check one settlement date both ways.
- **Daily short-volume files** (`cdn.finra.org`, also a model input): the [files page](https://www.finra.org/finra-data/browse-catalog/short-sale-volume-data)
  offers them for download and states no terms for them. The [website terms](https://www.finra.org/terms-of-use) bar robots and storing without
  consent. Whether those cover the files is the open question; ask FINRA in writing. The same data is offered through the Query API, which with a
  credential may be the cleaner route (not checked).

## 3. Yahoo

The [general terms](https://legal.yahoo.com/us/en/yahoo/terms/otos/index.html) bar collecting by automated means without prior permission and limit
commercial reuse. The separate [developer API terms](https://legal.yahoo.com/us/en/yahoo/terms/product-atos/apiforydn/index.html) are for Yahoo's
published APIs; I found nothing making the chart address Sentinel calls one of them.

| Where | Use |
|---|---|
| `collector-macro/main.py`, `shared/utils/macro_bars.py` | Live and daily macro quotes |
| `collector-tradfi/commodities.py` | Commodity futures |
| `shared/utils/daily_crosscheck.py` | Second source for daily closes |
| `reasoning/strategy_backtester.py` | Backtest prices |
| `api_gateway/routes/radar.py` (two places) | Radar quotes |
| `collector-news/main.py` | Headline RSS feed (the RSS feed's own terms not read) |

**Replacing it:** stocks and ETFs can come from Alpaca; Treasury yields already come from the Treasury; energy spot figures from EIA. I found **no
free licensed source for intraday futures** (`CL=F`, `GC=F`, `ES=F` and the like). The choice is ETF stand-ins, labelled as such, slower official
figures, or accepting the risk knowingly. Futures feed macro rules and alerts, so a swap changes behaviour and needs a registered check.

## 4. Nasdaq Reg SHO list

The [list page](https://www.nasdaqtrader.com/trader.aspx?id=regshothreshold) offers a dated file and states no terms of its own. The
[site terms](https://www.nasdaqtrader.com/Trader.aspx?id=CopyDisclaimMain) bar copying or storing without written consent, beyond limited personal
copies. Sentinel stores the list daily. It was collected for measurement only, so pausing it costs little; or ask Nasdaq. I did not check every
reader of the table.

## 5. Model providers

- **Gemini** ([terms](https://ai.google.dev/gemini-api/terms), effective 23 March 2026): on unpaid quota Google uses prompts and responses to improve
  its products, and human reviewers may read them. In the EEA, UK and Switzerland the paid-tier data terms apply even to free quota. Sentinel routes
  the analyst shadow there, and it is a fallback for other calls. Prompts can carry market figures. Options: leave it; keep price figures and
  anything personal out of Gemini prompts; or move to Groq. Changing a graded series' model restarts its record.
- **Groq** ([services agreement](https://console.groq.com/docs/legal/services-agreement), 22 June 2026; [data page](https://console.groq.com/docs/your-data)):
  no training on inputs or outputs; no retention by default, with logs up to 30 days possible. Read only in part; the terms of the underlying models
  were not read.

## What to do, in order

| # | Action | Who | Effort |
|---|---|---|---|
| 1 | ~~Confirm the two viewer accounts are yours~~ Done: owner confirmed all three are theirs | - | - |
| 2 | Create a FINRA Public API credential | You (account creation) | Minutes |
| 3 | Add the credential to the short-interest collector, compare one settlement date | A build session, with your yes | Half a day |
| 4 | Email Alpaca (which agreement; paper-only and SIP) and FINRA (daily files) | You; I can draft | Minutes |
| 5 | Decide on Yahoo: replace, stand-ins, or accept | You | Replacement 2-3 days |
| 6 | Pause Reg SHO collection or ask Nasdaq | You | Minutes |
| 7 | Decide whether Gemini free-tier use of prompts is acceptable | You | Minutes |

**For expansion:** every source added so far was judged for personal use. Showing Sentinel to others or charging for it would need Alpaca, FINRA,
Yahoo, Nasdaq, IMF and FRED settled first. The expansion report's options A and C use SEC data and are not affected.

## Owner decisions, 5 Dec (later)

- Gemini free tier: **accepted** (prompts may be used and read by Google).
- FINRA API credential: owner says it is created. At 5 Dec, no FINRA variable exists in `.env`, `.env.example` or `docker-compose.yml` (names checked,
  values not read), so the collector cannot use it yet.
- Yahoo: undecided. A pasted note pointed at Nasdaq Data Link. Its free tier is government and central-bank datasets; futures series are premium
  or unconfirmed ([docs](https://docs.data.nasdaq.com/docs/data-organization), search). Treat it as no solution for intraday futures until its
  pricing page says otherwise. The Nasdaq Cloud Data Service needs onboarding by Nasdaq and I found no pricing.

## Seen on the way, not about Sentinel's sources

`tailscale funnel status` shows this machine also publishing **another project** to the public internet: the root address forwards to port 8000, which
`docker ps` shows is `allied-backend`. The README's Sentinel setup publishes only `/api/v1` and `/health`. I did not open or probe it. If that is not
deliberate, turn that funnel entry off.

## Not read

Alpaca news (Benzinga) terms; Alpaca options terms; the whole of the NASDAQ subscriber agreement; ACLED beyond summaries; RSS publishers' terms;
FRED and IMF (already open); exchange and prediction-market, crypto, AIS, ADS-B and social sources. **This was a check of the sources the expansion
report flagged, not of all of Sentinel's sources.**
