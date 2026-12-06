# OSINT expansion options, 5 December 2026

**Research only.** No code, service, setting or other file changed; nothing committed or run live. I opened no source pages in this pass: **every terms
line is from search-result summaries and must be read on the source's own page before building.** I am not a lawyer. Effort figures are my estimates.
Companion to `Expansion options - 5 Dec.md` (report 1) and `Expansion options 2 - 5 Dec.md` (report 2).

## The short version

1. **Sentinel's OSINT is already wide.** The code has about 45 news feeds, GDELT conflict volume, AIS ships, ADS-B flights with a military, government and
   FAA-registry layer, Sentinel-1 radar and VIIRS boat detections, Global Fishing Watch (optional), USGS, FIRMS (optional), OFAC, court dockets,
   Federal Register public inspection, lobbying, federal contracts, a surveillance atlas, drought, transport statistics and Reddit feeds.
   An entity graph can load GLEIF, OpenSanctions and Exhibit 21 records.
2. **The gaps are narrow and official:** other governments' sanctions lists, airspace and navigation warnings, weather and storm alerts, energy-system
   data for Europe, humanitarian reporting, and US enforcement feeds.
3. **There is a terms problem to look at before adding any satellite source:** the VIIRS data you already pull has licence tiers (below).
4. **Ranking rule:** prefer official, keyless or free-key sources that sharpen what already exists (conflict zones, ships, flights, sanctions). Everything
   here is context or an event record, not a return signal; nine alternative-data tests already failed.

## Check first: VIIRS licence

The radar collector reads VIIRS boat detections from `eogdata.mines.edu` with a login token (`collector-sar/feeds.py`). The Earth Observation Group's
[licensing page](https://payneinstitute.mines.edu/viirs-nightfire-licensing/) (search) describes a free one-year academic licence, a paid commercial
subscription and a non-profit tier, with full terms on request. A free account is required and credit is requested. Private research is not obviously
any of those tiers, and a SkyTruth page says its licence does not allow sharing the underlying data. **Ask EOG in writing which tier covers private
research** before extending to flaring (Nightfire) or nightlights. This is the same kind of question as the Alpaca and FINRA emails.

## Ranked options

| Rank | Option | Adds | Source and terms (search level) | Effort | Model calls | Memory |
|---|---|---|---|---|---|---|
| 1 | **US Consolidated Screening List** | One feed of the US trade lists (entity, denied-person, unverified and others) beyond OFAC, matched to names in the entity graph | trade.gov API, free key; listed as US public domain; [terms of service](https://developer.trade.gov/terms-of-service) not read; one page reported a CSL API fault | 2 days | None | Small |
| 2 | **SEC enforcement feeds** | Litigation releases, administrative proceedings, trading suspensions against held and scored names | SEC [RSS page](https://www.sec.gov/about/secrss.shtml) lists the feeds (search); trading-suspension address not confirmed | 1-2 days | None | Small |
| 3 | **EASA conflict-zone bulletins** | Official airspace warnings by region, a cross-check on the conflict zones and flight rerouting you already see | EASA page; RSS address reported by an aggregator only, not confirmed; fewer than one a week | 1 day | None | Negligible |
| 4 | **US weather and storm alerts** | Hurricane, flood and heat alerts mapped to energy sites, ports and insurers | NWS alerts and NHC feeds; keyless with a User-Agent per general knowledge; **I found no source this pass**, so terms unconfirmed | 2 days | None | Small |
| 5 | **EU gas storage (GIE AGSI+)** | Daily storage levels by country, a direct read on European energy stress and Russian-gas dependence | Free key; reuse allowed with GIE named as the source, and GIE may disable a key without credit (search, via a third-party guide) | 1-2 days | None | Small |
| 6 | **ReliefWeb** | Humanitarian and disaster reports by country; widens GDACS-style cover | API needs an approved app name (enforced from 1 Nov 2025); anyone may use it, but individual reports may belong to their sources (search) | 2 days plus approval | None | Small |
| 7 | **EU, UN and UK sanctions lists** | Sanctions beyond OFAC for ships and companies | **UK:** the older list closed on 28 Jan 2026; designations now sit in the UK Sanctions List, licence not found. **EU:** bulk files need an account; no clear licence found. OpenSanctions is non-commercial (report 1) | 3 days | None | Small | 
| 8 | **ENTSO-E electricity** | European grid and power-price data | Token needs an email to ENTSO-E; reuse conditions (CC BY 4.0 for listed items, credit) from a third-party guide only | 3 days | None | Small |
| 9 | **Disease outbreaks (WHO)** | Outbreak notices by country | Licence not found this pass | 1 day | None | Negligible |

Notes:
- **1 and 2 sharpen the entity side:** they feed the entity-resolution and sanctions code that already exists (`shared/utils/sanctions.py`,
  `entity_resolution.py`). The risk is the one you hit on 5 December: matching a name to the wrong company. Use curated aliases, require a second field
  to agree, and hand-check 50 matches (bar 0.9 precision) before any alert is shown.
- **3, 4 and 5** are the best fit for what you watch (conflict zones, chokepoints, energy). Each should be an event record with a "recorded, not scored"
  label until a registered follow-up test shows anything.
- **7:** do the US list first; add EU or UK only if a vessel or company question needs them, and only after reading each licence.
- I did not confirm whether GPS interference is already derived from the ADS-B data (87 Python files mention jamming or spoofing terms; I did not read them).
  If it is not, deriving it from data already held costs no new source and is worth checking before any new feed.

## Product features for OSINT, using data already held

| Feature | Adds | Measure before trust | Catch |
|---|---|---|---|
| **Source freshness board** | For each OSINT feed: last event, rate against its own history, silent-for-too-long flag | Flag fires on a feed you pause on purpose, and not on a normal weekend | `source_health.py` exists; check how much it already shows |
| **Evidence trail on every story** | Each story lists its sources, their age and whether two independent sources agree | Hand-check 30 stories | `osint_provenance.py` exists; extend rather than add |
| **Story scoreboard** | For each story type, how often a held name moved unusually in the next 1 and 5 sessions, with "too few" where true | Fix the statistic before the first reading | Early readings are not proof |
| **Region dossier** | Per country: conflict zones, chokepoints, sanctions hits, quakes, storms, gas storage on one page | Spot-check 10 countries against the sources | Same as report 1's country page; build once B exists |

## What I would not do

| Not this | Why |
|---|---|
| Add cyber feeds back | Removed by you |
| Social media firehoses (Bluesky Jetstream and similar) | Terms for automated access unclear; one secondary source says automated access is limited to provided interfaces; Reddit and X are restricted; high volume, low reliability, no way to grade it |
| Track people or private jets by name | You already limit the civic layer to agencies and vendors. Corporate aircraft are owned through LLCs and trusts; show company-level counts only, never an individual |
| Dark-web, leaked or breached data | Legal and ethical exposure, no clear licence, nothing to measure |
| Telegram channels, scraped sites without terms | Same problem as Yahoo and Nasdaq: unclear permission to collect automatically |
| Language-model summaries of every new feed | Scarce inference; the filing reader already failed its first test |
| Paid or commercial satellite imagery | Free data only |
| Several feeds at once | 24 patterns still have no outcome record |

## Order I would take

1. **Ask EOG in writing** (the VIIRS licence) and read the trade.gov and SEC terms: an hour each.
2. **SEC enforcement feeds** and **EASA bulletins**: the cheapest, official, and fit what you already watch.
3. **US Consolidated Screening List**, with the hand check on matching.
4. **Weather and storm alerts** and **EU gas storage**, once their terms are read.
5. The OSINT features above, starting with the source freshness board.

All wait for the uncommitted work to be gated and committed. None changes sizing, caps, the kill switch or execution. None adds a model call.

## Terms read later on 5 December (pages fetched through a summarising helper)

| Source | Result |
|---|---|
| trade.gov Consolidated Screening List | Automated access allowed; no ban on collecting. Required wording shown prominently in any application: "This product uses the International Trade Administration's Data API but is not endorsed or certified by the International Trade Administration." The API may be blocked if limits are exceeded. No named licence; private research reuse not stated. Refreshed daily about 5:00 AM Eastern |
| UK Sanctions List | Downloads in XML, CSV and other formats; Open Government Licence v3.0 per the page footer; no key or rate limit stated; no bar on automated use. Now the only UK source (OFSI list closed 28 Jan 2026) |
| WHO Disease Outbreak News | Terms page refused the fetch (403). The copyright notice allows reproduction "for research or private study" but not commercial use, with WHO and the address cited. No RSS address confirmed. Fits private use only |
| EU sanctions files | Helpdesk page refused (403). **Not read** |
| UN Security Council list | Returned an empty page. **Not read** |
| ENTSO-E | The terms page address returned 404. **Not read** |

So the US list and the UK list are cleared for private automated use on the evidence of these pages; the EU, UN and ENTSO-E questions are still open.

## Not done

No source page was opened in the first pass; the section above was added after. I did not read any new source's data sample, test a feed, or check whether jamming detection, NWS/NHC alerts or any listed feed
already exists under another name (I searched the code by file names and a few keywords only). DOJ press releases, NTSB, TSA, EPA ECHO and WHO licensing
were searched without result or not searched. I did not check the Telegram, X or Mastodon terms beyond the general point above.
