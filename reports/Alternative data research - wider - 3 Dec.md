# Alternative data: wider and deeper search - 3 Dec 2026

Asked for after the first report: more areas, further. Companion to `Alternative data feasibility - 2 Dec.md`. "Answered" means one request from
this machine on 3 Dec returned data; it does not mean the terms were read. Research findings are as reported by search results and page
summaries; I did not read the papers in full or reproduce any of them.

## The short version

- Free alternative data that is **company-level, deep in history, not rewritten, and cleanly licensed** is rare. **Wikipedia page views** is the one
  clear case found, so it was built and put under a registered test (T-E).
- Most other free sources are either sector or economy level (so they cannot rank stocks), cover only a handful of tickers, have no history
  (usable only from the day collection starts), or restrict automated use.
- The things that make alternative data valuable commercially (card panels, app usage, web traffic, car counts, shipment records) are paid.

## By area

| Area | Source | State 3 Dec | Company-level? | History / point in time | Terms read | Decision |
|---|---|---|---|---|---|---|
| Attention | Wikimedia page views | Answered, no key | Yes, via Wikidata | Daily from Jul 2015, not rewritten | CC0; 10 req/min without a contact address, 200 with | **Built** |
| Search interest | Google Trends API | Alpha, by application only | Yes | 5-year rolling | Not offered to all | Apply if wanted; nothing to build against yet |
| Web popularity | Tranco domain ranks | Answered, no key | Via company domain | Dated daily lists | Mixed: includes Cloudflare Radar data licensed non-commercial; no licence for the list itself | Not built: licence unclear and ranks are not traffic; no return study found |
| Web traffic, app usage | SimilarWeb and similar | - | Yes | - | Paid | Out |
| App store charts | Apple RSS | Answered | Partly | **Current only**, no history | Apple copyright | Not built |
| Software adoption | npm downloads | Answered | A few dozen software firms, hand-mapped | npm from 2015 | No terms found on the page | Not built: too few names to test |
| Software adoption | PyPI (pypistats) | Answered | Same | Short history | Not read | Same |
| Hiring | Indeed Hiring Lab | Repository read; the file path tried first was wrong | **No** (sector, state) | Daily from 2020, revised (method change Nov 2024) | CC BY 4.0 | Candidate macro context; cannot rank stocks |
| Hiring | Greenhouse / Lever job boards | Greenhouse answered | Yes, for firms that use them | **Current only** | API page states no reuse terms | Not built: unclear permission, no history |
| Product safety | NHTSA complaints | Answered, no key | Car makers only (under ten listed) | Years of history | Not read | Not built: too few names |
| Drugs | openFDA, ClinicalTrials.gov | Answered | Pharma | Yes | - | openFDA already used by `collector-filings` |
| Consumer complaints | CFPB database | **Refused this machine (HTTP 403)** | Banks, lenders | Daily | Public per search results | Not built. I did not try to get round the refusal |
| Banks | FDIC BankFind | Answered, no key | Yes, banks | Quarterly | General site terms only | Not alternative to filings Sentinel already has; skip |
| Market structure | FINRA OTC/ATS weekly volumes | Answered | Yes, every symbol | Weekly, 2-4 weeks late | **Not read** | Best remaining candidate after Wikipedia; read terms first |
| Travel | TSA checkpoint counts | **Refused (403)** | No | Daily | - | Out |
| Freight | AAR rail traffic | Page answered | No | Weekly | Not read | Not built |
| Border trade | BTS border crossings | Answered | No | Monthly | Public data | Not built: economy level |
| Drought / weather | US Drought Monitor | Answered | No | Weekly from 2000 | Not read | Possible commodity context |
| Layoffs | State WARN notices | California page answered | Yes, by name | Varies by state | Not read | 50 formats; large effort, name matching |
| Import bans | DHS UFLPA list | **Refused (403)** | Foreign firms | - | - | Out |
| Patents | USPTO Open Data Portal | 401 | Yes | Deep | Needs a USPTO.gov account, per search results with ID.me identity checks | Owner's call; heavy sign-up |
| Energy | EIA hourly grid data | Needs free key | No (region) | From 2015 | May build services; attribution | Not built: no stock-level use found |
| Industrial heat | NASA FIRMS | Needs free key | No (place) | NRT | Free, 5,000 requests / 10 min | **Built, idle until key** |
| Night lights | NASA Black Marble | Needs Earthdata login (my general knowledge, not checked) | By place | Monthly/annual | - | Research links lights to firm activity, not to returns; not built |
| Port trade | Census imports by port | Needs free key | No (port x product) | Monthly | API terms read | **Built, idle until key** |
| Vessels | Global Fishing Watch | 401 without token | Vessels | Days late | Token page did not render; `.env.example` says non-commercial | Code already existed; idle until token |
| Vessels | VIIRS boat detection (EOG) | - | Vessels | Nightly | **Changed:** since 1 Jun 2026 programmatic access is for paid subscribers; a free account is browser only; non-commercial users may ask for programmatic access "for a nominal fee" | Existing code stays idle; free route gone |

## What the research says about the promising ones

- **Wikipedia views.** A 2024 *Economics Letters* paper reports profitable long-short portfolios from changes in page views, with weekly doing better
  than monthly; an older *Scientific Reports* study linked views to later falls in large stocks. No net-of-cost test or independent replication was found.
- **Search attention** (Da, Engelberg and Gao): higher search interest is followed by higher prices for about two weeks and a later reversal;
  follow-up work places the effect in smaller stocks.
- **Complaints.** A 2025 bank-marketing journal paper links CFPB complaint volume and tone to short-term price falls; a small hobby study on ten firms
  found the opposite sign. A 2019 study finds car-safety complaints predict recalls and later losses.
- **Hiring.** Firms' hiring rates (from accounts, which Sentinel's fundamentals already carry) have a published relation with later returns. For
  job-posting data I found vendor summaries only.
- **Car parks from radar.** Negative outside the pandemic (see the first report).

## Suggested order if more is wanted

1. Wikipedia was judged the same day and **failed** (rank correlation +0.001, t 0.21 over 360 weeks); the feed stays as dashboard context only.
2. Read FINRA's terms; if permissive, register a test on off-exchange share of volume.
3. Apply for the Google Trends alpha (free, no code until access).
4. Add the free keys (below) and let history accumulate.
5. Do not spend effort on car counts or card spending without a budget.

## Sources

[Wikimedia rate limits](https://www.mediawiki.org/wiki/Wikimedia_APIs/Rate_limits), [pageview licence](https://dumps.wikimedia.org/other/pageviews/readme.html),
[Wikidata licence](https://www.wikidata.org/wiki/Wikidata:Licensing), [Economics Letters 2024](https://ideas.repec.org/a/eee/ecolet/v241y2024ics0165176524003203.html),
[Moat et al.](https://www.nature.com/articles/srep01801), [Da, Engelberg, Gao](https://www3.nd.edu/~zda/tale2attention.pdf),
[CFPB study](https://doi.org/10.1108/IJBM-08-2025-0584), [auto recalls](https://link.springer.com/article/10.1007/s11156-019-00866-9),
[hiring and returns](https://haas.berkeley.edu/wp-content/uploads/Belo_LaborSep2009.pdf), [Google Trends alpha](https://developers.google.com/search/apis/trends),
[Tranco](https://tranco-list.eu/), [npm counts](https://github.com/npm/registry/blob/main/docs/download-counts.md),
[Indeed Hiring Lab](https://github.com/hiring-lab/job_postings_tracker), [EOG registration](https://eogdata.mines.edu/products/register/),
[FIRMS key](https://firms.modaps.eosdis.nasa.gov/api/map_key/), [EIA registration](https://www.eia.gov/opendata/register.php),
[Census key](https://api.census.gov/data/key_signup.html), [USPTO registration](https://www.uspto.gov/about-us/news-updates/uspto-open-data-portal-require-registration-access-beginning-june-18-2026).

## Sign-ups only the owner can do

| What | Link (loaded 3 Dec unless noted) | `.env` names | Note |
|---|---|---|---|
| US Census API key | https://api.census.gov/data/key_signup.html | `CENSUS_API_KEY` | Free; you accept the API terms. Collector untested against the live API |
| NASA FIRMS map key | https://firms.modaps.eosdis.nasa.gov/api/map_key/ | `NASA_FIRMS_MAP_KEY` | Free, sent by email. Collector untested against the live API |
| Global Fishing Watch token | https://globalfishingwatch.org/our-apis/tokens (page did not render here) | `GFW_API_TOKEN` | Existing code in `collector-sar`; non-commercial |
| EOG VIIRS (paid for scripts) | https://eogdata.mines.edu/products/register/ | `EOG_USERNAME`, `EOG_PASSWORD`, `EOG_CLIENT_SECRET` | **Not free any more for programmatic access.** Do not pursue unless you accept a fee |
| Wikimedia contact (optional, no sign-up) | https://www.mediawiki.org/wiki/Wikimedia_APIs/Rate_limits | `WIKIMEDIA_CONTACT` | An address or URL you are willing to send to Wikimedia; makes the feed about 6x faster |
| IMF permission (optional email) | copyright@imf.org | - | Draft in `IMF PortWatch permission - email draft - 3 Dec.md` |

After adding a key: recreate the collector (`bash scripts/redeploy.sh collector-macro sentinel-macro`, or `collector-sar` for the vessel feeds).
