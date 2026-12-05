# Alternative data: what can actually be had for free - 2 Dec 2026

Scope: satellite imagery, card spending, global supply chain. Rules: free data only, no new accounts or keys without the owner's yes, nothing
reaches the live model, position-affecting alerts or trading without a test registered first and the owner's approval.

## Verdict

| Kind | Asked for | Free and usable? | What gets built |
|---|---|---|---|
| Satellite imagery | Retail parking-lot car counts | **No.** | Nothing new. The existing radar satellite collector (ships at chokepoints) is real satellite data and stays. |
| Card spending | Real-time credit/debit spending | **No.** No free source is current, company-level and storable. | A proxy that is **not card data**: official US Census retail sales by kind of business. |
| Supply chain | Global supply chain tracking | **Partly.** Daily ship-based port and chokepoint activity, and a monthly pressure index. No company-level shipments. | IMF PortWatch (daily, weekly release) and the New York Fed Global Supply Chain Pressure Index. |

## What Sentinel already had

- Ship positions (AIS, `collector-ais`), flights (`collector-adsb`), conflict zones and chokepoint areas.
- Satellite radar: `collector-sar` reads Sentinel-1 through the existing Copernicus (CDSE) credentials. Live check 2 Dec 14:03 UTC: "Radar sweep complete: 14 of 14 chokepoints reported".
- Global Fishing Watch and VIIRS night-time boat detection are coded in `collector-sar/feeds.py` but idle: their `.env` values are placeholders.
- 10-K customer links (`customer_links`), commodity links, oil flows from AIS (`oil_flow_daily`), CFTC positioning, Treasury auctions, Reg SHO, EIA weekly.

## 1. Satellite imagery

| Source | Resolution / revisit | Cost / access | Verdict |
|---|---|---|---|
| Copernicus Sentinel-2 (optical) | 10 m, about 5 days | Free, quota-limited | A car is about 4.5 x 1.8 m. Cars cannot be counted. |
| Copernicus Sentinel-1 (radar) | about 10 m, 6-12 days | Free; already in use | Can measure how "busy" a large surface is in aggregate, not count cars. |
| USDA NAIP (aerial, US) | 0.6-1 m, 2-3 years | Free, public domain | Detailed enough, far too infrequent. |
| PlanetScope, Maxar, Airbus | 0.3-3 m, daily to weekly | Commercial | Paid. Out of scope. |
| Satellite parking-count products | - | Commercial | Paid. Out of scope. |

**Radar car-park proxy: not recommended, not built.** A third-party write-up published 20 Nov 2026
([TechnicalGIS](https://www.technicalgis.com/articles/retail-car-parks-from-radar/)) ran free Sentinel-1 data over 128 Walmart car parks, 2017-2026.
It detects store closures, but its correlation with Walmart's comparable transactions over 36 quarters was r = 0.15 (p = 0.38), 0.81 in the eight
pandemic quarters and **-0.54** in the other 28. Only two passes a day, never the midday or Saturday peak. I have not reproduced it.

Quotas, from the CDSE quota page (partly a model summary of a long page, so check before relying on it): openEO 10,000 credits a month (a stated temporary
boost), 12 requests a minute, 2 concurrent jobs. The radar sweep already spends from this quota.

## 2. Card spending

| Source | State on 2 Dec | Terms | Verdict |
|---|---|---|---|
| Card processors / panels (Consumer Edge, Bloomberg Second Measure, Facteus, etc.) | Current, company-level | Commercial | Paid. This is the real thing. |
| Opportunity Insights tracker (Affinity card data) | The national daily file's last row is **16 Jun 2024** (downloaded and checked). Geography-level only. | No licence file; a request to cite | Dead for live use. |
| BEA high-frequency card data | Stopped May 2024 (per a Chicago Fed paper, seen only in search results) | - | Dead. |
| Chicago Fed CARTS | Weekly **retail-sales estimate** with card data as one input; latest on FRED 28 Oct | FRED forbids storing, caching or archiving its content; the Chicago Fed page offers no data file and restricts republication | **Not stored.** |
| Visa Spending Momentum Index | Not checked directly | Per FRED's terms summary: personal, non-commercial, no machine-readable sharing | Not stored. |
| Fiserv Small Business Index, Bank of America Institute | Not verified | Terms not read | Not used. |
| **US Census retail sales** (proxy) | Keyless spreadsheets, read 2 Dec: monthly by NAICS from 1992; advance release about two weeks after month end, with an archive of past release files | US government publication | **Build.** |

The Census proxy differs from what was asked: it is a survey estimate, monthly not real-time, by kind of business not by company, and revised twice after the advance figure.
The Census **API** now requires a free key (a keyless query returned a "missing key" redirect), so the build uses the published spreadsheets.

## 3. Global supply chain

| Source | Coverage / delay (verified 2 Dec unless said) | Terms | Verdict |
|---|---|---|---|
| **IMF PortWatch** chokepoints | 28 chokepoints, daily from 1 Jan 2019, 80,920 rows; latest day 29 Nov. Updated Tuesdays 09:00 ET, so 2 to about 10 days behind | See below | **Build.** |
| **IMF PortWatch** ports | 2,065 ports daily; latest day 27 Nov | Same | **Build, 15 largest US ports only.** |
| **NY Fed GSCPI** | One global number a month; the data file carries 55 past **vintages** (Jan 2022 to Nov 2026), so it can be tested as known at the time | Terms allow download, store, use, automated access, with attribution | **Build.** |
| Census trade by port | Monthly | Needs a free API key | **Ask.** |
| Bill-of-lading (company shipments): PIERS, ImportGenius, Datamyne | - | Paid | Out of scope. |
| A free AWS Marketplace bill-of-lading listing | Not verified; needs an AWS account | Not read | Ask only if wanted. |

PortWatch limits that matter:
- **History is rewritten.** The method page lists revisions in 2024, Feb, Mar, Apr, Jul, Aug and Nov 2026 (new vessels tracked, spoofing checks, Hormuz boundary change, ports added). Today's history is **not** what was known then. Only rows collected from now on are point-in-time.
- **Estimates, not counts of record.** Derived from AIS, so it shares AIS's blind spots (spoofing, dark ships, thin receivers).
- **Terms.** PortWatch points to the [IMF terms](https://www.imf.org/en/about/copyright-and-terms). Statistical data may be downloaded, used and redistributed with attribution; **commercial reuse needs written permission (copyright@imf.org)**, and the same page **prohibits bulk automated download without permission**. My reading: a filtered weekly pull of 43 series through the API that PortWatch advertises is ordinary use, but it is a judgement call. The full 2,065-port history (about 6 million rows) is not fetched. If Sentinel is ever sold or shows this to paying users, get permission first. `PORTWATCH_ENABLED=0` turns the feed off.

## What needs the owner's decision (nothing below was done)

| Item | Needs | What it would add |
|---|---|---|
| Census trade-by-port API | Free key | Monthly US import/export value and weight by port and product |
| Global Fishing Watch | Free account and token | Satellite-AIS dark-vessel and ship-to-ship events (code exists) |
| NOAA/EOG VIIRS boat detection | **Correction, 3 Dec: scripted downloads now need a paid subscription (or a fee for non-commercial users); a free account is browser only** | Night-time lit vessels from satellite (code exists, stays idle) |
| NASA FIRMS (fire/heat) or Black Marble (night lights) | Free key or account | Industrial-activity proxies; no tested link to stocks |
| IMF written permission | An email | Certainty on automated PortWatch pulls and any commercial use |
| Any paid card or car-count data | Money | The thing actually asked for |

## Not verified

- Current terms of Fiserv, Bank of America Institute, Planet, Maxar; Visa's own terms page.
- The New York Fed GSCPI web page did not render; the data file URL answered directly and the release timing (fourth business day) is from a search result.
- The Census website's general reuse policy page was not read (the API terms were).
- Whether the Census release-archive file timestamps equal publication times for older releases (many show a 2009 upload date).

## Added 3 Dec

Wider search: `Alternative data research - wider - 3 Dec.md`. Test results: `Alternative data results - 3 Dec.md`. FRED: `FRED terms and what Sentinel stores - 3 Dec.md`.

## Follow-ups noticed, not acted on

- FRED's terms forbid storing or caching its content, and Sentinel already collects FRED series and `macro_first_release` (ALFRED). Worth a terms review.
- Global Fishing Watch and VIIRS settings in `.env` are still placeholders.

## Sources

[PortWatch data and methodology](https://portwatch.imf.org/pages/data-and-methodology), [IMF terms](https://www.imf.org/en/about/copyright-and-terms),
[NY Fed terms](https://www.newyorkfed.org/privacy/termsofuse), [Census retail data](https://www.census.gov/retail/sales.html),
[Census release archive](https://www2.census.gov/retail/releases/historical/marts/), [Census API terms](https://www.census.gov/data/developers/about/terms-of-service.html),
[FRED legal](https://fred.stlouisfed.org/legal/), [CARTS](https://www.chicagofed.org/research/data/carts/about),
[Chicago Fed legal notices](https://www.chicagofed.org/utilities/legal-notices), [Opportunity Insights tracker](https://github.com/OpportunityInsights/EconomicTracker),
[CDSE quotas](https://documentation.dataspace.copernicus.eu/Quotas.html), [TechnicalGIS car-park radar](https://www.technicalgis.com/articles/retail-car-parks-from-radar/).
