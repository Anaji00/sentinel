# Expansion N11 to N16: pass marks, written before the build (17 Dec 2026)

The owner said "research best fixes and build all" for the seven expansion points N11 to N17 in the "Sentinel output richness"
artifact. Each was checked against the live database first (17 Dec, evening). These marks were written after that research and
before any code changed. None of these changes calls a model, sends an alert, or touches the paper book.

## What the research found, and the fix chosen

| No. | Finding | Fix chosen | Not done, and why |
|---|---|---|---|
| N11 | Two writers put rows into `events` directly and skip the enrichment step that adds `subject:` tags: the earnings-reaction engine (59 a week, carries `exposes:TICKER`, no subject tag, no subject type) and the filing extractor (14 a week, same). | Both add the subject tags with the shared `with_subjects` helper and store the subject type `instrument`. The earnings engine rewrites its last 10 days of rows every 6 hours, so recent rows pick up the tags on its next run. | The 5-year history in `signal_event_archive` is not rewritten (studies read it by ticker, not by subject). |
| N12 | 8.7% of last week's events had a link. Prediction-market trades (52,217, all carry a market id), insider trades (2,454, the collector holds the SEC filing link in the raw payload, the enricher drops it), big-stake filings (177, the event holds the SEC document link in `filing_data` but not in `url`) and the filing extractor's rows (hold the filing's link in the filing they were read from). | Set `url` on each. Link formats were checked in a browser on 17 Dec: Polymarket `polymarket.com/market/<slug>` redirects to the market's page; Kalshi `kalshi.com/markets/<series>/<event ticker>` opens the event (the full market ticker gives a 404). | Past rows are not backfilled. |
| N13 | Company events (price anomalies, insider trades, blocks, options flow, filings) have almost no place. | Company events whose stock is in the SEC home-address hash (`sentinel:everyday:hq`, US addresses only) get `country_code = 'US'`. | No coordinates and no `region`: a headquarters is not where a trade or filing happened, and the correlator joins events on `region` and on distance (`proximity_km`), so either would join a Houston company's insider trade to a ship near Houston. No city: the event has no field for it that rules do not read. So this gives a country, not a city. |
| N14 | 813 of last week's 7,608 headlines carry exactly one `subject:country:XX` tag and no place. | Set `country_code` from that one tag. Headlines with two or more country tags are left alone. | Same as N13: no `region`, no coordinates. |
| N15 | 25% to 70% of the general and Asian feeds' headlines have no subject. The cause is mostly the 75-country table: "UK", "S. Korea", "N. Korea", "Uganda", "Kosovo", "DR Congo" and many more are missing. Missing companies (Samsung, Nordex, Nidec, Loblaw) are a smaller part, and most have no US-listed share, so there is no stock to tag them as. | Complete the country table with the remaining countries, leaving out names that are also people, US states or common words, plus standard short forms (UK, U.K., Britain, S. Korea, N. Korea, UAE, DR Congo, DRC). | The United States is left out on purpose: nearly every story touches it, so `country:US` would carry no information and would flood the board's counts. Company-name fixes (Schwab filed under a preferred share, "Gran Tierra" without "Energy", Toyota and TSMC filed under their over-the-counter shares) are a separate change to the name index and are not in this build. |
| N16 | Alerts from rules graded as not preceding bigger moves are already held at the lowest tier, but the counts do not say which they are. 861 of 4,166 alerts from 10 to 16 Dec (21%) came from the 18 rules on today's list. | Each new alert from a rule on the list at the time it fires carries the tag `graded_noise`. The rule-family counts (`/health/correlation-funnel`) say, per family, whether it is on today's list and how many of its alerts were tagged, plus a total. | Not stopping those rules: they are graded on their alerts, so a rule that stopped firing could never be graded back in. That would be the owner's call. |

## Pass marks

Each is read from live data after deploy. A mark that fails is reported as failed, and the change is fixed or switched off; the
mark is not moved.

1. **N11.** Of earnings-reaction and filing-extract rows written or rewritten after deploy, at least 95% carry a `subject:stock:`
   tag and the subject type `instrument`. Read after the earnings engine's first run following deploy (within 6 hours) and after
   the first new filing-extract row.
2. **N12.** Of rows written after deploy, at least 99% of prediction-market trades, insider trades, big-stake filings and
   filing-extract rows carry a link. Five links of each kind, picked at random, open the right page in a browser. The share of all
   events with a link over the first full day after deploy is at least 50% (8.7% last week).
3. **N13.** Of company events written after deploy whose stock is in the home-address hash, at least 90% carry `country_code` US.
   No event gains `region` or coordinates from this change (checked in tests, and on live rows: the share of company events with
   coordinates does not rise).
4. **N14.** Of headlines written after deploy with exactly one country subject tag and no place, at least 99% carry that country.
   No headline with two or more country tags gets a country from this change.
5. **N15, before deploy.** The new table is replayed over the last 7 days' stored headlines. It must not remove any subject a
   headline already had. Of the headlines it newly tags with a country, 40 are drawn at random and checked by hand against the
   headline text: at least 36 (90%) must be right. If fewer, the table is not deployed. The number of newly tagged headlines is
   reported.
6. **N15, after deploy.** Over the first full day, the share of headlines from the general and Asian feeds (Yonhap, Guardian, SCMP,
   Al Jazeera, France 24, CNBC World, Nikkei Asia) with any subject tag rises. Reported, not judged.
7. **N16.** Of alerts written after deploy by the correlation service from a rule on that day's list, at least 99% carry
   `graded_noise`, and no alert from a rule off the list carries it. The funnel endpoint returns the per-family flag and the
   total. No alert's tier, routing or count changes (tests).

## Known side effect, accepted in advance

N15 raises the daily news count of countries whose short forms were missing (the UK and the Koreas most of all). The subject board
compares each subject with its own past days, so for those countries the news reading runs high until about 35 days of history
include the new tagging. The board needs two independent kinds of data before a subject enters, so news alone cannot put a
country on it. Any board entry for a country in that window whose only news reading is raised by this change is reported apart.

## N17

The dashboard rebuild is in the owner's "build all". It carries the views already built (wider stock card, morning page panels,
companies near you, screener sorts) and the N16 label on the rule-family counts. It is done after the backend changes pass the
full test run and are live.

## Result of mark 5 (N15 replay, 17 Dec, before deploy)

The new table was replayed against the old one over the same 7,711 headlines of the 7 days to 17 Dec (old table and new table,
same rows, same code otherwise; company names left out of both).

- Subjects removed: 0.
- Headlines that gain a country: 325 (4.2%). The share with any subject from text and tags rises from 57.7% to 60.2%.
- Most gains: United Kingdom 143, Serbia 36, South Korea 20, Palestinian territories 16 (West Bank), UAE 10, Haiti 9.
- Hand check of 40 drawn at random (seed 17): 38 right. The two judged wrong are BBC Business headlines with no country in the
  headline ("Ryanair reports data breach", "Is Christmas more expensive this year?"); the reader had already picked "UK" from
  the article's summary as the main name, which the old table could not read. 38 of 40 is 95%, over the 90% mark. **Passed.**

Two changes beyond the table, both in the same reader: the Korean short forms include "S. Korean" and "N. Korean" (Yonhap's
usual style), and the letters of "U.S." and "U.N." are blanked before countries are read, so "U.N. Korea resolution" is not read
as "N. Korea". The wire tag at the front of a headline ("(LEAD)", "(2nd LD)") is removed before names are read; the stored
headline keeps it.
