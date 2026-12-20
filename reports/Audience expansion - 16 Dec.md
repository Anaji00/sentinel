# What four kinds of Reddit user would want, against what Sentinel holds (16 Dec 2026)

Research only. No code changed. The four audiences are imagined, not surveyed. "Shown" and "not shown" come from a search of the
frontend and API code, not from looking at the screens. Data freshness was not checked.

## Already there

- **Investor:** stock pages with valuation and scorecard, options history, short interest and days to cover, insiders and 13F, earnings, price alerts, compare.
- **Layman:** Today, morning brief, headline check ("did the stock do what the headline says"), county federal money and private raises.
- **Connections:** ownership graph with a path search between two names, follow the money, subject constellation.
- **OSINT:** world map with vessels, flights, navigation warnings and conflict layers; open-source feeds; civic surveillance pages.

## What to add, in order

| # | Feature | Who | What we hold | What is missing | Effort |
|---|---|---|---|---|---|
| 1 | **"Did someone know?"** Pick a big move or headline: unusual options, insider and Form 144 sales, short volume and filings in the days before, beside how often the same pattern appears with no news | all four, mostly conspiracy and investor | `option_daily`, `insider_transactions`, `form144_notices`, `finra_short_volume`, `daily_bars` | the view and the chance rate. `option_daily` is small (about 28k rows), so many stocks will read "not enough history" | medium |
| 2 | **Short and squeeze panel** | investor | `finra_short_volume` (7.2M rows), `reg_sho_threshold`, fails-to-deliver files, `short_interest` | only short interest has a route; the other three have none | small |
| 3 | **Dilution warning** on a stock: new share sales, shelf filings, insider sale notices | investor | SEC filing events (424B, S-1), `form144_notices` | a plain badge and list on the stock page. Lock-up dates are not held | small to medium |
| 4 | **Receipts on every claim:** source link, time first seen, and "what this does not show" on each event and graph edge | conspiracy, OSINT | events carry sources | not checked how many screens link out; audit first | medium |
| 5 | **Watch an area or a topic:** alert on a map box (dark ships, flights, warnings) or a word | OSINT | events with coordinates and subject tags | alerts are built around tickers | medium |
| 6 | **Aviation conflict-zone bulletins on the map** | OSINT | `easa_czibs` (34 rows on 5 Dec) | no route reads it | small |
| 7 | **What traders are talking about** | investor | `retail_attention_daily` (25.6k rows, from 28 Oct) | gated by your own rule until a pre-written test passes; ApeWisdom states no usage terms | your decision |
| 8 | **Share card:** one image of a finding with its sources and date | all | existing views | no share or preview-image code found | small |

**Start with 2, then 1.** Panel 2 is data already stored and unread. Feature 1 is the one the other apps are least likely to have, and
the chance rate is what keeps it honest: without it, any coincidence looks like a plot.

## Not collected, and why

- **Reddit itself:** no Reddit events in the last 7 days. It needs account credentials you have not approved.
- **Congress trades:** not collected. Senate reports carry a bar on commercial use (see `Expansion options 2 - 5 Dec.md`). House terms not checked.

## Before anyone else can use it

- The app is behind a login and runs on your machine, so none of this reaches a Reddit user today.
- Showing other people Alpaca, Yahoo, Nasdaq or ApeWisdom data may break those terms (`Terms check - 5 Dec.md`). Check before opening it up.
- For the conspiracy audience: show records and base rates, never "X caused Y", and name no private people.

The auto-trader and factor model are not touched by any of these.
