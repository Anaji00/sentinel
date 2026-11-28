# Frontend page-by-page review, 26 Nov 2026

**How this was done.** I opened each page on the dev server at 1440 x 900, read its text, counted its length, took screenshots of the main ones, and checked a few figures against the data behind them. Nothing was changed. It was a holiday (markets closed). This is one reviewer's judgement; no users were tested. Not reviewed: sign-in and sign-up, the order ticket, price alerts, and phone width in this pass.

"Screens" means how many desktop screen heights you scroll through.

## Fix these first (bugs, whatever the redesign)

1. **Home desk: the moves are cut off. I caused this.** In the list of stocks moving against their peers, the status badge covers the new big percentage. "13.3%" shows as "13" and "10.0%" as "10". I added the big figure and only checked it at phone width, where there is room. At desktop width the column is too narrow.
2. **Markets shows two different S&P 500 moves.** The headline says +0.52% since the last close. The ticker strip and the SPY card say +2.65%, which is the change across the chart's window (about the last five hours of trading). The cards say so in small print; the strip does not, and it is labelled LIVE while the market is closed.
3. **The 2-year rate figure is misleading.** US02Y shows +6.22% beside five-hour changes, but its series runs from 31 Aug to 25 Nov: it is a three-month change. It is also a percent change of a rate, where people expect points.
4. **"Today" survives in places.** My old-data check missed "Today's calls", "Today's company news", "Best news today" and "Worst news today".

## The pattern across pages

- **Most pages open with a title, a two to three line explanation, and "Related" links** before any content. The first third of the screen is often introduction.
- **Pages explain themselves when they should show something.** Calls is about 3,200 words, Performance 3,900.
- **The same thing lives in several places.** Ownership is on Follow the Money and again on Filings. Stock lists are on Home, Calls and Scan. News is on Calls, World Map and Open-source Intel.
- **The best page leads with a picture and a question.** That is Watchlight.

## Page by page

Verdicts: **Keep**, **Refine**, **Rebuild**, **Merge**.

### Home: Today overview (2.4 screens, about 800 words) - Rebuild around the chart
- **Works:** a clear headline (2.15% behind the S&P 500), your stocks as a compact table with price lines.
- **Problems:** the chart is small, thin and grey although it carries the headline. The regime sentence ("Recorded only...") sits above your stocks, although it is the least useful thing on the page. The right column held one item and much empty space.
- **I would:** make the account-against-S&P chart the width and half the height of the first screen, with rebalance and order days marked. Put your stocks directly under it, unusual ones first. Move the regime sentence to the bottom or into Markets.
- **Data:** ready for the chart and markers (29 daily values; orders carry decision and fill dates). Marking collection gaps needs a new field from the backend.

### Home: Desk (about 1,500 words) - Merge into Calls
- **Works:** list, chart and case side by side is a good working layout.
- **Problems:** the cut-off figures (bug 1). Every row carries a long capitals badge such as "ESCALATING · TODAY SO FAR". The third column is mostly empty until you ask for the bull and bear case.
- **I would:** make this the Calls page, since it does the same job better. Cut the badge to one word with the time span on hover.

### Calls (about 3,200 words, 57 buttons) - Rebuild, using the Desk layout
- **Problems:** three columns that answer different questions at once. The model's picks, the signal board, quick signals, "every unusual stock" and company news stack on one page. "Buy (0)" takes a heading to say nothing. There are two counts side by side (25 strong-evidence stocks, 6 model picks) with no line saying how they differ.
- **I would:** one list with a switch between "Model's picks" and "Unusual evidence", each with one sentence on what it is. The chosen stock fills the rest. News moves to the stock page.

### Stock panel (about 6.3 screens in a side drawer) - Rebuild as a full page
- **Problems:** a four-step "How to read this" box fills the top the first time. After about ten seconds the price and chart were still loading. Six screens of scrolling in a narrow drawer.
- **I would:** a full page: price and chart first with event markers, then "what changed", then the case for and against. Drop the how-to box in favour of hover help. Show price and chart before the rest loads.
- **Data:** the events route already returns dated events (209 for AAPL), so markers look possible. I did not check which kinds it returns.

### Markets (about 300 words, 8 tabs) - Refine
- **Works:** short, visual, the cards compare well.
- **Problems:** bugs 2 and 3. Eight tabs plus a second row of filters. All cards are equal, so nothing leads.
- **I would:** one time basis for the whole page, chosen by the reader (since last close, 5 days, 1 month) and written on it. Fewer tabs: Prices, Economy, Crypto, Flows.

### Scan - Refine
- **Works:** the breadth sentence and the sector tiles are the most readable market view in the product.
- **Problems:** the breadth chart is tiny. The sector tiles carry three lines of small text each. The sector view takes up to half a minute the first time.
- **I would:** make the sector map the first screen, every tile the same simple content (move and share up), best and worst names on tap.

### Performance (17.5 screens, 15 tables, about 3,900 words) - Rebuild; the largest problem
- **Problems:** it is several reports in one: today's book, shock estimates, holdings, the auto-trader, testing procedures, model health, a paper ledger, a track record, years of strategy results and signal attribution. Nobody will reach the bottom.
- **I would:** three tabs. **Now** (the account, one chart, the trader), **Record** (were the calls right, and by whom), **Research** (years, strategies, attribution, testing method). Each opens with one sentence and one chart; tables fold.
- **Keep:** every honesty caveat, shortened to one line with the detail on tap.

### Follow the Money (5.5 screens, about 950 words) - Keep, tighten
- **Works:** a strong headline and plain questions as section titles. It reads like a story, which suits it.
- **Problems:** it is mostly text; the paragraph under the headline now repeats itself after my tile change. Its lower sections overlap Filings and Watchlight.
- **I would:** merge the two opening paragraphs, add one ownership picture under the headline, and move surveillance spending to Watchlight.

### World Map (/intel, about 2,200 words, 20 buttons) - Refine
- **Works:** the map is the right centrepiece.
- **Problems:** the event feed is squeezed into three narrow columns with words breaking line by line. The first events were routine crypto price moves, which say little about the world. Nine coloured layer chips with counts, two floating boxes and a legend cover the map. 8 of 12 chokepoints read "no coverage".
- **I would:** one-column feed. World events only by default; market ticks off. Layers behind one button, as on Watchlight. List only the chokepoints with coverage, and say how many are missing.

### Open-source Intel (about 630 words) - Rebuild the ranking, or rename
- **Problems:** the page promises sanctions hits and ships going dark, but the first stories included a French actor's trial, an escaped inmate and Thanksgiving in France, each marked about half "unusual". It has two titles ("Open-source intel" and "Open-source watch / Live radar").
- **I would:** show sanctions, shipping and sole-source stories first, with general news behind a switch. Say why each is unusual in words, not a percentage. The ranking itself is the backend's to change.

### Connections (about 230 words) - Refine
- **Works:** short, and the bars read well.
- **Problems:** it opens on lists of link counts, which answer no question. "LR", "SG" and "MH" are unexplained country codes.
- **I would:** open on a drawn example network with a search box, and spell out the flags.

### Filings and fund holdings (5.5 screens, about 2,200 words, 4 tables) - Merge and trim
- **Works:** the filing feed is now readable.
- **Problems:** half the page is "Follow the Money: Who Owns Whom", a second copy of another page, opening on XOM for no stated reason.
- **I would:** keep filings and insider sales here; move all ownership to Follow the Money. Put your followed stocks' filings first.

### Watchlight (1.8 screens) - Keep
- **Works:** a question, a map, one sentence with pressable figures. It is the model for the others.
- **Problems:** the opening card covers the northwest of the country on desktop. "Pick a place" below repeats the card's instruction.
- **I would:** drop the repeated panel and let the card collapse after the first interaction.

### AI Analysts (about 1,400 words) - Merge into "Under the hood"
- **Problems:** it opens with "0 forecasts checked against market odds" and "disagree on 0 calls", then model names, which mean little to a reader. "Seen by one analyst only: CVX, NVDA, PM" has no explanation.
- **I would:** lead with what they concluded today, in plain words; move health and model names below.

### How It Works (1.2 screens) - Refine
- Short and honest. It documents five methods, led by a covered-call overlay, and does not start with how the main stock model works. I would put that first, in plain words, with formulas folded.

### Operations, Audit Trail, Account - Keep
- Admin pages where tables are the right shape. Account is nearly empty, which is fine.

## What I would do, in order

| Step | What | Size | Needs your decision |
|---|---|---|---|
| 0 | Fix the four bugs | Small | Only your go-ahead |
| 1 | One freshness line on every page, replacing the separate notes | Small | No |
| 2 | Today rebuilt around the annotated chart | Medium | Yes, it is your home page |
| 3 | Stock page with event markers, replacing the drawer | Large | Yes |
| 4 | Calls takes the Desk layout; Home becomes Today only | Medium | Yes |
| 5 | Performance split into Now, Record, Research | Large | Yes |
| 6 | Cleanups: World Map feed and layers, Filings/Money overlap, Scan map | Medium | No |
| 7 | Shorter sidebar | Small | Yes |

**If you only do three things:** the bugs, Today, and Performance. Today is what you see first, and Performance is where the product reads most like a dictionary.

## What this review cannot tell you
- No real user was watched. Test two or three people before steps 4 and 7.
- Word and screen counts measure length, not whether people understand.
- Some pages were read as text and measurements without a screenshot (Follow the Money, Open-source Intel, Connections, Filings, AI Analysts, How It Works, Operations, Audit, Account), so their layout notes are limited.
- The backend routes needed for steps 2 and 3 were only partly checked.
