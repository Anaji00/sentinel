# Everyday coverage: pre-registration, 16 Dec 2026

Written before any of this code. The owner said "build everything, research best ways, add more expansion items" on 16 Dec 2026, after a trace of that day's 41 big movers through every layer (output richness artifact, section "One real day through every layer").

Paper trading only. Nothing here changes sizing, caps, the kill switch or execution. Each new path has a switch that turns it off without a code change.

## What is built, and the evidence for each

| No. | Change | Evidence from 16 Dec | Switch |
|---|---|---|---|
| E1 | Alpaca company news goes into the correlator's rule window and through the rules, in process. It is not published to Kafka, so the agents see no new traffic. Rows also get `primary_entity_type = company`. | The rule window held 0 Alpaca headlines: the scorer writes them as SQL only. Alkermes (+27%) and Xenon (+24%) matched only their filings, although Alpaca carried their trial results. | `ALPACA_NEWS_RULES` (default on) |
| E2 | A headline whose primary subject is its publisher or an unknown name, and which carries exactly one `subject:stock:` tag, takes that stock as its primary subject. | 189 Seeking Alpha and 95 Yahoo headlines named the publisher in 7 days. "Alkermes gains on mid-stage trial win" was filed under the publisher. | `NEWS_STOCK_FROM_TAG` |
| E3 | The named-company route in the stock-shock rules also accepts `subject:stock:` tags, not only `exposes:`. | Endeavour Silver (+16%), the target in First Majestic's deal, got no alert; the acquirer did. | rule flag `named_subjects` (unchanged) |
| E4 | Headlines that recap a price move ("X climbs 9% as peers rise", "Why X stock fell today", "Biggest stock movers") are tagged `move_recap`. The stock-shock news rules no longer count them as the cause. | 5 of the 12 news-matched shock alerts in the first 10 minutes rested on a recap. | `RECAP_TAGS` |
| E5 | 8-K item numbers become tags (`8k_item:2.02`) plus plain labels (`earnings_release`, `officer_change`, `auditor_change`, `non_reliance`, `bankruptcy`, `delisting_notice`, `cyber_incident`, `material_agreement`, `acquisition_completed`, `shareholder_vote`, `reg_fd`, `other_event`). | 1,974 8-Ks in 7 days with items stored but not tagged. | none (tags only) |
| R1 | Sector wave: when 5 or more $1B+ stocks in one sector move 8 points or more beyond SPY the same way on the same day, one `sector_wave` event per sector, side and day, listing the members. A trial rule joins it to an earnings record, filing or headline on any member in the 24 hours before. | About 17 information-technology names rose 9 to 12% the day Jabil beat; nothing tied them together. | `SECTOR_WAVE_EVENTS` |
| A1 | The analyst agent may take a stock-shock trial alert on a stock of $1B or more (other alerts still need $10B), within its existing daily cap of 24. No new model calls beyond that cap. | 224 agent calls on 16 Dec; 2 of the 41 big movers were called. The analyst dropped 1,537 inputs, mostly under $10B, and used 5 of its 24 slots. | `ANALYST_SHOCK_MIN_CAP_USD` |
| C1 | Day moves after the close: from the radar's after-hours sweeps, a $1B+ stock whose last trade is 8% or more from the regular close gets an `after_hours` day-move event, once per side per day. | The extended-hours feed covers a fixed list of about 50 names, with almost nothing between 22:00 and 02:00 UTC, when most companies report. | `AFTER_HOURS_MOVES` |
| C2 | Macro: PPI final demand (PPIFIS), retail sales (RSAFS, month on month), industrial production (INDPRO, month on month), housing starts (HOUST), consumer sentiment (UMCSENT) and weekly US crude stocks excluding the SPR (WCESTUS1, weekly change) from FRED, which is already used. EIA's own API needs a key the owner would have to register. | None of these arrived in 30 days. | per-series list |
| C3 | Treasury auctions become events when bid-to-cover is far from that tenor's recent auctions. | Auctions are stored, 1 to 2 a day, and never become events. | `AUCTION_EVENTS` |
| C4 | Regulator feeds through the news collector: FDA press announcements, SEC press releases and litigation releases, FTC and DOJ press releases. All are US government, free and public. | 9 of the 41 movers were biotech or life-science tools; enforcement actions and approvals are daily movers. | feed list |
| C5 | Trading halts from Nasdaq's free halt RSS, polled no more than once a minute. Using the feed means accepting its terms (no editing or misrepresenting the data; New York law). **Built switched off; the owner turns it on.** | Halts are not collected. | `HALTS_FEED` (default off) |
| C6 | Stablecoin prices: USDT and USDC against the dollar on Coinbase, with a depeg tag at 0.5% off $1. | The stress test's stablecoin case has no price feed. | crypto symbol list |

## Pass marks

Judged at the 29 Dec review or after 10 US sessions from deploy, whichever is later. Missing a mark switches that path off and the reason goes into this file. No mark is moved after the first reading.

1. **E1:** at least 30 Alpaca headlines a session reach the rule window (checked by the window count), and Alpaca headlines are the news evidence in at least 10% of stock-shock news alerts.
2. **E2:** of 30 changed headlines read by a person, at least 27 name the right stock.
3. **E3:** of the named-company stock-shock alerts, at least 18 of 20 read by a person are right (same mark as the 16 Dec registration).
4. **E4:** of 30 headlines tagged `move_recap`, at least 27 really are recaps; and of 30 untagged headlines matched as a cause, at most 3 are recaps.
5. **E5:** at least 98% of 8-K events carry at least one item tag.
6. **R1:** a median of at most 3 sector waves a session; at least 60% of waves carry a member's earnings, filing or headline from the previous 24 hours.
7. **A1:** after 60 graded big-move calls, direction right at 5 sessions (excess over SPY) at least 52%; otherwise the $1B admission is withdrawn. Daily cap unchanged at 24.
8. **C1:** a median of 2 to 40 after-hours move events a session; at least half of them on stocks with an earnings record in the previous 24 hours or the next 12.
9. **C2, C3:** each scheduled release in the window arrives within 3 hours of FRED or TreasuryDirect publishing it; no duplicate announcements.
10. **C4:** each feed delivers at least once a week, and at least half of FDA and SEC items name a listed company that the news reader resolves.
11. **C6:** no depeg tag on a day both coins stayed within 0.5%.

## Known limits, kept

- Alpaca events are still only strongly toned articles about one or two stocks (about 1 in 9). Lowering that bar would change the reaction study's families, so it is not changed here.
- SIC sectors are coarse: Alphabet and Meta land in Information Technology.
- IEX sees a small share of after-hours trading, so C1 will miss thin names.
- ISM is not on FRED and stays out.
- CPI's "prior" stays blank for months whose year-ago value is missing (October 2025, the shutdown). That is honest, not a fault.

## Added 16 Dec, 21:40 UTC: market-wide and cross-border days

Read on the four largest SPY days since August (5 Nov -4.4%, 20 Nov -3.6%, 23 Nov +4.7%, 10 Dec -2.9%) and on 15 Dec, when the Korea and Taiwan funds fell about 10%.

| # | What | Found | Switch |
|---|---|---|---|
| X1 | A market day of its own. SPY, QQQ, IWM, SMH, TLT, HYG and VIXY join the cross-asset watch, at 2.5 times each fund's own daily sigma, with breadth (how many covered stocks are up or down 8%) in the payload. | 20 Nov and 23 Nov raised no market-level alert at all; the day's scenarios were AMZN block trades and a Taiwan Strait ship. 5 Nov and 10 Dec raised six each, none about the market's own move. | `MARKET_DAY_EVENTS` |
| X2 | Ex-dividend days do not count as moves. On a fund's ex-date the cash dividend is added back before the move is measured (Alpaca corporate actions, free, checked). The radar's day moves get the same correction. | Turkey's -5.1% on 15 Dec was entirely its $1.63 dividend (adjusted move +0.4%). Korea's -14.1% was 4.5 points of dividend; Taiwan's 2 points. | always on (a fix) |
| X3 | A scenario must keep the sign and the name of the move it cites. A scenario that calls a fund the wrong thing or the opposite direction is held back and counted. | The only scenario on Korea's 10% fall called EWY "an energy fund" that "rises". | `SCENARIO_MOVE_CHECK` |
| X4 | Asian-session news: Yonhap's English feed (free RSS, checked 200). | 276 sources over 3 days carried no headline explaining Korea and Taiwan falling 10%. | feed list |

Already covered and not added: USGS earthquakes and GDACS disasters (collector-geo), high-yield and investment-grade spreads (FRED context series).

Pass marks, judged with the rest:

12. **X1:** at least one market-day event on every session where SPY moves 2.5% or more, and none on more than 1 session in 5 otherwise.
13. **X2:** no cross-asset or day-move event on an ex-date whose dividend-adjusted move is under the bar.
14. **X3:** of 20 held-back scenarios read by a person, at least 16 really did misstate the move.
15. **X4:** the feed delivers on at least 4 of 5 Asian sessions.

## Changes made while building, 16 Dec (before any reading)

- **C2 narrowed to PPI.** Macro releases left FRED on 4 Dec while its terms are open, so no new FRED release series were added. PPI final demand (BLS series WPSFD4) rides in the BLS request already made, at no extra query. Retail sales already arrive as Census context events. Industrial production, housing starts, consumer sentiment and weekly crude stocks wait for the owner's decision on FRED's terms, or a free publisher source. Mark 9 applies to PPI and the auctions only.
- **X1 without breadth.** SPY, QQQ, IWM, SMH, TLT, HYG and VIXY joined the fund watch (bar 2.5 sigma, between 1.5% and 10%). The count of covered stocks up or down 8% is not in the payload yet; sector waves carry the same information by sector.
- **C1 confirmed before building.** The delayed consolidated feed carries after-hours trades and keeps the regular close as the day bar (Lennar 69.93 at the close, 69.30 at 16:24 New York). The radar's IEX feed carries none.
- **A1 calls are labelled `analyst_shock`** in the predictions table, so mark 7 is judged on them alone.
- **A1 never ran until 18 Dec; its clock restarts.** Found 18 Dec, before any big-move call existed: the three rules are trial rules, the analyst
  skips trial alerts, and all 122 so far were skipped. The call recorder also refused any call under $10B. Both are fixed for these three rules only.
  Because ordinary alerts fill the 24 slots within minutes of the open, the owner set aside 8 of the 24 for big moves (18 Dec); ordinary alerts get
  the other 16. The cap stays 24. The calls are stored as `analyst_shadow.shock` (the table has no strategy column), so mark 7 reads them alone.
  Each call's entry is the live quote, not yesterday's close; the 5-session return still starts from that day's close, after the call.
  Mark 7 is unchanged and is read after 60 graded calls from the fix, so it cannot be judged on 29 Dec.
- **C5 ships off.** `HALTS_FEED` defaults to 0 until the owner decides on the Nasdaq Trader terms.
- **New standalone rules:** stablecoin depeg (ELEVATED) and trading halt pending news or market-wide (WATCH), both ungraded, reviewed 29 Dec.
- **Switches:** `ALPACA_NEWS_RULES`, `NEWS_STOCK_FROM_TAG`, `SECTOR_WAVE_EVENTS`, `AFTER_HOURS_MOVES`, `AUCTION_EVENTS`, `STABLECOIN_PEGS` and `SCENARIO_MOVE_CHECK` default on; `HALTS_FEED` defaults off. Each is `0` to turn off.
