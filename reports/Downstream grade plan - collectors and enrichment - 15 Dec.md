# Downstream grade plan: collectors and enrichment (15 December 2026)

Five changes, all in the tagging path. None gives an exposure; a `subject:` tag only joins an event to a thing. No model call.

| # | Change | Where | Pass mark, read from the database after the next deploy |
|---|---|---|---|
| 2 | Dark vessels and Alpaca news tagged where they are written | `services/enrichment/gap_detector.py`, `services/correlation/stock_news_scorer.py`, new `shared/utils/subject_tagging.py` | Over 24 h: share of `vessel_dark` and `alpaca_news` events with a `subject:` tag at least 95% (was 0 of 57 and 0 of 84); dark vessels in a mapped region carry a `zone:` tag |
| 3 | Range bets to `market:SPY`, `market:QQQ`, `coin:BTC` | `shared/utils/market_entities.py`, `subject_links.py` | Untagged `prediction_market_trade` falls from 277 of 2,109 in 26 h; 50 hand-checked range-bet rows, precision at least 0.95 |
| 4 | One country table of about 80 names | `shared/utils/market_entities.py` | Headlines naming a country without a country tag fall from 50 of 838; 50 hand-checked country tags, precision at least 0.95; no Georgia, Jordan, Guinea, Chad, Niger or Congo |
| 5 | `$K` under $1M in insider headlines | `shared/utils/insider_history.py` `dollars`, `tradfi.py`, `insider_history.py` | No "$0.0M" in new `insider_trade` headlines; headline amount matches `financial_data.premium_usd` to rounding |
| 6 | Preferred-share names map to the common ticker | `name_index` | Untagged headlines hitting a hyphenated symbol fall from 5 of 313 to 0; OTC five-letter-F symbols stay rejected on purpose |

Not done: no restart, migration or commit. Existing rows are not rewritten; the pass marks read events written after the deploy.
