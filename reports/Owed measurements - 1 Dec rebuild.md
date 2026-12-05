# Measurements owed on the 1 December rebuild (run 4 December 2026, about 19:50 UTC)

Both ran read-only in their own memory-capped containers, before the nightly window. No order, setting or limit changed.

## Trading cost on 1 December (`scripts/record_shortfall.py 2026-12-01`; full rows in `shortfall_2026-12-01.json`)

311 filled orders. Cost in basis points, positive is worse, weighted by dollars:

| Against | Weighted mean | Median |
|---|---|---|
| price when the order was sent | 9.2 | 7.0 |
| previous close | 10.8 | 0.0 |
| 09:40 New York price | 14.7 | 7.4 |
| 10:30 price | 9.5 | 10.8 |
| day's volume-weighted price | 3.2 | 10.2 |

The trials assume 10 bps a side. The two largest groups against the sent price: opens 8.3 ($112k), closes 8.5 ($69k). The 8 flip closes cost 38 (small, $5k).
One day, one rebuild: the references disagree by more than 10 bps, so this does not support changing the assumption or the order timing. The
registered style of reading needs at least three rebuilds.

## Borrow-fee re-score, repeat on the new book (trial 37, no new trial; `t1_pername_1dec.json`)

Readiness met: all 97 shorts of the 1 December book have quotes (49 snapshots). The same five stored model fits as 22 November.

| Run | Five-fit mean net Sharpe | Weakest calendar | Bar (mean 0.30 or more, all calendars above 0) |
|---|---|---|---|
| 22 Nov (29 Oct book) | 0.527 | 0.247 | met |
| 4 Dec (1 Dec book) | 0.528 | 0.248 | met |

It barely moved, as expected: only the quote file changed, not the fits or the price panel (panel ends 20 November). It still assumes today's quotes held
in the past, and it says nothing about the weeks since.
