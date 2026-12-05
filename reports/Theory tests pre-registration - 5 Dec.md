# Theory tests: pre-registration (5 December 2026, about 01:30 UTC)

Quant-research, on the owner's instruction in this session ("build what you recommend and test other theories"). Written **before** any of the runs below.
All are offline replays or record-only grading. Nothing here changes an order, size, cap or stop, and a pass does not authorise a change.

**Honesty about this data.** The same price history has carried about 40 registered trials. The buy-side study of 1 December already showed that B1's
buys kept working past 21 sessions on it, which is why H1 is proposed. Neither H1 nor H2 is blind. A pass would be a reason to start a forward record,
nothing more. Each counts as one new trial; take the next number from the running record (it was 39 on 27 November, more have been added since).

## Common method for H1 and H2
Saved inputs and scores of the five noise-floor fits (`quant_trials/noise2`: base and seeds 8 to 11; panel ends 20 November). B1's picks (S0 rule), equal
weight inside each side, **long side 1.0, short side 0.4** (the live sizes), 10 bps a side, short fee 44 bps per 21 sessions on the short side held, no
cash interest or margin cost. Eight calendars, offsets 0, 5, 10, 15, 2, 7, 12, 17. Each figure is the mean over the five fits, each fit compared with
itself. The simulator must first reproduce `book_strategies.simulate` for S0 at 0.5/0.5 on every fit and calendar to 1e-10, or nothing is read.

## H1: hold the picks longer (rebuild every 42 sessions, not 21)
**Why:** the buys' excess return kept accumulating to 63 sessions, and trading halves.
**Bar (all):** (1) mean net Sharpe at least **0.05** above the 21-session book, and above it on at least **6 of 8** calendars; (2) mean largest fall no
worse by more than 1 point; (3) one-sided date-cluster bootstrap p of the Sharpe difference (21-session blocks, 10,000 draws, seed 20261205) under
**0.025** (two new theories, so 0.05 halved), computed on the five-fit average of each calendar's block returns.
**Reported:** return, volatility, beta to SPY, yearly return left after SPY, turnover.

## H2: keep the book's market sensitivity steady at 0.6
**Why:** at fixed sizes the book's expected beta moved from 1.22 (29 October picks) to 0.61 (1 December picks).
**Rule:** at each rebuild, long side stays 1.0; short side = (1.0 x bL - 0.6) / bS, limited to 0.2 to 0.8, where bL and bS are the equal-weight means of
the trailing 126-session betas of the picked names (unknown beta = 1.0), using data up to the rebuild row only.
**Bar (all):** (1) mean largest fall at least **10% smaller** than at fixed 100/40; (2) yearly return left after SPY not lower by more than **0.5 points**;
(3) largest fall not worse on at least **6 of 8** calendars.
**Reported:** spread of realised 21-session beta, mean short size, turnover, Sharpe, and how often the 6% day, 20% fall and 10% trailing limits would fire.

## Forward rule for `nco_weights` (registered now, 5 rows on file, none graded)
The S2 bar, unchanged in form: grade only at 60 or more recorded sessions; next-session return at equal and at the recorded weights, 10 bps on weight
changes, the same short fee for both; **bar (all):** realised daily volatility at least 10% lower with the 95% date bootstrap interval of the ratio below 1;
mean daily net return not lower by more than 1 bp; largest fall no larger. Not met: stays record-only.
`turnover_challengers` gets no rule (its question is carried by `fair_combined`); `regime_risk` and `dissimilarity` get none and should not be read as signals.

## Grading details fixed now for S2 and `nco_weights` (no return read)
A recorded session is scored when a later SPY session exists. A name without both closes is left out of **both** books that day and counted. The first
record's entry is charged to neither. Borrow: 44 bps per 21 sessions on each book's own short side. Bootstrap: 10,000 draws of days, seed 20261205.

## Also run today's already-registered test
The third five-seed draw (`scripts/trial_quant_bag3.py`, registered 27 November). It fits models, so it starts after 06:00 UTC in its own capped container.
