# Dispersion state and the model's book: registration (5 December 2026, written before any count)

The pattern `shared/patterns/quant_dispersion.py` only describes the market (how far apart 21-session returns are, against the past year). This note
fixes the one return question that may be asked about it, **before anyone looks**. It has not been run.

- **Question:** does book B1's next-21-session spread differ when dispersion is high?
- **Data:** the saved five noise-floor fits and panel, S0 rule, eight calendars; one observation per non-overlapping 21-session block.
- **State, fixed:** high = the block's rebuild-day dispersion (all tradable names, as the pattern computes it) above the 90th percentile of the prior
  252 sessions. No other threshold, window or low state may be tried under this registration.
- **Bar (all):** mean block return in high states differs from the rest by at least 1.0 percentage point in the same direction on 6 of 8 calendars;
  Welch t of 3 or more on the average-over-fits blocks; the same sign in both halves.
- **Reading:** about 100 blocks exist, perhaps 10 to 15 high ones, so a miss is likely and means "not shown". A pass is context only: earlier regime
  and spread-scaling rules failed, and no sizing follows without a new registration and the owner's yes.
- It counts as one more trial when run.
