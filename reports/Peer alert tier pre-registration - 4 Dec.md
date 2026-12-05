# Pre-registration: should Peer Cointegration alerts be tiered by peer count and backtest Sharpe? (4 December 2026, about 20:00 UTC)

Registered before any session of its sample exists. Nothing is demoted, promoted or sent differently because of this file.

**Why.** Peer Cointegration and Decoupling is the one alert family that has beaten random stocks, for one session, in size of move only, and it is about 71% of ALERT-tier rows. A split was proposed (layer audit 3.3). It has never been measured.

**Groups**, from the stored `metrics_summary` of each alert:
- A: `peer_count` 2 or more **and** `sharpe_ratio` above 0.
- B: both figures present, but not both conditions.
- Alerts missing either figure are left out and counted (415 of 2,378 in the 5 days before registration; A was 820).

**Unit.** One per ticker and entry session (the first session opening after detection): the first alert wins.

**Measure.** `producer_grades.move_ratio` at 1 session: size of the move from that open to the close, net of SPY, over the stock's usual size on the same construction. Per session: mean of A minus mean of B. A session needs at least 5 units in each group.

**Sample.** The first 20 qualifying entry sessions from Monday 7 December 2026. Later sessions are not added.

**Bar.** Tier supported only if the mean difference is above 0 and t over the 20 sessions is at least 2.0. Otherwise the split is dropped, and it is not retried with other cut-offs on the same data.

**If supported**, the proposal to the owner is: A stays at ALERT, B moves to WATCH. The owner decides. **If not**, no tier change follows from this test.

**What it does not say.** Nothing about direction. Nothing about five sessions. A pass could reflect that group A holds different kinds of stock; the ratio adjusts for each stock's usual move size, not for anything else.

**Run** (read-only; prints counts only until the sample is full):

```
docker exec -i -w /app sentinel-agents-heavy python - < scripts/peer_tier_test.py
```

The rules are constants in `shared/utils/preregistered_reads.py`. If the peer rule or its stored figures change during the sample, say so beside the result and do not extend the sample.
