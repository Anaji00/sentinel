# P-A and P-B: forward-price filter and entry lag in the B1 backtest (results, 29 Nov 2026)

Registered 28 Nov 2026, 03:41 UTC, in `Upgrade pre-registrations - 12 Nov.md`, before any run. Offline measurement only: no service, shared module, trader, sizing or execution rule was changed, and nothing was deployed or committed. The rules were run as registered.

## Reading

| Test | Arm minus control | Mean net-Sharpe difference, 8 calendars (5.3% short fee) | Registered line (0.05 in size) |
|---|---|---|---|
| P-A | A1 - A0 (live cross-section) | **-0.005** | not reached |
| P-A | A2 - A0 (plus -30% on performance delistings) | **-0.005** | not reached |
| P-B | E1 - E0 (trade at next open) | **-0.008** | not flagged |
| P-B | E2 - E0 (trade at next close) | **-0.020** | not flagged |

- **P-A:** by the registered rule, B1 backtest figures do not have to be restated.
- **P-B:** by the registered rule, neither entry lag has to be included in a restatement. No trading change follows.
- **A2 tested nothing beyond A1.** The extra -30% never fell on a held position (0 long and 0 short events in every calendar). This run says **nothing about how delisting returns would affect B1**.
- **F2 and F3 are both real in the code.** On this data their mean effect on net Sharpe is small. That is not evidence that survivorship as a whole is small (see Limits).

## P-A: forward-price filter

Paired differences, mean over the calendars. Control A0 is the old cross-section.

| Comparison | Total Sharpe (range; calendars below 0) | Long-leg Sharpe | Short-leg Sharpe | Total, long, short mean net return per 21 sessions (% points) |
|---|---|---|---|---|
| A1 - A0, fee 5.3% | -0.005 (-0.025 to +0.012; 6 of 8) | -0.001 | +0.000 | -0.003, -0.001, -0.002 |
| A2 - A0, fee 5.3% | -0.005 (-0.025 to +0.012; 6 of 8) | -0.001 | +0.000 | -0.003, -0.001, -0.002 |
| A1 - A0, fee 2.0% | -0.005 (-0.026 to +0.011; 6 of 8) | -0.001 | -0.000 | -0.003, -0.001, -0.002 |
| A2 - A0, fee 2.0% | -0.005 (-0.026 to +0.011; 6 of 8) | -0.001 | -0.000 | -0.003, -0.001, -0.002 |
| A3 - A0, fee 5.3% (bound only, no reading) | -0.005 (-0.025 to +0.012; 6 of 8) | -0.001 | +0.000 | -0.003, -0.001, -0.002 |

By calendar, fee 5.3%:

| Comparison | Leg | 0 | 5 | 10 | 15 | 2 | 7 | 12 | 17 |
|---|---|---|---|---|---|---|---|---|---|
| A1 - A0 and A2 - A0 (same) | Total | -0.015 | +0.012 | -0.004 | -0.002 | -0.004 | +0.004 | -0.003 | -0.025 |
| | Long | -0.002 | -0.000 | -0.002 | -0.004 | +0.001 | -0.000 | +0.000 | +0.001 |
| | Short | -0.005 | +0.011 | +0.001 | +0.001 | +0.004 | +0.005 | -0.001 | -0.012 |

Against A0 on the old return convention the figures are identical: A0 minus that control is 0.000 on every calendar and leg, so bridging short holes changed nothing here.

### Counts beside the P-A reading

**What the old filter removed** (818 distinct rebalance rows across the calendars, about 965 live names each):

| Class | Name-rows removed | Per rebuild | Distinct names | Of those, in B1 long leg | In B1 short leg |
|---|---|---|---|---|---|
| Terminal, performance | 54 | 0.07 | 9 | 0 | 0 |
| Terminal, other | 1,901 | 2.32 | 270 | 1 | 0 |
| Hole | 22 | 0.03 | 4 | 0 | 0 |

The live book held 71,198 long and 58,847 short pick-rows on those dates, so one removed name-row entered a leg. A1 still differs from A0 because the extra names move the percentile cuts, which changes who else is picked.

**Short leg and delistings.** The panel has 3,496 names, 2,340 of them borrowable on today's list. 636 are terminal and **1 of those is borrowable**. 153 are performance delistings and **0 are borrowable**.

**Where the imposed -30% fell** (mean per calendar):

| Arm | Long events | Short events | Effect on long leg, % per block | Effect on short leg, % per block |
|---|---|---|---|---|
| A2 | 0 | 0 | 0 | 0 |
| A3 | 0.125 (one event across the 8 calendars) | 0 | -0.0002 | 0 |

So the concern that the -30% hands the short leg a gain on delistings or buyouts did not arise: no short was ever held into an imposed loss, and total Sharpe hides no offset between the legs.

**The bankruptcy test barely applied.** Of the 153 performance classifications, 2 had a matching 8-K Item 1.03; the rest rest on the two price tests. The archive holds only 110 Item 1.03 rows from 51 tickers (2016-01-04 to 2026-11-24), among about 505,000 8-Ks. In 2026, 8,981 archived 8-Ks (14%) have no item list. Why Item 1.03 is so rare there was not investigated.

## P-B: entry lag

Paired differences, mean over the calendars. Primary is the old cross-section; secondary is the live one (against A1).

| Comparison | Total Sharpe (range; calendars below 0) | Long-leg Sharpe | Short-leg Sharpe | Total, long, short mean net return per 21 sessions (% points) |
|---|---|---|---|---|
| E1 - E0 primary, fee 5.3% | -0.008 (-0.096 to +0.061; 4 of 8) | +0.003 | -0.006 | -0.003, +0.002, -0.006 |
| E2 - E0 primary, fee 5.3% | -0.020 (-0.164 to +0.093; 4 of 8) | +0.008 | -0.018 | -0.009, +0.008, -0.018 |
| E1 - E0 live, fee 5.3% | -0.008 (-0.096 to +0.059; 4 of 8) | +0.003 | -0.007 | -0.004, +0.002, -0.007 |
| E2 - E0 live, fee 5.3% | -0.021 (-0.167 to +0.094; 4 of 8) | +0.008 | -0.019 | -0.011, +0.008, -0.020 |
| E1 - E0 primary, fee 2.0% | -0.009 (-0.102 to +0.061; 4 of 8) | +0.003 | -0.006 | -0.003, +0.002, -0.006 |
| E2 - E0 primary, fee 2.0% | -0.022 (-0.174 to +0.098; 4 of 8) | +0.008 | -0.017 | -0.009, +0.008, -0.018 |

By calendar, primary, fee 5.3%:

| Comparison | Leg | 0 | 5 | 10 | 15 | 2 | 7 | 12 | 17 |
|---|---|---|---|---|---|---|---|---|---|
| E1 - E0 | Total | -0.039 | +0.026 | -0.056 | -0.006 | +0.006 | +0.043 | +0.061 | -0.096 |
| | Long | +0.001 | +0.019 | -0.005 | +0.000 | +0.009 | -0.013 | +0.016 | -0.006 |
| | Short | -0.019 | -0.007 | -0.032 | -0.005 | -0.002 | +0.028 | +0.035 | -0.045 |
| E2 - E0 | Total | -0.061 | +0.093 | +0.051 | +0.035 | -0.064 | -0.053 | +0.006 | -0.164 |
| | Long | +0.011 | +0.033 | +0.031 | +0.045 | +0.012 | -0.051 | +0.012 | -0.028 |
| | Short | -0.022 | +0.004 | +0.005 | -0.002 | -0.051 | -0.015 | +0.007 | -0.067 |

The registered line applies to the mean. Single calendars cross 0.05 in size on 3 of 8 for E1 and 6 of 8 for E2, in both directions, so one calendar's figure is sensitive to the day of entry even though the average barely moves.

### Counts beside the P-B reading

E1's traded notional per block, as a multiple of NAV, and the share filled without a usable open:

| Arm | Entries | Exits | Resizes | Filled on a bar with no usable open | Filled with no bar |
|---|---|---|---|---|---|
| E1 primary | 0.691 | 0.696 | 0.039 | 0 (entries, exits and resizes) | 0 |
| E1 live | 0.691 | 0.696 | 0.039 | 0 (entries, exits and resizes) | 0.001% of exits (0.0005% of all) |

Live-section picks without a usable next open: 0 of 130,045. The fallback to the previous close therefore did not affect E1. "Usable" means a stored daily open above zero; whether each stored open is a real traded price was not checked.

**One extra rebalance in the lagged arms** (found after the run; not in the registration). On every calendar, E1 and E2 make one more rebalance inside the evaluation window than E0 (101 against 100, or 102 against 101): E0's last decision row is too recent to have a score. Checked on E2 against A0 on the primary cross-section; E1 uses the same trade rows. It adds about 0.015 of NAV in traded notional per block, about 0.0015% of cost per block at 10 bps. That is about half of E1's -0.003% mean-return difference and about a sixth of E2's -0.009%. By simple scaling, removing it would move E1 to roughly -0.004 and E2 to roughly -0.017 in Sharpe. This is an estimate, not a rerun, and neither reading changes. P-A is not affected: its arms trade on the same rows.

## Levels (context only)

Mean over the calendars, fee 5.3% (2.0% in brackets for the total). These come from one walk-forward on today's stored data and differ from earlier reports. Only the paired differences are the result. Legs are not market-hedged.

| Arm | Net Sharpe | Long-leg Sharpe | Short-leg Sharpe | Mean net return per 21 sessions, % |
|---|---|---|---|---|
| A0 (E0) | 0.247 (0.423) | 0.735 | -0.481 | +0.169 |
| A1 | 0.242 (0.418) | 0.734 | -0.481 | +0.167 |
| A2 | 0.242 (0.418) | 0.734 | -0.481 | +0.167 |
| A3 | 0.242 (0.418) | 0.734 | -0.481 | +0.166 |
| E1 primary | 0.239 (0.415) | 0.738 | -0.487 | +0.166 |
| E2 primary | 0.227 (0.401) | 0.743 | -0.499 | +0.160 |

## Limits

- **Not a survivorship test.** The panel holds only the delisted names the stored bars hold. Names missing altogether are invisible to every arm.
- **Short-leg survivorship is untested.** Borrowability is today's list: 635 of the 636 terminal names can never be shorted in this backtest. The registered point-in-time borrow filter (P-D) was not run.
- **Delisting returns are untested.** A2's loss landed on nothing, A3's on one long position. The -30% itself is a recalled convention that was not re-read.
- The eight calendars share nearly all their days. Their range is not a standard error and no p-value is claimed.
- The daily open is not a 09:40 New York price, and a flat 10 bps does not price the wider opening spread or the closing auction. E1 and E2 measure the delay in prices, not the extra cost of trading then.
- One walk-forward. All arms share one set of predictions, so model run-to-run variation does not enter the paired differences. It can move the levels. A self-test on synthetic data once gave slightly different pick counts between two runs; the cause was not established.
- Names missing from today's asset list may be funds or SPACs that are ranked as stocks. About 306 tickers' bars ended on 25 Nov, probably late data; names ending within 10 sessions of the panel's end are not treated as terminal.

## Run record

- Panel: 2,742 sessions (2016-01-04 to 2026-11-27) x 3,496 names; 2,146 scored dates from 2018-04-17; 101 or 102 blocks per calendar; model `lgbm_rank`.
- Own container `sentinel-pa-pb` (7 GB cap, 8 CPUs), 29 Nov 11:37:37 to 12:06:42 UTC, exit 0, not out of memory.
- Checks that passed: on every scored date the filtered subset had the same names and features as `factor_model.design`; the lag-0 simulator equalled `book_strategies.simulate` on all 8 calendars at both fees; no fold was dropped as too small. Before launch, the self-test (11:33 UTC) passed; ruff `F,E9` had passed on both scripts after their last edit.
- **The "no other heavy job" condition was not fully met.** As reported by the coordinating session, it ran the full host test suite from about 11:33:51 to 11:42:47 UTC and 1,540 targeted tests from about 12:01 to 12:05 UTC. It also recreated several services during the run (11:43-11:48 and again later) and ran a few small read-only queries; TimescaleDB was not restarted. My last host process check was at 11:33:00, before the first suite began, and I did not repeat it just before launch. The run used its own container and had imported its code at start; sharing the CPU should affect speed only, but that was not tested.
- Counts added before the run, after two concerns the owner raised through the research session: borrowable terminal names, where the imposed loss fell, and E1 fills without a usable open. They change no return (checked in the self-test). The owner's choice to keep the registered rules was relayed by that session.
- Code: HEAD `88dfed3` plus the uncommitted tree. SHA-256 prefixes at launch, unchanged after the run: `research_pa_pb.py` 677263cd, `research_pa_pb_sim.py` 2910d74d, `factor_model.py` b454f8f2, `book_strategies.py` f3b0e195, `factor_engine.py` 0046e21a.
- Scripts: `scripts/research_pa_pb.py`, `scripts/research_pa_pb_sim.py` (the first one's docstring has the run command). Full outputs (`results.json`, `tables.md`, `counts.json`, `inputs.npz`, `scores_live.pkl`) are outside the repository, in `C:\Users\najia\AppData\Local\Claude-Data\claude_pzs8sxrjxfjjc\side-session-notes\local_95cf47ac-a115-43e1-bba5-ca02da691bdf\pa_pb`.
