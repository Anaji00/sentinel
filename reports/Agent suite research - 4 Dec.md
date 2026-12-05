# Agent suite: quality, cost, measurement (4 December 2026, about 03:40 UTC)

Agent-suite session, at the coordinating session's request. Read-only: no code, deploy, restart, commit or model call. Calls since the 26 Nov 15:51 UTC recording fix;
returns are beta-adjusted, signed by call direction, one value per session-aligned entry session, **gross** of the 20 bps cost unless said.

## Where it stands

| Producer | Graded calls | Sessions | Mean bps | Spread of session means (sd) |
|---|---|---|---|---|
| baseline (no model) | 366 | 3 | +53 | 41 |
| sympathy | 123 | 3 | +60 | 93 |
| evidence (no model) | 79 | 3 | +26 | 50 |
| quant rules | 52 | 3 | +72 | 141 |
| stock agent, own | 29 | 3 | +63 | 48 |
| macro (market view) | 16 | 3 | -145 | 62 |
| analyst_shadow | 0 (7-day calls) | 0 | | |

Three sessions prove nothing; the bar needs 20. Calls from 1 Dec on wait for the daily grading pass. `EXCESS_ALIGNED_WINDOWS=1` is now live and no graded row had a
zero-length window, so my 27 Nov warning that Friday calls would get no verdict under `AGENT_GRADE_RULE=daily_bar` no longer applies (switch still off).

## Findings

1. **The registered bar overstates long-horizon calls.** It takes t over entry sessions as if sessions were independent. The shadow analyst's calls run 7 days (82)
   and 177 of the quant engine's run 30 days, so neighbouring sessions share most of their window. No producer is near 20 sessions yet, so a stricter rule can still be
   registered in time. Rough detectable edge at 20 sessions, t 2.5, 80% power, if the 3-session spreads held (they are very uncertain): about 31 bps for the
   baseline, about 105 bps for quant.
2. **The shadow analyst's three samples are nearly one.** 129 stock-runs rebuilt from telemetry order (no shared run id, so grouping is by ticker set and time):
   mean range 0.009 in probability, mean |first sample - average| 0.004; the first sample fell on the other side of 0.5 from the average 5 times (4%). The average sits
   only 0.031 from 0.5, so its views are weak to begin with. It used about 104k hosted tokens on 3 Dec, of about 479k.
3. **The stock agent mostly repeats the free rule.** Same ticker and day: 37 own calls agree with the baseline, 8 differ (3 of those graded, too few to read), 4 had
   no baseline. 134 model answers since 27 Nov: 58 down, 56 neutral, 20 up. About 62k hosted tokens on 3 Dec.
4. **Ranking does not choose its calls.** In the gate log, 121 of its 126 admissions passed on the "nothing admitted for 90 s" safety rule; the other 5 predate the
   reason field. A random-versus-ranked comparison (T4) would have nothing to compare for this agent.
5. **Reader, T1(b) failed.** Of 24 model false alarms on share sales, 15 are filings listed under item 1.01 (a material agreement). Some quotes read do state an
   unregistered sale; others retell one "as previously disclosed". So the item code is a weak label in both directions. This explains the miss; it does not undo it.
6. **Still not fixed from my 27 Nov list:** hidden and look-alike characters pass `sanitize_untrusted`; the model gate log writes a quiet agent's rows only when a
   later request arrives. T1(c): 0 of 100 releases labelled. T2 has no facts to run on.
7. Shadow model failures: 1, 3, 2 on 1-3 Dec and 6 early on 4 Dec, failing in under 3 s on average. Cause not found in the logs searched (a fast refusal is my
   guess, not confirmed).

## Recommendations

| # | Do | Evidence | Effort | Risk | Needs |
|---|---|---|---|---|---|
| 1 | Register a stricter bar for horizons over one session before any producer reaches 20: lags for overlap (Newey-West, horizon sessions minus 1) or non-overlapping entry blocks | 1 | Small, pure code | Slower promotion | Owner's yes (registered rule) |
| 2 | Shadow analyst: one sample, not three | 2 | One setting | New graded series from the change; date it and do not pool | Owner's yes |
| 3 | Stock agent: start from dated company events and drop peer text from its prompt, in one change; judge it on calls where it differs from the baseline. Keep the random draw off until ranking binds | 3, 4 | Medium | Restarts its record; changes which events get calls | Owner's yes |
| 4 | Two small fixes: clean hidden characters (count them) on every news and filing prompt; flush the gate log on a timer | 6 | Small | Cleaned text changes inputs to graded series; date it | Build assignment |
| 5 | Reader: no re-score. If retried, register a new test on fresh filings whose truth includes a hand check of disagreements and requires a newly reported event | 5 | Small to medium, about an hour of owner labelling | May fail again | Owner's yes for calls |

Not done: no per-error labelling of Reader mistakes; no check of other sessions' rule-writer changes beyond the 7-day share (model-written rules 765 of 5,706
correlation alerts, about 13%); AI book figures taken from the coordinator's note, not re-computed.
