# Shadow records: rule, date and owner for each (4 December 2026)

Every series here is record-only: none places an order, sizes a position or gates anything. **No result below was read for this register.** Dates are estimates from session counts and move if days are missed. "Owner" is the session that should grade it; the person decides anything that follows.

| Record (`book_shadow_ledger` kind) | Rows from | Registered rule | Grader | Earliest judging | Owner |
|---|---|---|---|---|---|
| `fair_combined` (trade-less F5) | 30 Nov | 60 sessions description; one reading at 126: turnover 30% lower, net return not lower, largest fall within 1 point, sides 0.45-0.55 (Phase 4 fair repeat) | `scripts/grade_fair_combined.py` (new) | about March 2027; reading about June 2027 | quant-research |
| `ai_book` | 30 Nov | One judgement after 126 recorded sessions (AI book rules, 1 Dec) | none found | about June 2027 | agent-suite |
| `cov_weights` (S2) | 25 Nov | At 60 recorded sessions: volatility at least 10% lower (interval below 1), net return not lower by over 1 bp, plus its drawdown bar (12 Nov file) | `scripts/grade_weight_shadows.py` (new 5 Dec; refuses until then) | about late February 2027 | quant-research |
| `shock_catch_up` (S1) | 20 Nov | At 200 same-direction signals over 30 recording days | `scripts/grade_shadow_ledger.py` (refuses until then) | depends on signal count | quant-trials |
| `interaction_terms`, `interaction_ic` | 20 Nov | 20 graded days, mean rank IC 0.03 or more, t 2 or more, BH q 0.05 (22 Nov file) | the nightly job writes the IC; no bar script found | about late December 2026 to January 2027 | quant-trials |
| `turnover_challengers` (T1-T5) | 27 Nov | Phase 4 replay: none passed. A passing row would also need 60 forward sessions. **No forward judging rule of its own** | none | no date | quant-research |
| `nco_weights` (C1) | 27 Nov | Replay failed (worse on 7 of 8). Forward rule registered 5 Dec: the S2 bar at 60 sessions | `scripts/grade_weight_shadows.py` | about late February 2027 | quant-research |
| `regime_risk` | 27 Nov | Readings, "not trading rules"; R2 and A1 did not pass the replay. No forward rule | none | no date | quant-research |
| `dissimilarity` | 27 Nov | None. The flag was on for 60% of replay sessions | none | no date | quant-research |
| `borrow_2pct` | 20 Nov | Monitoring series, no pass or fail | printed by `grade_shadow_ledger.py` | not applicable | quant-research |
| `veto_counts` | 20 Nov | Monitoring series; the veto trial (T5) was inconclusive | `scripts/report_veto_counts.py` | not applicable | quant-research |

Related records outside this table:
- H2 steady beta (rebuilt from `fair_combined` rows from 7 Dec; rule in `Theory tests results - 5 Dec.md`): `scripts/grade_steady_beta.py`; one reading at 126
  sessions, about June 2027. Owner: quant-research.
- `book_shadow_books` (S5 conviction weights): one forward test registered in the 12 Nov file; `scripts/report_book_shadow.py`; months of blocks needed. Owner: quant-research.
- T4 no-trade rule (replay on live orders, not a ledger kind): `scripts/grade_no_trade_t4.py` (new), after 30 complete sessions from 1 December, about mid-January 2027. Owner: quant-research.

## Proposed (needs your yes; nothing stopped)
- Stop recording or stop displaying `dissimilarity` and `regime_risk` unless a forward rule is registered for them **before** they reach 60 rows. `turnover_challengers` is covered by `fair_combined` and could stop with them.
- Do not pick a winner from a record without a rule.

## Not checked
Whether a grader for `ai_book` or the S2 bars exists under another name; I searched `scripts/` file names and the register files only.
