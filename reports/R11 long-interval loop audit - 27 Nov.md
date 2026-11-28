# R11: loops that wait a full long interval after a failure (audit only, 27 Nov 2026)

Method: every `while` loop in `services/` that has an `except`, an `asyncio.sleep` of 3,600 s or more, and no `retry_sleep.next_delay` (AST scan). A failed pass therefore waits the whole interval before the next try. The five loops fixed on 13 Nov (short interest, company facts, fundamentals, vendor shares and one more) already use `next_delay` and are not listed. **No code was changed for this item**: the files are held by agent-suite (agent jobs) or collection-fixes (collectors). I did not read each loop body to see whether its `except` covers the work or only part of it.

Fix for any of them, the same three lines used on 13 Nov: count consecutive failures and `await asyncio.sleep(next_delay(failures, INTERVAL))`.

| Interval | Loops |
|---|---|
| 24 h | `agents/grades_v2_job.py:run`, `collector-filings/insider_history.py:run_forever`, `collector-filings/main.py:_edgar_history_loop`, `collector-filings/ownership.py:run_forever`, `collector-tradfi/main.py:_daily_crosscheck_loop` |
| 12 h | `collector-tradfi/main.py:_signal_backfill_loop` |
| 6 h | `agents/{alert_drift,alert_move,comention,exposure_lens,extract_audit,macro_bars,market_cap}_job.py:run`, `agents/earnings_reaction.py:run`, `collector-filings/contracts.py:run_forever`, `collector-tradfi/main.py:_corporate_actions_loop`, `collector-tradfi/sec_holdings.py:run_forever` |
| 2 h | `collector-tradfi/main.py:_bar_quality_loop`, `collector-tradfi/short_data.py:borrow_loop` |
| 1 h | `agents/{book_shadow,interaction_shadow,news_model_refit,oil_flow_job,shadow_ledger,shock_ledger_job,sympathy_job}`, `collector-macro/main.py` treasury loop, `collector-tradfi/short_data.py:finra_loop`, `correlation/main.py:_edge_retest_loop` |

Suggested order: the 24 h and 12 h ones first (a single failure loses a day), then the 6 h ones; the 1 h ones are not worth it.
