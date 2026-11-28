# Monday 23 Nov verification runbook

Purpose: prove on the first trading day that the trader's run record, the shortfall shadow, the 424B2 skip and the radar's session-aware alarm work. Everything here is read-only. Written 22 Nov 2026; both scripts were run end to end that day against the live container (they correctly report "no record" for a day with no trading).

## When
The trader runs after 09:40 ET (about 14:40 UTC) and orders fill by the close; fills are recorded after 16:05 ET (about 21:05 UTC). Run the first check after 15:00 UTC. Run it again after 21:30 UTC to see fills. Do not restart factor-model between 22:00 and 06:00 UTC.

## 1. Run the day check (inside the factor-model container)
```powershell
$env:MSYS_NO_PATHCONV=1; docker exec -w /app -e PYTHONPATH=/app sentinel-factor-model python scripts/verify_trade_day.py 2026-11-23 --radar-nothing-lines (docker logs sentinel-radar 2>&1 | Select-String -SimpleMatch 'produced nothing' | Measure-Object).Count
```
(If the script is not in the container, copy it first: `docker cp scripts/verify_trade_day.py sentinel-factor-model:/app/scripts/`. The radar count comes from the host because the container cannot read the radar's log.)

## 2. What a good day looks like
| Line | Good |
|---|---|
| run record | `orders` about 90 or more, `skip_reason ''`, `scores_sessions_behind 0` or `1`, `halted 0` |
| shadow | `orders` equal to the run record, `unknown` under 20% of orders, `quoted_names` about 50, `bars_scale` between 0.1 and 1 (about 0.3 expected) |
| shadow by source | `iex_quote` and `bars_scaled` rows; a handful vetoed (about 2% of names measured on 21 Nov); `none` rows are names with no usable bars |
| orders in DB | `submitted` equals the run record's orders; `rejected`/`unknown` are small; after 21:05 UTC most submitted show recorded filled |
| 424b2 counter | above 0 and roughly the number of distinct 424B2 filings since the filings container restarted (22 Nov); it counts each filing once |
| radar nothing lines | 0 for the day |
| flags | "no flags" |

## 3. What each flag means and what to do
| Flag | Meaning | Action |
|---|---|---|
| no run record written | The trader made no attempt after the trade time, or the recorder failed (look for `agents.auto_trader.run_record` in the factor-model log) | Tell the parent session; check `docker logs sentinel-factor-model` for "Auto-trader" lines. Do not restart in the night window |
| run skipped: skip_reason | The trader decided not to trade; the text is the cause (`scores are N completed sessions behind`, `factor engine ...`, `positions unavailable`, a halt, or `error:<Type>` for a crash) | If scores are behind, check the nightly factor run; if `error:`, read the traceback in the log; tell the parent session |
| no orders and no skip_reason | A silent day: the book was empty or the market closed | Compare with `is_market_open`; tell the parent session |
| scores are N sessions behind | The model's scores are stale | Check the nightly run finished (factor report `as_of`) |
| run record says X orders sent but the DB has Y submitted | The record's order count differs from the DB rows with status `submitted` (rejected, unknown and duplicate rows are counted separately and shown on the "orders in DB" line, not as sent; a duplicate may legitimately add to the count) | Run `scripts/reconcile_trader_orders.py`; tell the parent session. A few rejected rows (for example USAR, which the broker will not short) are normal |
| no shortfall shadow record | The record-only shadow did not write (a failure is counted as `agents.auto_trader.shortfall_shadow`) | Check the log for that counter; no trading impact |
| more than 20% unknown cost | Many names lack bars or ADV | Check `daily_bars` freshness |
| 424b2_low_value counter is 0 | No 424B2 since the restart, or the skip is not running | After 14:00 UTC on a weekday there are normally some; if still 0, tell the filings owner |
| radar logged "produced nothing" | The alarm fired. Outside the session it should not | Check the time against 04:00 to 20:00 ET; if inside it, a real stall |

## 4. After the close
Re-run step 1 after 21:30 UTC: fills should be recorded and the DB line should show most orders `filled`. Run `scripts/reconcile_trader_orders.py` as in the report if any show unresolved.

## 5. Ten trading days later
Run `scripts/shortfall_shadow_report.py` the same way (copy it to the container first). It prints veto share by spread source, the names that bind, the bar-spread against quote-spread rank correlation, and predicted against realised cost once fills exist. Decision it informs: whether any execution gate is worth proposing. Going live is a separate owner approval.

## Who to tell
Findings go to the parent session (Sentinel State stock correlation agent). Trader skips, crashes or a missing record are the owner's to see the same day.

## News conditional GET (22 Nov check, kept)
Since the 22 Nov restart the collector's cycle time halved (median 3.9 s to 2.0 s, p90 12.3 s to 6.0 s over 358 cycles, 0 unreachable or tracebacks), consistent with unchanged feeds answering 304. Headlines stored on a Sunday morning 07:00 to 13:00 UTC: 108 against 129 the Sunday before, inside normal weekend variation. A 304 counter was added on 22 Nov (`collector_conditional_304:collector-news`); read it Monday to state the share. Safe to keep.

## Bar backfill refresh (deployed 22 Nov 17:49 UTC)
A backfill of bars older than a day now refreshes the `tradfi_bars_5m` aggregate afterwards, a day at a time (at most 3 days per flush, flushes at least 5 minutes apart, failed days counted and parked after 3 tries). The backfill report carries `report['aggregate_refresh']` with `refreshed`, `failed` and `pending`. The first real backfill after this is the thing to watch: `failed` should be 0 and `pending` should fall to 0 over the following flushes (a 60-day window takes about 100 minutes). A restart forgets pending days; `scripts/refresh_bars_5m.py START END` covers them by hand.

**26 Nov change (deployed 02:24 UTC):** pending days are now also drained on their own 5-minute timer, not only after the next backfill. Each flush logs `Aggregate refresh: refreshed N day(s) [dates], failed F, pending P, parked K` in `docker logs sentinel-tradfi`; pending should reach 0. The radar alarm now covers pre-market and the cash session only.
