# Closing the open review items (started 29 Nov 2026, ~16:40 UTC, "close still open")

Status words: **fixed** (with how it was checked), **already fixed**, **not a fault** (why), **needs approval** (why), **open** (not yet looked at).

Held back for the owner without asking first: order execution and sizing; monthly-model inputs and their history; database schema changes that
drop, dedupe or expire data; package, image and runtime version upgrades; deleting files or worktrees; anything that runs on a schedule on this PC.

## Items
### Batch A: faults already confirmed

| Item | Status | What was done and how checked |
|---|---|---|
| PIPE-C7 unsaved correlations published | fixed | `save_correlation` returns whether the row exists; every publisher waits for True. Parked failures are replayed every 10 min (record only, 24 h limit, 3 tries; older ones kept on a second list). Unit tests. |
| PIPE-C7 enrichment and gap detector publish first | fixed | Database write moved before the fan-out; a batch that cannot be stored is not published (it is already dead-lettered whole). Gap detector stores, then marks, then publishes. |
| PIPE-C2 alert ranking wipes itself | fixed | Expiry is by send time (member), not by score. Behaviour test. |
| 4.4-7 alert manager sleeps in the consumer loop; webhook needs Telegram | fixed | No sleep, drop is counted; correlation webhook no longer depends on Telegram. (collector-sar and drift items are in batch F.) |
| ENR-C5 `commit({})` commits everything; 13F holdings dropped | fixed | Empty map commits nothing. Migration `0113_events_thirteen_f_data` (adds one column) and writer. The `cyber_data` column is old and harmless. |
| SES-H1 half-day evenings; LTC and SOL stocks read as coins | fixed | Late trading ends 17:00 on half days; bare LTC and SOL are stocks. Test. |
| AGT-C3 consensus prior | fixed | The prior is now the share of predictions where the price rose. **Consensus values from this date are not comparable with older ones.** |
| TRL-C2 saved trial inputs can misalign | fixed | Stops if tickers or dates differ; fee lookup ignores case. The two promised T1 disclosures are not added: the trial belongs to another session. |
| TRL-C1 P-A/P-B takeover windfall | not a fault as run | See the verification report: A3 is a stated bound that decides nothing. |
| TST-C2 two "or True" tests | fixed | Now assert real behaviour. (The wider fake-Redis point is in batch G.) |
| Shutdown handling | fixed | `shared/utils/shutdown.py`; 18 entry points cancel on SIGTERM. Agents already had a handler. Live check pending deployment. |
| PIPE-C9 dead-letter retries lost on restart | fixed | A batch's retries finish (sent or stored) before its offsets are committed. |
| PIPE-C9 telemetry table misses `agent_name` | fixed | Added to the create statement and by `ADD COLUMN IF NOT EXISTS`. |
| PIPE-C9 six collectors mark before publishing | open | Batch F. |

### Batch B: web security, logging and outside calls

| Item | Status | What was done and how checked |
|---|---|---|
| 4.1-1 unstated role becomes analyst; tokens without expiry; revocation ignores `iat` | fixed | Least role by default; a 3-part token needs `exp`; `iat` used when present. Tests. |
| 4.1-2 reset links in logs; limits open when Redis is down; unlimited verify and reset | fixed (waitlist limit open) | Message body logged only in development or with `MAIL_LOG_BODY=1`; sign-in, sign-up, resend, forgot and single sign-on start limits fail closed; verify and reset are limited. |
| 4.1-3 open ledger scan, backtest on the event loop, scenario requests readable by anyone | fixed in part | Ledger verdict cached 10 min; on-miss backtest runs in a thread with a checked ticker; a request is read by its owner or an analyst. **Open:** the radar route still shows the watched list to viewers; `GET /health/redis` still writes a baseline. |
| 4.1-4 price-series symbols go into outside URLs | fixed | Symbol pattern and a cap of 20. |
| 4.1-5 WebSocket pool and revocation | open | |
| 4.1-6 password hashing blocks the server; sign-up timing | fixed | Hashing in a thread; both sign-up branches hash. |
| 4.1-7 schema setup re-runs at every start | fixed in part | Skipped when the schema exists. **Open:** no lock around migrations. |
| SEC-C4 forwarded address read from the left | fixed | Read from the right past our proxies. Per-person limits still need `TRUSTED_PROXY_CIDRS` set, a security setting: **needs approval**. |
| SEC-C7 headline names become tags | fixed further | Names containing ":" are not tags. |
| INF-H1 log redaction gaps | fixed | Password-only addresses, exception arguments and chained causes. Offline proof: neither test secret appears and the traceback is kept. |
| INF-H2 circuit breaker | fixed | One trial at a time; a 4xx is neither success nor failure. Test. |

### Batch D (part): wrong data

| Item | Status | What was done |
|---|---|---|
| 10.1 `USDC`/`BUSD` pair-name cutting could cache a coin price under a stock symbol | fixed | Only a quote currency at the end is removed; dollar tokens keep their names. (`USDC` itself was not cut by the old code unless paired; `BUSD` became `B`.) The funding-symbol lookup is fixed too. |
| 10.3 Kuwaiti and Ivorian ships flagged as North Korean | fixed | MID 447 and 619. **Open:** neighbouring entries in that table (450, 616 to 620) also look shifted and were not verified against the ITU list. |
| 10.3 "Rule 10b-5" read as 10 billion; state names cut to two letters | fixed | Tests. The sign-blind number match is left as it is (open). |
| AGT-C5 run stops on a missing leg figure | fixed | |

### Batch E: dashboard

**Nothing from this batch is applied.** On 29 Nov the Claude Code auto mode check refused the command that would have applied it ("Destructive or Unwanted Actions"), and no other way was tried. `frontend/src/lib/safeNext.ts` was written just before and is not used by anything.
Prepared in the session's patch script `p19_front.py` and waiting for the owner: safe return address after sign-in; proxy limited to the API with unsafe headers dropped, a size limit, a time limit and the length-header fix; sign-out reloads the page; three security headers and tighter development origins; double-click guard on the practice order button; "Systems normal" only when healthy; duration wording; the How It Works position cap (10% to 5%); spreadsheet formula guard; service-worker cache error.

| Item | Status | Why |
|---|---|---|
| 4.5-1 empty region map | already fixed | |
| 4.5-2 `javascript:` links | not a fault in links | React 19.2 refuses `javascript:` addresses in links. Two places set `window.location` from the gateway's own reply. |
| `connect-src` allows any WebSocket host | open | |
| FE-H1 Node 20 image, `npm install` | needs approval | Version upgrade. |

### Needs approval (not changed)

- **Trade execution and sizing:** the broker and order edge cases in 4.2-1 (partial fills, 5xx counted as rejected, name cap on whole shares, limit-price rounding, order id length, book saved before guards, short value in equity); `slice_lots` over-ordering (no caller found); the feature-flag ticker list being bypassed when no ticker is given (kill-switch logic).
- **Model inputs and history:** 4.2-2 to 4.2-4 (tradable funds, return accounting and feature faults, portfolio compounding); PIT-H1 (look-ahead from later filing tags); split records (rules written, nothing run).
- **Database:** DB-H1 index removal; DB-H2 unique keys (need de-duplication) and a retention policy.
- **Versions:** aiohttp, FastAPI and Starlette, Node, nginx; DeFlock and similar library additions.
- **Files and this PC:** the stale worktree under `.claude/worktrees`; scheduled backups.

### Not yet checked

4.2-5 and 4.2-6 (statistics in `quant_calc` and `reaction_study`; one process for many jobs); all of 4.3 (Hawkes and aviation units, model concurrency and quota accounting, prompt injection, scenario tracker, correlation event-loop work, races); 4.4 items 1 to 7 except the alert manager (regions boundary, civic collector, SEC and Finnhub limits, double-encoded insider rows, radar clock and Redis calls, FIX framing, sar and drift); the six mark-before-publish collectors; AGT-C6 (partly confirmed earlier, not fixed); UTL-C2 write path done earlier, UTL-C3 (co-occurrence lift, not fixed); the rest of 10.1 to 10.4; JOB-H1; OPT-H1; 12.2 backend notes; TST-C2's wider fake-Redis point. Also open from our own checks: near-duplicate events holding the similarity cut-off, untested "predicts" links, clustered link-checker trials, Neo4j and Redis restore tests, and the shellcheck step that has never run. Sections 5, 6, 11 and 13 are proposals, not faults.

## Second round, 29 Nov from ~17:45 UTC ("update artifact and fix remaining problems")

Owner's answers: apply the dashboard fixes; fix order handling and use it Monday; fix model inputs and use them now; do the software upgrades,
database cleanup, daily backups and removal of the old code copy. Later: keep 7 daily backups; save the old copy's changes, then delete it.

| Item | Status | What was done and how checked |
|---|---|---|
| 4.2-1 part-filled and expired orders; 5xx/429 counted as refusals; sub-penny limit near $1; long order ids | fixed, deployed (factor-model, 18:22 UTC) | Venue states mapped; an unfinished order's outcome is not stored yet; server errors are reconciled; tick chosen by the price sent; id leaves room for suffixes. Tests. Not yet exercised in a session. |
| 4.2-1 one whole share past the per-name cap | not a fault | The code already refuses that share. Test. |
| 4.2-1 foreign short inflates equity; ticker list bypass; `slice_lots` | open | Not in the question you answered; sizing and kill-switch logic. |
| 4.2-2, 4.2-3, PIT-H1, leg compounding, regime labels | fixed, deployed | See `MODEL_TRIALS.md` (29 Nov). Corrected scores against live ones: rank correlation 0.95; B1 shares 60/89 longs, 69/98 shorts. Next rebuild expected 1 Dec. |
| QNT-C6 split guessing | not changed | The registered coverage check failed (about 80% of guesses have no record, limit 5%). See the split pre-registration. |
| Batch E dashboard | fixed, deployed 18:42 UTC | Applied file by file after your approval. Type check, lint, 703 tests; live checks of sign-in, data refusal, headers and the blocked docs page. Not clicked through in a browser. |
| FE-H1 Node 20, `npm install`; nginx 1.25 | fixed, deployed | Node 22, `npm ci`, nginx 1.28. Old images kept as `:before-upgrade`. nginx warns that its `http2` setting is the old spelling. |
| DB-H1 indexes | fixed in part | Migration 0114 removed three never-read indexes (map position, security, supply chain). Others stay. |
| DB-H2 duplicate protection | not done (recommendation) | No exact duplicates in `tick_quotes` or `tick_trades` (trade key); 3,109 in 14.3 million `option_ticks`. All chunks are compressed, so adding constraints means unpacking them. Nothing deleted. |
| Scheduled backups | done | Windows task "Sentinel daily backup", 07:00 Central, keeps 7 in `backups/daily/`, refuses under 20 GB free. First run through the task completed (3.8 GB). Needs the PC on and Docker running. |
| Restore tests | passed, all three | Database (earlier), and now cache (89,080 keys against 89,102 live) and relationship map (73,763 nodes, 227,989 links; live 73,764 and 227,991). `scripts/restore_drill_graph_cache.sh`. |
| Stale worktree | removed | Its 57 changed and 11 new files are saved in `backups/old_worktree_determined-haslett_29nov` (patch reverse-checked, new files compared byte for byte). Its branch remains. |
| Scenario sweep crash; negative quota counters; summer-time volume curve; double-encoded insider rows | fixed | New insider rows are stored correctly. **Older archived rows are still double-encoded** (a data rewrite, not done). |
| 4.4-2 contract window ending 30 Sep | already fixed | |
| 4.4-3 SEC requests outside the limiter | fixed | 13 requests in four files. The limiter's own 5-second burst point is open. |
| JOB-H1 activist filing marked done before saving | fixed in part | Order fixed. The watchdog half is open. |
| OPT-H1 non-numeric quotes; naive times | fixed | Test. |

## Third round, 29 Nov ~19:30 to 20:30 UTC ("continue iterating through code review, ensure all fixes are live", "fix hawkes")

| Item | Status | What was done and how checked |
|---|---|---|
| Library upgrade (aiohttp 3.14.5, FastAPI 0.162.7, Starlette 1.10.0, Uvicorn 0.54.0) | fixed, live | 7,338 tests passed inside the new image (1 outdated test updated); 30 numeric time limits converted. 24 images rebuilt; old ones kept as `:before-upgrade`. |
| 4.3-1 Hawkes time units | fixed, live | The refit (per second) was consistent. The built-in values, fitted per minute, were applied per second: used always by enrichment's news boost, and by correlation before a refit loads. Decay and amplitudes are converted, keeping each effect's fitted total; the running sum no longer drops all but the last 500 events. Tests. **News scores from today are not comparable with earlier ones.** The calibrations noted before (near-duplicates, bursts) are unchanged. |
| 4.3-2 aircraft speed units and shared threshold | fixed, live | Metres a second converted to knots; aircraft speed scale 600 kn; one threshold per domain. Both thresholds and the aircraft detector warm up again; **kinematic scores from today differ.** |
| 10.1 ship course taken from the last ship in a batch; Class B identity message erasing known details | fixed, live | A second reader of the changed record was caught by a guard test and fixed. |
| 10.1 "COO" matching COOPER; non-dollar market value cached as dollars | fixed, live | |
| 10.2 radar basis shared between messages; rule writer spending its slot over the cap; case-file stale repeats counted as neutral; earnings job's short history | fixed, live | |
| 4.4-2 civic findings removed after a partial download | fixed, live | Removal only after a complete pass. |
| 4.4-6 FIX parser per read | fixed, live | |
| 10.3 option expiry around Good Friday; crash-day regime reading; 12.2 partial-correlation gaps | fixed, live | Tests for the first two. |

**Live check (20:04 to 20:27 UTC, Sunday):** all 22 Python services healthy, on the new library versions, no restarts, tracebacks or error lines; each is running the latest code it loads (checked by following imports); dashboard and web server match their source; no database change pending; sign-in page, liveness and the signed-out refusal behave; events and correlations arriving. 7,344 tests passed, 37 skipped, 0 failed on the deployed code.
**Not yet seen:** tonight's 22:00 UTC model run on the corrected inputs; anything in a trading session; the first scheduled 07:00 backup on its own timer.

### Still open after this round

- **Needs your decision:** a foreign short raising the trader's equity figure, the feature-flag ticker list being skipped when no ticker is given, `slice_lots` over-ordering (no caller); a new registration for share splits; rewriting older double-encoded insider rows; removing 3,109 duplicate option ticks (not recommended).
- **Not fixed:** web socket limits and revocation; the watched list on the radar route being visible to viewers; the waitlist limit; a lock around database changes; `connect-src`; statistics in `quant_calc` and `reaction_study`; one process for many jobs; model concurrency and the rest of quota accounting; prompt injection; expiry-denied forecasts missing from calibration; heavy work on the correlation event loop; two races; civic's archive limits and token forwarding; the SEC limiter's burst and the shared Finnhub key; radar's Redis call count; untracked filing tasks; the satellite collector not exiting; drift checks; six collectors that mark before publishing; AGT-C6; UTL-C3; the other enricher items in 10.1; macro-engine, supervisor, oil-flow, 8-K item 3.02 and look-ahead items in 10.2; the other shared-utility and ops items in 10.3 and 10.4; the watchdog half of JOB-H1; the rest of 12.2; test-suite structure (TST-C2).
- **Not verified:** the neighbouring ship-country codes; our own three findings (near-identical events, untested "predicts" links, clustered link-checker trials); the shell-script check has never run.

## Fourth round, 29 Nov ~22:45 to 23:30 UTC ("Yes, keep going")

Where the "Still open after this round" list above and this table disagree, this table is newer.

| Item | Status | What was done and how checked |
|---|---|---|
| 4.1-3 radar route shows the watched list to viewers | fixed, live | Analyst or above, as on the watch-list route. Test. |
| 4.1-3 `GET /health/redis` writes a baseline | not a fault | Documented design: it stores a start-of-window count and a read does not move it. |
| 4.1-2 waiting-list form unlimited | fixed, live | 10 at once, then 3 a minute; closed when the limiter cannot answer. Test. |
| 4.1-5 live feed | fixed in part, live | At most 100 open; 10 s limit per send; session re-checked every 60 s. Tests. **Open:** one shared subscription instead of one per socket; an origin check. |
| 4.1-7 no lock around database changes | fixed, live | Postgres advisory lock. Test. |
| PIPE-C9 six collectors mark before publishing | fixed in part, live | Marked after the send: social (3), federal register, global fishing watch, FDA approvals, contract awards, 13D/G, 13F flow, macro calendar and FRED (3), earnings calendar, Kalshi. A crash between send and mark can now repeat an item. **Open:** the options last-trade fingerprint. Tests for contracts, social and the federal register. |
| 4.4-2 civic: zip size, token to a "next" address, holdings paging | fixed, live | 64 MB unpack limit; the court token goes only to its own host; a first-page budget stop no longer saves the unfiltered address; a failed page is not marked finished. Tests for the first two. XML parser and compressed map file unchanged. |
| 4.4-7 satellite collector without credentials never starts feeds or heartbeat | fixed, live | **Open:** it still has to be forced to stop. |
| 4.4-6 filing tasks "never cancelled" | not a fault in practice | `asyncio.run` cancels remaining tasks on exit; they are cancelled after the producer closes. |
| 4.3-5 forecasts denied by running out of time not scored | fixed, live | The confidence record now includes them. **The confidence calibration from today is not comparable with earlier.** Test. |
| 4.3-3 model slot held after a failed status message | fixed, live | |
| 4.3-7 signal matrix delete then write | fixed; agents live, **model service pending** | One transaction. |
| 4.3-7 anomaly detector point export | not a fault | `tuple(deque)` runs without releasing the interpreter lock. |
| 10.1 later vessel sanction flags dropped as already sent | fixed, live | |
| 10.1 Kalshi lifetime volume as one bet when the store fails | fixed, live | |
| 10.2 graph lock case and order; headline dedupe id differs per process | fixed, live | Test for the lock key. |
| 10.2 oil-flow repeated rows | fixed; **model service pending** | Summed by site. |
| 10.3 feed health reads healthy when unreadable | fixed, live | Test. |
| 10.4 health script counts every row | fixed | Uses the approximate count. Syntax checked, and the query run once; the script was not run whole. |

**Tests:** full run 7,356 passed, 37 skipped, 1 failed: a guard test counting revocation checks, which the live-feed re-check raised from two to three. It was updated with a dated note and passes (15 tests in the two files run). The full suite was not run again after that test-only edit. No file has more lint findings than the committed one.

**Live check (23:19 UTC, Sunday):** 21 services restarted at 23:12; all healthy with no restarts, tracebacks or error lines; no database change pending; sign-in page, liveness and signed-out refusal behave. Polymarket fell from 54 events to 2 in matched 7-minute windows. Of the earlier trades, one hourly market that had ended made up 145 of 273 from 22:30; most of the last ten minutes' were markets ending that day, two of the busiest no longer in the watched 60 (the old process was still subscribed to them). This round's change to that collector is on the Kalshi path.

**Not restarted:** the model service, because its 22:00 UTC run was in progress. It runs the earlier code for the signal matrix, oil flow and the shared database and health helpers until restarted after 06:00 UTC.

### Seen, not fixed

- **Grader anomaly calibration times out** (database query, 60 s limit). In saved logs on several days since 22 Nov, and again at 20:23 UTC today.
- **Needs your decision:** the model watchdog treating a never-seen engine as stale (it would halt the trader); removing the double send in the quant and stock-correlation agents (changes what consensus scoring receives); an 8-K with both an earnings release and a share sale records only the release (adds new graded events).

## Current status of every item (30 November 2026, about 13:40 UTC (30 November, morning Central))

This table replaces every status and "still open" list above, which are kept as the record of each round. It is built from the same list as the review page.

Fixed 66, Part fixed 25, Open 0, Left as is 4, Not a fault 1.

### Accounts and security

| Item | Status | What it is | What happened |
|---|---|---|---|
| SEC-C1 | Fixed | Anyone signed in could look up any account | Own account only, unless an administrator. |
| SEC-C2 | Fixed | Internal status was readable without signing in | Moved behind sign-in; the open check says only up or down. The address that was defined twice is split: the dashboard's status strip now gets the list it reads (its two source figures had not been loading), and the daily report has its own address. Live. |
| SEC-C3 | Fixed | The admin log did not record who acted | Records the person and address. |
| SEC-C4 | Part fixed | A forged address header could dodge sign-in limits | Address read correctly. Separate limits per person need a proxy security setting that is yours to change. |
| SEC-C5 | Fixed | The ship feed did not check certificates | Checks them. |
| SEC-C6 | Fixed | Map pop-ups could run hostile text | Text is escaped. |
| SEC-C7 | Fixed | A headline could inject alert tags | Alert words and tag-like names are refused. |
| 4.1-1 | Fixed | Unstated role became analyst; some sign-ins never expired | Least role by default; every sign-in expires. |
| 4.1-2 | Fixed | Reset links in logs; missing limits | Links hidden; limits added, including the waiting list. |
| 4.1-3 | Fixed | Costly or private pages open to read-only users | Cached, restricted or limited. One health page writes a counter by design. |
| 4.1-4 | Fixed | Stock symbols went unchecked into outside web addresses | Checked and capped. |
| 4.1-5 | Part fixed | Live connections could exhaust the cache and never re-check sign-in | Capped, timed out, re-checked, and pages on other sites are refused. Still one cache connection per viewer. |
| 4.1-6 | Fixed | Password checks froze the server and leaked which emails exist | Moved off the main loop; both paths take as long. |
| 4.1-7 | Fixed | Database setup reran at each start with no lock | Skipped when present; one runner at a time. |
| INF-H1 | Fixed | Passwords could reach logs | Redaction covers the missed forms. |
| UTL-C2 | Fixed | Stop switches stayed on when unreadable; a stock list was ignored | Order switches fail closed; a list now blocks requests that name no stock. |

### Trading and research maths

| Item | Status | What it is | What happened |
|---|---|---|---|
| QNT-C1 | Fixed | The practice broker could create money | Sales are checked against holdings. |
| QNT-C2 | Fixed | The backtest could keep short positions that cannot be borrowed | Fixed. |
| QNT-C3 | Fixed | Option spread risk could be understated | Mismatched prices are refused. |
| QNT-C4 | Fixed | A missing value made risk read as zero | Fixed. |
| QNT-C5 | Fixed | The trader's loss limit could be missed or bypassed | All-time peak; no trading if the check cannot run. Not yet seen in a session. |
| QNT-C6 | Left as is | Share splits are guessed from share counts | The pre-set test of a replacement failed, so nothing changed. |
| 4.2-1 | Fixed | Order handling edge cases | Part fills, broker errors, price rounding, order numbers, equity with a stranger's short, saving the book only after the last checks, and one kept broker connection. |
| 4.2-2/3 | Fixed | Stock model counted funds and had several calculation faults | Fixed; the picks changed. Older model figures do not compare. |
| 4.2-4 | Part fixed | Portfolio and paper-ledger calculation faults | Compounding, missing opening prices, stop fills, time zones, the size adjustment's history and matching prices by date are fixed and live. Open: saving the portfolio in one step. |
| 4.2-5 | Fixed | Statistics faults | Volatility, two tests, hit counting, a false 'live rate' label, the 30-day scale and the study's held-out check. |
| 4.2-6 | Fixed | Many jobs share one process with the trader | Live since 06:12 UTC: the trader runs in its own service, only one copy can trade at a time, and an alert fires if it goes silent. Checked: exactly one copy is on, and its saved list is unchanged. The research jobs still share the model service. |
| UTL-C1 | Fixed | The backtester read prices backwards and inflated results | Fixed. |
| PIT-H1 | Fixed | Company figures were visible before they were filed | Fixed. |
| OPT-H1 | Fixed | Bad option quotes were accepted | Refused. |
| AGT-C3 | Fixed | The agents' agreement score used the wrong starting odds | Fixed. |
| AGT-C5 | Fixed | One missing figure stopped the recommendation run | Fixed. |
| TRL-C1 | Not a fault | A research script credited a takeover windfall to shorts | That case is a stated bound that decides nothing. |
| TRL-C2 | Part fixed | Research inputs could line up against the wrong stocks | Checked now. Two promised disclosures belong to the session that ran the trial. |
| §10 trials | Left as is | Look-ahead and counting points in registered trial scripts | Not edited: changing a registered trial after its run would undo the registration. |

### Collectors and data

| Item | Status | What it is | What happened |
|---|---|---|---|
| PIPE-C1 | Fixed | The prediction feed went quiet after reconnecting | Resubscribes. |
| PIPE-C3 | Fixed | Main macro prices were always empty | Fixed. |
| PIPE-C4 | Fixed | The watch-list boost never worked | Fixed. |
| PIPE-C7 | Fixed | Results were sent before being saved | Saved first; failed saves are retried. |
| PIPE-C9 | Fixed | Lost retries, unsaved predictions, early marking, no clean stop | Retries, saved predictions, clean stops and early marking, the options check included. |
| ENR-C1–C4 | Fixed | Stopped ships, a swallowed score lift, false price swings, wrong stock types | Fixed. |
| ENR-C5 | Fixed | A safety fault in message commits; fund holdings dropped | Fixed. |
| 4.4-1 | Fixed | Map edges and military ship types | Fixed (the review's own ship codes were also wrong). |
| 4.4-2 | Fixed | Civic collector data cuts, wipes and download risks | Dates, wipes, paging, oversize and booby-trapped files, a compressed map file and the access key. |
| 4.4-3 | Part fixed | Request limits to the SEC and a price service | SEC limiter fixed. Open: four services share one price-service key. A shared wait would sit on the main data path, so it needs a design for what to skip. |
| 4.4-4 | Fixed | Old insider records were stored in the wrong form | New records are correct. 142,527 old trade records and 14,215 old cluster records are converted and checked, with copies kept. |
| 4.4-5 | Part fixed | Radar clock, scoring basis and cache load | Summer time fixed. Open: the scoring basis and thousands of single cache calls. |
| 4.4-6 | Fixed | Split price messages were lost | Fixed. The 'never cancelled' tasks are cancelled at exit. |
| 4.4-7 | Part fixed | Satellite collector, drift check, alert delays | Alert delays, feeds without credentials, clean stop and drift calculations fixed; the second drift measure added. Open: nothing retrains from a drift notice. |
| SES-H1 | Fixed | Half-days and two stocks read as always-open coins | Fixed. |
| INF-H2 | Fixed | A failing outside service was retried all at once | One trial at a time. |
| §10.1 | Part fixed | Smaller data faults in the processing step | Smaller data faults fixed and the unused measures now run. Messages no longer carry values that are not numbers. Parts of an event that had nowhere to be stored, and useful readings from eight sources, are now saved. Live. Open: lower-case graph names, two lookups that match nothing, and message batching. |
| §10 sanctions | Part fixed | Country codes and screening gaps | Live: country codes corrected (48 entries), the shadow-fleet list fixed and nameless ships screened. The 831 saved ship links that named the wrong country are rewritten and checked, with a copy kept. Open: number checks that ignore minus signs. |
| OPS-C1 | Fixed | Backups could not be proven to restore | Repaired; all three databases restored into temporary copies; a daily task keeps seven. |
| DB-H1 | Part fixed | Too many database indexes | Three unused ones removed. |
| DB-H2 | Left as is | No duplicate protection on three tables | Few or no duplicates; adding it means unpacking compressed data. |
| JOB-H1 | Part fixed | A filing marked done before saving; watchdog blind after a wipe | Order fixed. The watchdog halt was left off by your choice. |

### AI, agents and correlation

| Item | Status | What it is | What happened |
|---|---|---|---|
| PIPE-C5/C6 | Fixed | Wrong model answered graded work; three samples were one | Fixed, and the change is marked on the series. |
| PIPE-C8 | Fixed | Dead overload brake; events matched themselves; forecasts confirmed themselves | All switched on. |
| PIPE-C2 | Fixed | Alert ranking erased itself | Fixed. |
| AGT-C1/C2/C4 | Fixed | Graph questions that failed or never matched; a link checker stuck on ten links | Fixed and switched on. |
| AGT-C6 | Fixed | Agents sent results twice or to the wrong channel | Each result goes once. |
| 4.3-1 | Fixed | Event-burst effects faded 60 times too fast | Fixed. |
| 4.3-2 | Fixed | Aircraft speed in the wrong units | Fixed. |
| 4.3-3 | Part fixed | AI call queueing and usage counting | Time limits, usage estimates, caller names, held and stolen slots, negative counts and the hosted-model queue fixed. Open: calls that may fall back to the local model still queue. |
| 4.3-4 | Fixed | Outside text reached AI prompts unfiltered; a second pass went unchecked | Common injection phrases are filtered and the second pass is checked. A filter cannot stop every injection. |
| 4.3-5 | Fixed | A forecast check could crash; expired forecasts went unscored | Fixed. |
| 4.3-6 | Part fixed | Slow work and statistics in the correlation engine | Two heavy steps moved off the main loop; one test corrected (the third was already off it). Open: monthly economic figures paired with five-minute prices, and two time-alignment points. |
| 4.3-7 | Part fixed | Races between tasks | Signal table fixed; one reported race is not real. Open: one filing job skips the AI usage allowance. |
| UTL-C3 | Fixed | A score for event types that occur together is inflated for busy types | Live: each type and pair is counted once per 15-minute window, so a type that never stops scores neutral. Counting started again, and a pair needs 25 shared windows before it is suggested. |
| §10.2 | Part fixed | Faults in several agents and jobs | Options table, rate history, locks, graph writes without a lock, duplicate rows, headline ids, missed share sales and the paper ledger's short history fixed. Open: look-ahead points in three grading jobs, and one filing reader outside the shared AI allowance. |
| §10.3 other | Part fixed | Shared helpers | Order splitting, feed health, option dates and crash-day reading fixed. A flagged averaging fault is in code nothing runs. Open: a record of scored forecasts only grows. |
| Grading timeout | Fixed | Found by us: a grading query could run past its time limit | Rewritten; same 62,778 rows. |
| Our findings | Part fixed | Found by us: duplicate events hold the similarity cut-off high; many 'predicts' links are untested; one busy spell counts as many trials | Live: the link checker reaches links whose ends have only a name, and tests each link at most about once a day of source activity, so one busy spell counts once. Left as is: the similarity cut-off stays at 0.90, because removing duplicates would not lower it; it now says it is at its limit. Changing how it samples would change alerts and needs its own test. Many links are still waiting their turn with the checker. |
| §5.1 idle model | Fixed | The agents service loaded a search model that nothing used | Removed. Found when reading the review's performance section. |

### Dashboard

| Item | Status | What it is | What happened |
|---|---|---|---|
| FE-C1 | Fixed | Endless sign-in loop | Fixed. |
| 4.5-1 | Fixed | Map regions were empty | Already fixed. |
| 4.5-2/3 | Fixed | Unsafe links and redirects | Redirects fixed; the link risk is blocked by the framework. |
| 4.5-4 | Fixed | The pass-through to the server was too open | Limited. |
| 4.5-5 | Fixed | Sign-out kept data on screen | The page reloads. |
| 4.5-6 | Fixed | Weak browser security headers | Added; live connections limited to this site. |
| 4.5-7 | Part fixed | Smaller screen faults | Status wording, double orders, sign-in layout, clock redraws and overlapping map loads fixed. Keyboard access on some cards: a search found no case, so it is unconfirmed. |
| FE-H1 | Fixed | Out-of-date runtime; wrong position limit shown | Upgraded and corrected. |
| §12.2 | Part fixed | Smaller calculation and browser notes | Correlation gaps, offline cache, spreadsheet export and replay chart fixed. Open: a record of scored forecasts only grows. |

### Running and testing

| Item | Status | What it is | What happened |
|---|---|---|---|
| OPS-C2 | Fixed | Health checks passed without checking | Now check each service. |
| OPS-C3 | Fixed | A stale copy of the code went into every image | Excluded and removed; its unsaved changes were kept. |
| 4.6-1 | Fixed | Libraries with known security flaws | Upgraded. |
| 4.6-2 | Part fixed | Container memory settings | Live: the database limit is 2.5 GB and saved; five services that used 'latest' are pinned to the versions already running; the cache health check no longer puts the password on its command line. Open: the other memory settings, and the cache server itself is still started with the password on its command line. |
| 4.6-3 | Fixed | Backups and logs went into images | Excluded. |
| 4.6-4 | Part fixed | The two automatic check pipelines differ and ignore security findings | The second pipeline now also lints the dashboard, checks model references and uses the same dashboard runtime. Open: they are still two pipelines, and security findings are advisory. |
| 4.6-5 | Part fixed | Project tidiness | Line-ending rule present, empty stray folders removed, README claims corrected. Open: one settings file. |
| TST-C1 | Fixed | Tests skipped or unable to run elsewhere | Checks see every collector, the civic collector reports arrivals, missing test packages added, and no test reads the private settings file. |
| TST-C2 | Part fixed | Weak test stand-ins and tests that always passed | Always-passing tests fixed. The shared realistic stand-in needs a new test package, which you chose not to add. |
| §10.4 | Part fixed | Monitoring, scripts and test speed | Monitoring loads itself, the health script is cheap, the cap-repair script needs a flag, and tests no longer write into the reports folder. Open: other unguarded scripts, test speed and isolation. |
| Shell check | Part fixed | A script checker has never run | The second pipeline already runs it. It has not run on this computer; you chose not to add the tool. |
| §5, 6, 11, 13 | Left as is | Proposed new tools and redesigns | These are suggestions, not faults. None adopted without a measured need. |

## Claims in the parts of the review read on 30 Nov

### Corrections from the first check, 29 November, before any fix: the review's faults

| Verdict | Claim | What was found |
|---|---|---|
| Overstated | The backup script checksums its own checksum file, so every restore fails | False: the list is built before that file exists. The backup had other real faults, since repaired. |
| Partly | Anyone can fake their address to get round sign-in limits | Not possible as set up then, because forwarded addresses were ignored. For the same reason, people behind the proxy shared one limit. |
| Partly | The short-selling rule keeps positions for ever and fills the book with stocks that cannot be borrowed | It could happen, but not with that day's list: 994 of 998 ranked stocks could be borrowed. Fixed. |
| Partly | Three AI samples came back identical because the saved-answer key leaves out a setting | The reason was wrong (the setting is in the key); the effect was likely, because nothing numbered the samples. |
| Partly | Ship type codes 35 to 39 are military | Both the code and the review were wrong: only 35 is military. |
| Partly | Four large tables have no protection against duplicate rows | Three do not; the fourth does. |
| Partly | An empty save of reading positions saves every position | The shared code would, but the callers read did not send an empty one. Fixed anyway. |
| Overstated | A stop switch kept only in the cache is lost on restart | Weak: the cache writes its changes to disk. |
| Overstated | A research script hands short positions a 30% takeover gain | That version is a stated bound that decides nothing, and the trial's rules were left unchanged. |
| Overstated | Two listed library flaws put the platform at risk | No route to either was found: one needs a kind of web server not used here, the other forms that are never read. The libraries were upgraded later. |
| Overstated | The stop switches' weak spot (not in the review) | The first check found something the review missed: the master stop switch did not reach the trader. Fixed. |

### Summary and scorecard (§1)

| Verdict | Claim | What was found |
|---|---|---|
| Holds | Size: about 1,400 Python files, 419 TypeScript files, 36 services, 49 web route files, 203 scripts | Today 1,415 saved Python files plus 18 new, 421 TypeScript, 36 services, 49 route files, 215 scripts. The review also gives 215 elsewhere. |
| Overstated | The scorecard's counts of critical findings | Its two scorecards add to 55 critical findings; the items it lists with a critical label number 44. |

### Strengths (§2)

| Verdict | Claim | What was found |
|---|---|---|
| Holds | No raw SQL injection in the web routes | The five queries built as formatted text insert only fixed column lists and a number already converted to an integer. This was not a full security audit. |
| Holds | No loose 'any' types in the dashboard code | None found outside tests; the one text match is the word in a comment. |
| Not checked | Secrets handling and separation of logic from input and output | Judgements rather than testable claims. |

### Speed and structure (§5)

| Verdict | Claim | What was found |
|---|---|---|
| Overstated | The nightly stock model takes about 8 hours and 8 GB at its peak | The last three nightly summaries came 4.5 to 5 hours after the 22:00 UTC start; an earlier one came at 09:33. It used about 4.6 of its 8 GB during tonight's run; the peak was not measured. |
| Holds | The agents service loads a search model that nothing uses | True. Removed. |
| Holds | Some pages make many one-at-a-time requests | Seen for price alerts (one query per alert), market sizes on the radar page and stored backtests. They cost speed, not correctness; not changed. The radar collector's count was not measured. |
| Holds | A new broker connection for every trading call | True. The trader now keeps one. |
| Holds | A message producer leaked on every feedback post | Fixed earlier. |
| Partly | 10 Python files are over 1,500 lines and 312 sit in one shared folder | Larger today: 12 files and 322. The share used by only one service was not checked. This is tidying, not a fault. |
| Partly | Put the trader in its own container and move heavy work to other processes | The trader's own service is written and not yet live. The other heavy work has not been moved. |

### Suggested tools (§6 and §13)

| Verdict | Claim | What was found |
|---|---|---|
| Overstated | Add a hardened XML library now to block 'billion laughs' attacks | The containers use XML parser version 2.8.3, which already limits that attack, and Python's reader does not fetch outside files. The civic spreadsheet reader now also refuses document type declarations. |
| Overstated | Three changes would free about 5 to 6 GB of memory | Those are limits, not measured use. During a quiet spell tonight the three services named used about 1 GB together. |
| Partly | A database connection pooler would prevent out-of-memory crashes | Tonight's crash was the database reaching its memory limit. The limit was raised; whether a pooler would have helped was not measured. |
| Not checked | Replacements for the message system, vector search, migrations, data frames, record matching, position sizing, mapping and model serving | None adopted. Each changes a working part and needs a measured reason first; the position-sizing one would also need your OK. |
| Not checked | A 16% error rate in matching company names, and speed-up figures | Not measured. |

### Tool advice from the first check

| Verdict | Claim | What was found |
|---|---|---|
| Holds | Test-only tools and a shell-script checker are worth adding | Judged useful then. You later chose to add no new tools. |
| Partly | A newer message system, another search model, another map library, another sizing method | Advice was to wait: each needs a planned move or a measured reason, and the sizing one would change trading. |
| Not checked | The other suggested tools and the claimed memory and speed gains | Put off until a bottleneck is measured. The gains were not measured. |

### Roadmap (§7)

| Verdict | Claim | What was found |
|---|---|---|
| Partly | Phase 0: urgent fixes | Done except part of one: separate sign-in limits per person need a proxy security setting that is yours to change, and the sign-in pages do not pass on the visitor's address. |
| Partly | Phase 1: security, reliability and checks | Mostly done. Open: one merged check pipeline, two new scanning tools and one shared live connection. The 5 MB stray file the review names is now deleted. |
| Partly | Phase 2: speed, memory and screens | Done: the kept broker connection and the listed screen fixes. The separate trader service is written, not yet live. Open: wiring the order replay into the live trader (needs your OK), model speed-ups and the memory plan. |
| Partly | Phase 3: restructuring and new tools | Checked on 30 November, not started. See the next group for each part. |

### Phase 3 checked part by part, 30 November: faults fixed, no restructuring

| Verdict | Claim | What was found |
|---|---|---|
| Partly | Break up the largest files | The files are real and large: up to 3,600 lines. Splitting them fixes no fault and does nothing measured for accuracy or returns. Not done. |
| Partly | Sort the shared folder into groups | 332 files. 127 are used by one service only (38%; the review said 46%). For 18 no importer was found; several are still named elsewhere, so none was deleted. Not done. |
| Overstated | Replace the database change script with a new tool | The missing lock was added earlier. Instead of a new tool, a test now fails if an already applied step is edited. |
| Overstated | Add a market-calendar library | Not needed: the services' holiday table runs to the end of 2027. The dashboard clock, which ignored holidays, now uses a copy of it, and a test fails if they differ. Live. |
| Partly | Add a volatility library | Tested under rules written first, on 85 watched stocks. On 5-minute prices the current figure is about 47% too high. On hourly prices it did better than the replacement, so by the rules nothing changed. It feeds one line of one agent's text. |
| Holds | Add tracing across the whole pipeline | A real fault, fixed without a new tool: 184 of 269 recent correlations kept their event's tracking number, and 0 of 68 scenarios kept their correlation's. Three places that dropped it are fixed. After restart, 3 of 3 correlations kept it; no new scenario had appeared yet. |
| Not checked | Move both maps to a new map library | Not tried or measured. It would mean rebuilding both map screens. |

### Richness of the pipeline, 30 November: found by checking it end to end

| Verdict | Claim | What was found |
|---|---|---|
| Holds | The AI writer missed each alert's own evidence | Its headline, cited lines and measurements were not in the prompt. Added. Live. |
| Holds | The 'peer link' alert said its links had passed a test | False for the ones the test did not support. It now says how many passed; the first live one read 0 of 5. Live. |
| Holds | One thin alert type took most scenarios | 63 of 69 in a week, with no supporting event. A scenario now needs something measured or observed, and one type gets at most 3 of the day's 12. On last week's data: 25 scenarios instead of 69. Live. |
| Holds | Rules written by the AI paired unrelated things | Timing alone counted as a link even for events that arrive every minute. 17 of 22 such links are explained by chance; their rules raised 175 alerts last week. Shipped rules are unchanged. Live. |
| Holds | Scenarios did not record their stock, and signals' numbers were ignored | The stock is now kept, seen on the first new scenario. Signals become checkable claims: about a third of stored ones by fixed rules. That first scenario had none of three: all needed hourly or order data. |
| Holds | A temporary outage was read as a broken message | Such messages were never retried. Fixed. Live. |
| Partly | The AI writer names causes nothing showed it, and its price thresholds sit inside normal noise | 40 of 69 mentioned insiders and 55 manipulation; 57% of price thresholds were under half the usual move. New instructions are being tested in drafts nobody sees, to be read after 40 pairs. |

### Coverage (§14)

| Verdict | Claim | What was found |
|---|---|---|
| Overstated | Every major layer has now been audited | It missed real faults found here: most African ship country codes were wrong (it named only two codes), and the master stop switch did not reach the trader. |

### Fifth and sixth rounds, 29 Nov ~23:40 to 30 Nov ~00:55 UTC

**Approved by the owner (AskUserQuestion):** the three trading faults (foreign short raising equity, ticker list skipped, `slice_lots`), stopping the double sends, recording a share sale filed with earnings, and rewriting the old insider rows after a backup. The watchdog halt was not approved. The order replay (`shared/utils/order_replay.py`) got the same equity change as the live trader; both order routes now name the stock to the switch.

**Insider rows:** 142,527 `sec_form345_history` rows converted year by year. The first attempt (an update joined to a copy) changed nothing on compressed chunks and its check rolled it back. The second used the single-table form of the earlier migration; every value equals the old text read as JSON, and every ticker matches its row. Old values: `backups/insider_double_encoded_before_29nov.csv`. 14,215 `insider_cluster_g3_history` rows have the same fault and were **not** changed.

**Guard tests changed on purpose, each with a dated note:** agent silent-return ceiling 27 to 30; revocation checks 2 to 3; two insider-cluster tests (the cluster is no longer returned); hosted call-site wording; two tests now read `.env.example` instead of `.env`; the collector telemetry check also sees `for_service`.

**Shared folder:** the parent session built its Phase 3 stock features in the same tree and applied migration `0115`. It confirmed its files loadable before any restart; this session did all restarts. Loading its code makes filings re-fetch SEC company facts for all issuers (a few hours), tradfi download nine 13F files outside session hours, and (after 06:07 UTC) the model service run two new trial-feature jobs.

**Checks:** 7,421 passed, 26 skipped, 0 failed; no file with more lint findings than committed; dashboard typecheck, lint and 703 tests. Dashboard rebuilt (old image `sentinel-frontend:before-30nov`). 20 services restarted 00:29-00:31 UTC and checked at 00:47 (healthy, 0 restarts, tracebacks or error lines); agents-heavy restarted about 00:50 after the 00:10 filing-reader batch ended. Live: socket accepted from this host and refused (403) from another origin; satellite collector stops in 2 s, exit 0. **The model service is not yet restarted.**

**Database crash, 00:55:03 to 00:55:27 UTC 30 Nov:** the 1.5 GiB timescaledb container was OOM-killed (signal 9) and recovered. A read-only scan of every archive chunk by this session was just starting, with the SEC company-facts re-fetch and the model run also going; the cause is not established. The killed backend's last statement was a pool reset, not that query. Seen afterwards: 61 failed vessel-position batch writes (not retried), one failed reaction-study run, failed civic-audit, earnings-estimate, news-scorer and bar-refresh passes, and company-facts issuers (left unmarked, so still due). No further errors in enrichment after 00:55; model service still computing.

**Insider-cluster records:** the owner approved converting the 14,215 `insider_cluster_g3_history` rows ("Back up and convert"). Nothing in services, shared code, scripts or the dashboard was found reading their stored fields. Held for the 06:07 UTC check: back up by year, check the file, convert by month with the same value check. The script that wrote them (`scripts/backfill_insider_clusters.py`) now passes the object.

**Also seen:** the old grading query returned the same 62,778 rows in 19.9 s with a warm cache, so its timeouts happen under load; the new one took 5.6 s then and 16.1 s on first run.
