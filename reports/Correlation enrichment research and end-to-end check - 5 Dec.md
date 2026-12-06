# Correlation enrichment research and end-to-end check, 5 December 2026

Live read about 06:50-07:00 UTC (Saturday, markets shut). Read-only: no service code edited, nothing restarted or committed.

## 1. End to end, by domain

| Domain | State | Note |
|---|---|---|
| Containers | 33 Sentinel containers | factor-model, quant-bag3 and qdrant have no healthcheck |
| Database | 28 GB; timescaledb at 90.4% of its memory limit | disk C: 90% used, 95 GB free |
| Queues | no Kafka lag above 1,000; Redis 347 of 640 MB, 0 evictions | |
| Collection | 70,847 events in 24 h from 70 sources | market anomaly 34,562; prediction trades 29,936; vessel transfers 1,713; headlines 1,296; positions 857; equity blocks 584 |
| Silent source | `filing_extract`: nothing since 3 Dec 21:00 | |
| Errors | tracebacks: civic 25 (all "287(g) spreadsheet link not found on ICE's page"), crypto 14 (upstream) | |
| Correlation | 24 h: 782 ALERT-tier or higher, 68% peer cointegration | theme alerts: none (weekend) |
| Linked context | 2 of 24 ALERT rows in 6 h carried it or a ripple citation | peer and divergence alerts are made outside the correlation service |
| Ripple alerts | not live | agents-heavy and correlation started before the code was committed |
| Reasoning | 19 scenarios in 48 h on 12 subjects | |
| Agents | 72 h calls: baseline 477, quant 194, evidence 129, sympathy 56, macro 34 | 231 resolved calls older than 4 days have no excess return |
| Trading (paper) | 4 Dec: 103 of 103 orders filled, equity 101,121 | factor scores as of 4 Dec (999 names) |
| API | login 200, liveness 200, protected routes 403, sign-up 405 | |
| Alt data | PortWatch to 29 Nov, Wikipedia views to 3 Dec (800 names), GSCPI vintage 1 Dec | context only |
| Frontend | `tsc` passes; vitest 114 files, 728 tests pass | pages not rendered in a browser |
| Python tests | guard `test_no_collector_skips_a_record_in_silence` fails at `collector-civic/corporate_osint.py:335`; the five new OSINT test files pass (42) | an earlier run stopped at that failure after 1,849 passes; full run reported separately |

Not checked: Neo4j and Qdrant contents, dashboard pages, Telegram delivery beyond the manager's log (one failure line).

## 2. The five-layer pipeline audit, checked

The audit (`Five-layer pipeline audit.md`) describes the uncommitted OSINT upgrade. **None of it is running**: no service that holds this code
restarted after the files changed (4 Dec 21:00-22:05 local). Code is bind-mounted, so the next restart of adsb, ais, civic, sar,
enrichment, agents or reasoning loads it.

| Audit claim | Checked | Result |
|---|---|---|
| `collector-geo` not in compose; only writer of country risk | yes | true |
| ADS-B surge and corridor detectors run once per macro region | read | true: every theatre gets a count on every region poll (zeros from elsewhere); a corridor with a baseline of 5 or more reads 0 from another region, a 100% "drop" |
| Aviation enricher drops surge, diversion and landed corporate-jet events | read | true, and with no drop counter |
| PortWatch poller has no caller | grep | true, but **do not schedule it**: collector-macro already stores PortWatch in `portwatch_daily`, and IMF terms bar bulk automated download without permission |
| `OSINT_EVIDENCE_KEY` and the 7 OSINT features have readers, no writer | grep | true |
| Gateway never returns `situational_consensus`; `non_instrument_signals` now empty | read | true |
| No agent sets `osint_exposures` | grep | true |
| `verify_citations()` never called | grep | true; it lives in `services/collector-civic/corporate_osint.py:225`, not `shared/utils/courts.py` |
| Enrichment ignores `maritime_osint` and `attach_osint_provenance` | grep | true |
| `evaluate_tip_and_cue` not on any correlation path | grep | true |
| Duplicate logger line in `soft_correlator.py` | grep | true |
| Cluster tags reach the scenario prompt unsanitised | read | true |
| Memory growth in ADS-B trackers; reasoning output checks only count | no | not checked |

Missed by the audit: the failing guard test above. **Order matters:** the enricher drop currently hides the false ADS-B corridor alerts, so
the ADS-B loop must be fixed before or with the enricher.

## 3. Alternative data (from the integration session's note, 5 Dec)

All nine registered tests failed, so every feed is context only. Attach first: (1) Wikipedia readership on stock-with-news alerts, (2) strait
transits on shipping and tanker theme alerts, with the as-of date (up to 10 days old), (3) Census category against total retail on retail
themes. Show the date, say "background only: tested, did not predict returns", at most two lines, no tag that a rule or grader reads. Hold
npm, Indeed, border trucks, drought, GSCPI, port imports and satellite heat. FRED and FINRA series stay out of alert text and model prompts.
IMF PortWatch needs attribution. Lines on an alert also enter the analyst's prompt if it reads the alert.

## 4. Making correlations richer: research and recommendations

From search snippets; the papers were not read in full.

- Firms covered by the same analysts show momentum spillover (Ali and Hirshleifer; reported alpha 1.68% a month).
- News co-mention networks show lead-lag mostly at one day, with some reversal after controls.
- Language models are used to extract structured events and firm links from filings and news.
- GPT-4 readings of overnight news predicted returns before costs, more for small firms and bad news, and the effect has declined
  (Lopez-Lira and Tang).

None of this shows an edge on this platform's data.

| # | Build | Why | Needs |
|---|---|---|---|
| 1 | Linked context on every alert, including peer and divergence, plus which held longs and shorts it touches | peer is 68% of alerts and carries none | agents and correlation; no model calls |
| 2 | A "what happened next" follow-up on each theme alert (1 and 5 sessions, against random stocks) | nothing new is graded yet | reuses the producer grader |
| 3 | The three alt-data context lines in section 3 | free, already stored | owner's yes for the analyst-prompt effect |
| 4 | Prediction-market prices beside catalysts, labelled as the market's price | about 30,000 prediction trades a day, 719 naming the Federal Reserve | matching rule and tests |
| 5 | Macro and cross-asset themes, and a calendar of coming events for forward-looking scenarios | owner's "oil down, tech up" and what-if asks | calendar sources to be checked for free use |
| 6 | Pre-registered connected-firm catch-up test (text peers, sympathy peers, 10-K customers, co-mention), run on the existing reaction study | the only item that could add a directional signal | registration before any look; may well fail |

## Sources

- https://www.nber.org/papers/w25201
- https://ideas.repec.org/a/eee/jfinec/v136y2020i3p649-675.html
- https://arxiv.org/pdf/2108.05721v1
- https://www.wiwi.hu-berlin.de/de/forschung/irtg/results/discussion-papers/discussion-papers-2017-1/irtg1792dp2021-023.pdf
- https://mdpi.com/1911-8074/12/1/45
- https://arxiv.org/pdf/2512.19484
- https://arxiv.org/html/2604.19476
- https://arxiv.org/html/2304.07619v6
- https://fbe.unimelb.edu.au/__data/assets/pdf_file/0005/5620136/The-Inefficient-Pricing-of-News.pdf

## 5. Built, 5 December (owner: "build on this"; uncommitted)

All six items in section 4 are in the working tree. Full Python suite without tests/stress: 7,959 passed, 28 skipped.

1. Context on every stored alert (`EventStore._join_context`), computed by theme watch for today's movers, basket members and up to 200
   recently alerted stocks. Paper holdings go to Telegram only, not into the alert text.
2. Follow-ups at 1 and 5 sessions on theme alerts, kept on each alert, with a digest (`THEME_FOLLOWUP`).
3. Alternative-data lines (at most two, dated, labelled). 4. Prediction-market prices (at most two, $250,000 traded or more). These two are
   in the alert text, so an agent reading the alert reads them; the write-up model does not.
5. Cross-asset line, upcoming earnings and rate decisions (the latter in the write-up's facts), new baskets: shipping and retail (28 looks a
   day become 32, so more chance alerts).
6. `Connected company catch-up pre-registration - 5 Dec.md`.

A read-only run on live data (4 December session): 14 findings, context for 235 stocks, refresh 22 s; the new lines appeared on the rotation
and theme alerts. Not exercised live: follow-ups (none due), strait and retail lines (no such finding), the store hook and the Telegram line.
