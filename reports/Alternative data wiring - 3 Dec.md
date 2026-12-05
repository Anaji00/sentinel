# Alternative data in each layer - 3 Dec 2026

Asked for: build the rest and wire the feeds into each layer. One limit kept: every alternative-data test so far has failed, so the feeds are
context everywhere. They are **not** inputs to the live model, cannot raise or take part in an alert, and are invisible to the trader. Changing that
needs a test registered beforehand that passes, and the owner's explicit yes.

## Layer by layer

| Layer | What was wired | What was deliberately not |
|---|---|---|
| Collection | `collector-macro`: `alt_data`, `alt_wiki`, `alt_keyed` (idle without keys), `alt_series` (npm, Indeed, BTS borders, drought), `alt_publishers` (BLS and New York Fed beside FRED) | - |
| Events (Kafka, enrichment) | `alt_events` publishes notable readings once each as `alt_data_reading` (chokepoint moves of 25%+, each retail release, each pressure-index vintage, up to 3 attention spikes a day). Enrichment stores them unchanged | Anomaly score is 0, so enrichment does not fan them out downstream |
| Storage | TimescaleDB tables 0121-0123 (revisions kept), stock features, the events table | No vectors in Qdrant (they never reach the correlation engine) |
| Correlation | The engine skips the type at intake | No rule, cascade, semantic match or alert |
| Agents | Up to two labelled "context" lines in a stock's case file, each ending "tested, did not predict returns"; they are cut first when a file is full | Agents drop the event type before dispatch: no new model call anywhere |
| Reasoning | Reads the same case files and events table | No new trigger |
| Stock model | Features in `stock_features_daily` for trials that name them | Not in the model's features or the researcher's weekly screen |
| Health | Each feed has a status (ok, stale, failing, idle for a key) from its own release rhythm | - |
| API and dashboard | `/alt-data`, `/alt-data/stock/{ticker}`, Markets "Shipping & retail", an "Alternative data" box on stock pages | - |
| Trading | Nothing | Sizing, caps, stops, execution and the book are unchanged |

## Left out, and why

| Source | Reason |
|---|---|
| FINRA off-exchange volumes | FINRA's general terms (read 3 Dec; the developer API terms page returned 404) allow personal non-commercial use only, forbid building a database or storing content without consent, and forbid use with predictive analytics. Sentinel already collects FINRA short volume and short interest: worth the same terms review |
| CFPB complaints, TSA counts, DHS import list, DOL claims page | Refused automated requests; not worked around |
| Tranco, Greenhouse job boards, Apple charts | Licence unclear or current-only |
| NHTSA complaints | Only a handful of listed car makers; the bulk file is too large for this container |
| USPTO, EIA hourly, BEA, Google Trends | Need an account, key or application |
| Parking-lot car counts, card spending, shipment records | No free source |

## FRED

**Switched on 4 Dec** at the owner's word; see the update at the top of `FRED terms and what Sentinel stores - 3 Dec.md`. The paragraph below is the state on 3 Dec.

`alt_publishers` reads CPI, core CPI, payrolls and unemployment from BLS and the federal funds target from the New York Fed into
`macro_publisher_values`, and the Markets page shows how often they agree with FRED's stored first releases (a gap on an index can simply be a later
revision). First comparison (3 Dec, last two years): CPI and core CPI agree in 22 of 22 months; payrolls in 10 of 23 and unemployment in 18 of 22, with
gaps up to 0.8% and 2.4% of the value, as expected when current BLS figures are set beside first releases (not checked month by month).
**Release events still come from FRED, and nothing stored from FRED was deleted.** Not covered: PCE and GDP (free BEA key) and jobless
claims. Switching the live releases to the original publishers changes what feeds alerts, so it waits for your yes.

## Deployed 3 Dec

Migration 0123; enrichment, agents-fast, agents-heavy, correlation, reasoning, api-gateway, collector-macro and the dashboard restarted at about
18:20-18:33 UTC after the full Python suite passed (7,726). First 12 context events stored with score 0; no correlation row came of them.
Two faults found live and fixed: the drought request returns a second area besides the contiguous states, and npm refused requests sent a second
apart. Coordinated with the parent session: no conflict.

The factor model was restarted at 21:17 UTC, between the trading window and the nightly run, after its log was saved. The first case-file run
(21:21 UTC) wrote 400 files, 238 of them with a context line (the three read back were Wikipedia attention), and its log held no traceback.
