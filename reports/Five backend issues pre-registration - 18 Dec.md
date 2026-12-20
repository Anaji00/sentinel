# Five backend issues: pass marks, 18 December 2026

Written before any fix was run. Source: the frontend session's handoff. Each section says what was measured, what changes, and what would count as a fail.

## 1. Federal Register notices tagged to the wrong companies

**Measured.** 1,124 stored notices (7 to 18 December), 45 with a ticker. 35 of those 45 are tagged only to a company whose name shortens to one ordinary word: "Mexico" (Mexico Fund), "Korea" (Korea Fund), "Taiwan" (Taiwan Fund), "People's" (People Inc), "Freedom" (Freedom Holding) and "City" (City Holding). The other 10 are right.

**Change.** In running text, a name of one word counts as a company only when a legal form goes with it ("Coherent, Inc."). Names of two words or more are unchanged. Stored tags and the model-trial feature built from them are corrected, with a backup first. Long titles are cut between words and marked with "…".

| Mark | Pass |
|---|---|
| T1 | All 10 right tags kept |
| T2 | None of the 35 wrong tags left, stored or newly parsed |
| T3 | No PPLI, KF, MXF, TWN, FRHC or CHCO item from the Federal Register in the morning brief |
| T4 | No Federal Register title in the brief ends inside a word |

## 2. Contracts for BAH, CACI, LDOS and SAIC (and MSI)

**Measured.** The weekly USAspending search never asks for these five, so they show $0. Homeland Security and Justice alone have awarded them contracts since October 2015.

**Change.** A separate search for broad suppliers, limited to Homeland Security and Justice, and to recipients whose name starts with the company's. They are stored as their own kind, so the surveillance totals, the top awards, the activity feed and the material-contract check do not change. The answer says which contracts it counts. A company with contracts but no known deployments is called a federal supplier, not "growing fast".

| Mark | Pass |
|---|---|
| C1 | All five show more than $0 |
| C2 | No stored recipient belongs to another company (checked by listing every distinct name) |
| C3 | Totals, agencies and awards at /civic/money are the same before and after |
| C4 | None of the five is labelled as growing fast on contracts alone |

## 3. Business peers (NVDA shows U and AKAM)

**Measured.** The comparison is sound; its input is not. For AMD the stored "business description" is 3,260 characters of legal warnings, because a sentence citing "Item 1A" was taken as the end of the section. For Qualcomm and Micron it is the results discussion, because a later sentence citing "Item 1. Business" was taken as its start. Intel's report has no such headings, so it has no words at all. TSM files a different form (20-F), which this job does not read.

**Change.** A heading cited inside a sentence is not a heading, and the longest real section is used. Every company's latest report is read again into a separate copy, judged there, and swapped in only if it passes. The similarity method, its threshold and the number of peers stay the same.

| Mark | Pass |
|---|---|
| P1 | Across all companies, the share of peers in the same 3-digit SIC industry goes up |
| P2 | Among companies whose section changed, that share goes up by at least 10 points |
| P3 | Companies with a usable section do not fall by more than 5% |
| P4 | NVDA's eight peers include at least two of AMD, AVGO, MRVL, QCOM, INTC, MU |
| P5 | AMD's peers no longer include MCK, UAL, EVRG or PRU |

If P1 or P2 fails, the swap does not happen. U or AKAM staying on NVDA's list is not itself a fail: each does describe graphics or AI computing in its own report.

## 4. Units of `ret_1d`

**Measured.** `ret_1d` and `ret_5d` on the signal board are ratios (0.049 is 4.9%). Fields ending `_pct` elsewhere are percentage points. One exception on the same board: `weekly_pct` is a 0 to 1 rank.

**Change.** The numbers stay, because four screens already read them correctly. The answer gains a `units` entry for each such field.

| Mark | Pass |
|---|---|
| U1 | Every return, rank and cost field on the board has a unit, and a test fails if a new one is added without it |
| U2 | Every screen that reads `ret_1d` multiplies it by 100 exactly once |

## 5. "Regime shift detected" against "3% chance of a regime change"

**Measured.** The flag has nothing to do with the market, or with model errors. It tests the last 200 anomaly scores, and it fires on 1,000 out of 1,000 shuffles of those scores and on 1,000 out of 1,000 samples of pure noise. It can only say yes. Separately, the list of drifted domains includes every domain marked NORMAL. The hourly drift check in the telemetry worker is sound: today it reads 0.07, against an alarm level of 0.25.

**Change.** The brief reports the telemetry worker's check. The always-on test is removed. NORMAL no longer counts as drifted. The screen says what is measured: how unusual events are scoring compared with the last two weeks.

| Mark | Pass |
|---|---|
| R1 | On scores shuffled between baseline and current, the new reading alarms in under 1% of 1,000 tries |
| R2 | On a real shift (scores raised by 0.3), it alarms in over 95% |
| R3 | With no reading stored, the brief says unknown, never steady |
| R4 | Live, the brief agrees with the telemetry worker's stored report |

# Results, 18 Dec

## Settled before the deploy

| Mark | Result |
|---|---|
| T1 | Pass. The right notices number nine, not ten: the count above was off by one, and the wrong ones number 36. All nine keep their tags |
| T2 (newly parsed) | Pass. None of the 36 is tagged under the new rule, and no stored title gains a tag |
| P1 | Pass. Peers in the same 3-digit industry code: 36.8% before, 45.9% after. With the same companies on both sides: 37.4% and 43.2% |
| P2 | Pass. Among the 126 companies whose section changed: 19.9% before, 48.8% after |
| P3 | Pass. Companies with a usable section went from 735 to 815. 117 gained one and 37 lost one, among them CSCO, PFE, LHX and DE |
| P4 | Pass. NVDA: AMD, QCOM, SMCI, AKAM, MRVL, CRWV, HPE, LSCC. Three of the six named chip makers |
| P5 | Pass. AMD: NVDA, LSCC, MRVL, SMCI, QCOM, MCHP, ALAB, AVGO |
| U1 | Pass. 14 fields, with a test that reads the board's own code |
| U2 | Pass. Three screens multiply by 100 once each. Calls declares the field and does not show it |
| R1 | Pass. 0 alarms in 1,000 shuffles of the live scores |
| R2 | Pass. 1,000 alarms in 1,000 with scores raised by 0.3 |
| R3 | Pass by test |

The swap changed the input of `text_peer_mom_21`, a feature on trial that the live model does not use. Its values from 18 Dec on rest on the new peers, so a judgement that spans the date mixes two definitions.

## Settled live (deployed 07:43 UTC: collector-civic, api-gateway, enrichment, telemetry-worker, frontend)

| Mark | Result |
|---|---|
| T2 (stored) | Pass. 36 notices cleared. The 37 exposure rows they made are set to 0, not deleted. Old values: `logs/archive/fedreg-tags-before-18-dec.json` |
| T3 | Pass, after the evidence store was rebuilt by hand. Until then the brief still read the old packets |
| T4 | Pass, after a second cut was found in `osint_features.py` (200 characters). factor-model runs the old cut until it restarts, so long headlines in a case file can still end inside a word |
| C1 | Pass. LDOS $11.30bn, CACI $5.08bn, SAIC $3.94bn, BAH $3.59bn, MSI $1.47bn |
| C2 | Pass. 35 distinct recipient names, all the company or its subsidiaries |
| C3 | Pass. Agencies and awards identical. Totals identical except for a rounding tail of $0.00000002 on Cellebrite |
| C4 | Pass. BAH, CACI, LDOS and SAIC read "Federal supplier". MSI reads "high oversight headwind" from its 315 mapped agencies |
| R4 | Pass. The brief and the telemetry worker both say no drift, 0.05 |

Side effect: PLTR also reads "Federal supplier" now. It has $4.01bn of contracts and no mapped agency, and the old label called that expansion.

Not live until factor-model restarts: the new 10-K section rule for reports filed from now on, and the second headline cut. The peers shown today already use the new rule. Old peers and words: `logs/archive/text-peers-before-18-dec.json`.
