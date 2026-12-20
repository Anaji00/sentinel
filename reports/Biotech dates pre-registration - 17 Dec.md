# Biotech dates in What's coming: pre-registration, 17 Dec 2026 (expansion N4)

Written before the first live run. Description only: these dates go on the calendar, not into any signal, rule or trade.

## What is built

Two new kinds on What's coming (`/everyday/coming`), each collected every 12 hours by the everyday job and kept 3 days:

- **Drug trial** (`sentinel:everyday:trials`). ClinicalTrials.gov API v2: company-run Phase 3 studies, still running, whose primary
  completion date falls in the next 45 days. The sponsor name goes through the SEC alias registry; a trial is listed only when the
  sponsor resolves to a ticker with a live quote, or to a numbers-card company. Month-only dates are left out. At most 8 a day.
  Wording: "Phase 3 trial's main results due", with the caveat that the date is the sponsor's estimate of when the main results
  are *collected*, not when they are announced.
- **FDA advisers** (`sentinel:everyday:fda`). The FDA advisory committee calendar's own data file
  (`fda.gov/datatables-json/advisory-committee-calendar-json`, the JSON its calendar page loads), drug, biologic and device
  centres only, next 60 days. The nearest 8 meeting pages are read for "submitted by <company>"; a listed company's product is
  shown as important, a meeting naming none as low importance. Wording says an advisory vote is advice and the FDA decides later.

Both are free US government sources with no key or account. No model calls.

## What we saw before building (probes, 17 Dec)

- ClinicalTrials.gov: 199 studies matched the query for 17 Dec - 15 Feb; 150 with a full due day. Most frequent sponsors:
  AstraZeneca 9, Janssen Research & Development 6, Pfizer 4, Hoffmann-La Roche 4, Takeda 3, GlaxoSmithKline 3, and several
  Chinese companies not listed in the US.
- FDA calendar: 202 meetings in the file, two ahead (21 Jan 2027 tobacco, 8 Feb 2027 nervous-system drugs). The 8 Feb agenda
  names Biohaven's troriluzole.

## Pass marks (judged on the first live run, and again on 31 Dec)

1. **Matching precision.** In a hand check of 20 listed trials (all of them if fewer), at least 18 carry the sponsor's correct
   US ticker (an ADR counts for a foreign parent). Two or more wrong companies: matching is turned off until fixed.
2. **No invented companies.** A sponsor not listed in the US (for example a private or China-only company) never gets a ticker.
   Any one case fails this mark.
3. **Coverage, reported, not a pass mark.** The share of sponsors that resolve is written down as found. Janssen
   (a Johnson & Johnson unit) and Hoffmann-La Roche (Roche, OTC) may not resolve; that is a known gap, not a failure.
4. **FDA rows.** Every meeting in the next 60 days from the three centres appears; the 8 Feb 2027 meeting shows Biohaven
   (BHVN) if BHVN is quoted, otherwise appears as a low-importance meeting with no company. A wrong company fails.
5. **Quiet failure.** If either source fails, What's coming still shows everything else, the failing kind says
   "not collected" and the failure is counted (`agent.everyday.biotech`).

## Not built

- The FDA's own decision dates (PDUFA goal dates) are not published by the FDA in one list; company press releases and paid
  calendars carry them. Not collected.

## First live run, 17 Dec 07:56 UTC

Judged after the deploy at 07:48 UTC, against the marks above as written.

1. **Matching precision: passed.** 159 studies were read, 133 with a full due day, from 99 sponsors. 24 trials at 12 listed
   sponsors were kept, all checked by hand, and all 12 carry the right US ticker: Pfizer (PFE), Novo Nordisk (NVO, an ADR),
   AstraZeneca (AZN), TG Therapeutics (TGTX), Colgate-Palmolive (CL), Ocular Therapeutix (OCUL), Amgen (AMGN), MoonLake
   Immunotherapeutics (MLTX), Insmed (INSM), Incyte (INCY), IDEAYA Biosciences (IDYA) and Regeneron (REGN).
2. **No invented companies: passed.** No sponsor without a US listing got a ticker.
3. **Coverage, reported:** 12 of 99 sponsors resolved to a listed company.
4. **FDA rows: passed, with a change in the source.** The run found no drug, biologic or device meeting in the next 60 days. The
   FDA's own file was re-read at 08:00 UTC: it now has 201 meetings, not the 202 seen in the morning probe, and the 8 Feb 2027
   meeting (Biohaven's troriluzole) is no longer in it. The only meeting ahead is the 21 Jan 2027 tobacco meeting, which is outside
   the three centres. So the empty list is correct, and no wrong company was shown.
5. **Quiet failure:** not seen; both sources answered.
