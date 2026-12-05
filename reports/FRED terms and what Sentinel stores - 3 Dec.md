# FRED's terms and what Sentinel already stores - 3 Dec 2026

## Update, 4 Dec 2026: the owner said to switch (option 1)

| Series | Now read from |
|---|---|
| CPI, core CPI, payrolls, unemployment | Bureau of Labor Statistics public API (keyless: checked every 10 minutes 12:30-15:00 UTC on weekdays, else every 4 hours) |
| PCE, core PCE, real GDP | Bureau of Economic Analysis NIPA flat files (keyless; downloaded only when changed) |
| Fed funds target, upper bound | Federal Reserve FOMC statement, then the New York Fed |
| 10y-2y, 10y-3m | US Treasury daily par yield curve |
| **Still FRED:** initial jobless claims | The Labor Department page refused automated reads |
| **Still FRED:** high-yield and investment-grade spreads | ICE BofA data; no free original source found |
| **Still FRED:** Chicago Fed financial conditions | The Chicago Fed file reached here ended in April 2026 |

The first-release archive now reads only jobless claims from FRED. The publishers' figures are recorded in `macro_publisher_values` as they
appear. **Nothing stored from FRED was deleted**; that still needs a separate yes, as does writing to the St. Louis Fed about what remains.
Series keep their FRED ids as names, so nothing already announced is announced again. The text below is as written before the switch.

## What the terms say

Read on 3 Dec from [FRED legal](https://fred.stlouisfed.org/legal/) (first half verbatim; the rest of the page came back only as an unreliable
summary) and the [FRED API terms](https://fred.stlouisfed.org/docs/api/terms_of_use.html) (read in full).

- Legal page, prohibitions, without the Bank's prior written consent: "Store, cache, or archive any portion of the FRED® Services or FRED® Content".
- Legal page: no use of FRED content "in connection with the development or training of any software program or system or machine learning".
- Legal page: public-domain and "citation required" series "may be used for internal commercial uses" with attribution.
- Copyrighted third-party series need the owner's permission for anything beyond personal use; the St. Louis Fed says it cannot grant it.
- API terms require the notice "This product uses the FRED® API but is not endorsed or certified by the Federal Reserve Bank of St. Louis."
- The API terms page itself has **no** storage clause. Whether the legal page's ban binds API users in the same way I could not confirm verbatim.

## What Sentinel does with FRED

| Where | What | Stored |
|---|---|---|
| `collector-macro` / `fred_releases.py` | CPI, core CPI, payrolls, unemployment, PCE, core PCE, GDP, jobless claims, Fed target rate, published as release events | Yes: events, which AI agents read |
| Same file, context series | High-yield and investment-grade spreads, two yield-curve spreads, the Chicago Fed financial conditions index | Yes. The two spread series are ICE BofA data, which I expect carry a copyright label (not checked per series) |
| `collector-macro` `_first_release_loop` | Each release series as first published since 2015 (ALFRED) into `macro_first_release` | Yes, a standing archive. I found no reader of this table outside the writer |

I did not search the dashboard for the required notice.

## Options

| Option | Effect | Cost |
|---|---|---|
| 1. Take each series from its original publisher: BLS (CPI, payrolls, unemployment), DOL (claims), BEA (PCE, GDP), the Federal Reserve (target rate), Treasury (curve; already collected directly) | Removes the FRED question for most series | A day or two of collector work; BEA needs a free key; first-release history would build up from now |
| 2. Ask the St. Louis Fed for written consent (stlsFRED@stls.frb.org is the contact the page gives for data questions) | Keeps things as they are if granted | An email; copyrighted series still need ICE |
| 3. Stop the archive (`macro_first_release`) and drop the two ICE series, keep live reads | Smallest change | Loses credit-spread alerts and the vintage table |
| 4. Change nothing | - | The terms question stays open, more so if Sentinel is ever sold |

My recommendation is 1, with 2 sent in parallel. Each needs the owner's yes; deleting stored rows needs a separate yes.
