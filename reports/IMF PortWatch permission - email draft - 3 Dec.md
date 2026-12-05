# Draft email to the IMF (not sent) - 3 Dec 2026

To: copyright@imf.org
Subject: Permission request: automated use of IMF PortWatch daily data

Hello,

I run a small software project that uses market and economic data. I would like to confirm that the following use of IMF PortWatch is permitted,
or to request permission for it.

- Data: "Daily Chokepoint Transit Calls and Trade Volume Estimates" (all 28 chokepoints) and "Daily Port Activity Data and Trade Estimates"
  (15 United States ports only).
- Access: the public query service behind the "Access API" link on portwatch.imf.org. One initial read of the history from January 2019 (about
  124,000 rows), then, only when the service reports new data, a re-read of the latest 120 days. Requests are made one at a time with a pause.
- Use: stored in a private database, shown with attribution ("Source: International Monetary Fund, PortWatch") on a dashboard, and used in research
  on whether it helps explain stock returns. Computed year-on-year changes are labelled as our own calculation.
- Commercial status: [choose one: "personal and non-commercial" / "the software may be offered to paying users; please tell me the terms for that"].

Could you confirm whether this is acceptable, whether the automated reads need separate permission, and what attribution you require?

Thank you.

[Name]

---

Before sending: pick the commercial line. Sentinel contains billing code, so answer it truthfully. If the IMF says no, set `PORTWATCH_ENABLED=0`
and recreate `collector-macro`; deleting the stored rows is a separate decision.
