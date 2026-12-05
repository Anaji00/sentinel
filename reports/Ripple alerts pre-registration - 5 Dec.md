# Ripple alerts, live: pre-registration (written 5 December 2026, about 01:30 UTC, before any live alert exists)

Owner, in the agent-suite chat: "Yes, merge and build, rules and model calls". This covers building and testing; deployment is a separate step. The 4 December
replay that motivated it is **not** evidence and no day before the first live alert counts.

## What runs

- Every 15 minutes: `ripple.alerts_for` on the day's headlines, links learned only from the 30 days before; co-movement from the 60 sessions before.
- One alert per name per UTC day, stored with the time it was made, before anything reads it. Descriptive: no forecast row, no size, no order.
- **Model calls:** trigger a newly stored alert; one per name per day; **at most 5 a day**; hosted `groq/openai/gpt-oss-120b` only, and only when it has room
  under the reserve left for other callers; never local; no retry after a timeout or refusal; one attempt. Consumer: the alert's proposed links. A refused or
  failed call leaves the rule alert as it was, and is counted.

## What is judged

- **Entry:** the first stored price after the alert's time (the next open when made outside regular hours). **Exit:** that session's close, and the next close.
- **Return:** each linked stock against SPY over the same span. **Unit:** one alert day (mean over that day's alerts), per ring: learned links, trading-with
  ring, model-proposed price-backed, model-proposed not backed. "Named with it today" is shown and not judged.
- **Question A, does the alert point at stocks that then move?** Mean |excess| of a ring against each stock's own median |excess| over the 60 sessions before:
  informative if the ratio is at least **1.3** with a day-clustered t of at least 2.0.
- **Question B, does it get the direction?** Excess signed by the alert's tone (by "hurt or helped" for proposed links): supported only with mean above zero
  after 20 bps and t of at least **2.5**.
- **Question C, is the price check worth it?** Paired by day, price-backed minus not backed on both measures; the check is kept if either favours it with t 2.0.
- **When:** at **40 alert days**, or **31 May 2027** reporting whatever number there is as "not judgeable" if under 40. Halves must agree for A and B. No look
  at returns before then; counts of alerts and calls may be shown.
- The thresholds in `ripple.py` are frozen at the first live alert. A change starts a new series, dated.

## Counts

One new registered trial. The replay showed one alert in six days, so 40 alert days may take many months.
