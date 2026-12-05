# Pre-registration: the late-December agent read (registered 4 December 2026, about 20:00 UTC)

**Already seen, and stated so it is not hidden.** On 4 December I looked at the first 3 graded entry sessions of this sample: baseline +53 bps (t 2.2), own calls +63 (2.3), macro -145 (-4.1), others under 1.2. Three sessions decide nothing. The rules below were fixed after that look.

**Calls.** `agent_predictions` made at or after 26 November 2026 15:51 UTC (the claim-key and deadline-pricing fixes), horizon 24 hours, direction up or down, with `excess_beta`.

**Score.** `excess_beta` signed by direction (positive = the call was right).

**Unit.** Per agent name (each arm separately): one observation per entry session, the mean of its calls. Entry session as the bar grader defines it, so Friday evening to Sunday calls are one session.

**Sample.** Each agent's first 20 graded entry sessions. **Read date:** not before 28 December 2026. An agent with fewer than 20 is "not judged" and is read once when it reaches 20.

**Verdict.** "Beats the market" needs a mean above 0 and t of at least 2.5 (about eight things are tried at once). "Trails" is the mirror. Anything else is "no difference". No second threshold, window or subset is tried afterwards.

**What follows.** Nothing automatically. A pass is a proposal to the owner to leave record-only for that agent; sizing and execution do not change. 20 sessions cannot show a small edge: an earlier estimate put +0.3% at about 780 call-dates, so "no difference" will not mean "no edge".

**Not covered.** 168-hour calls (analyst shadow): their windows overlap and 20 sessions hold about 4 independent weeks.

**Run** (read-only; prints counts only before the date or below 20 sessions):

```
docker exec -i -w /app sentinel-api_gateway python - < scripts/agent_read_december.py
```
