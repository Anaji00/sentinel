# Scenario claims version 3, read with their direction: rules written before any result (31 Dec 2026)

Record only. Nothing here changes a scenario's text, status or confidence, an alert or a trade. No model call is added; fewer are needed.
It starts on the day `SCENARIO_CLAIM_DIRECTION=1` is set. Until then version 2 goes on as it was. No met or not met count, split or verdict was
looked at in deciding this: only the sentences, the rule each was turned into, and how many had settled.

## 1. Why version 2 cannot be read as planned
- 202 of its 214 settled price claims were stored as a move of a given size either way. The writer had named a direction in the comparator or in
  the sign of the threshold, and version 2 uses neither.
- "Daily close change below -3%" was stored as "stays within 3%", which is the opposite. "Daily close below 5%" under a sell-off could be too.
- 1,402 of its 2,022 claims were refused. The most common refused sentence was "daily close" with a percentage. Rules could not place it, and the
  model call that could is made only when the hosted quota has room to spare.

## 2. What version 3 does
- Above a positive number is a rise of at least that size. Below a negative number is a fall of at least that size. Above a negative number is
  "does not fall that far". A "move" with no direction stays a move either way.
- **Below a positive number is refused**, because it can mean a fall or a smaller rise. `SCENARIO_SIGNED_SIGNALS` asks the writer for the form
  that has one meaning.
- Volume "relative to" or "a multiple of" its own 20-session average is a volume claim. Any other average or comparison is still refused.
- Start day, sessions, settling, the chance rate and the verdict rules are version 2's.

## 3. Readings
- The readings registered on 30 November, 4 December and 24 December (sections on claims, verdicts, move chance and written probabilities) apply
  to `version = 3` rows only, with the same sizes, tests and pass marks, each from zero. Version 2 rows are kept, settled and not counted.
- The 60-claim check by a person comes first, as before: more than 3 wrong of 60 fails it.
- Expectation, stated now: on the stored sentences of 24 to 31 December, rules alone place 181 of 280 signals about stocks, against 100 before.

## 4. If the way probabilities are asked for changes (added 31 Dec 2026, before any version 3 row exists)
- All 55 scenarios of 24 to 31 December gave multiples of five and 29 gave 55/30/15, the split the prompt itself quotes as a habit to avoid.
- `SCENARIO_ODDS_LAST` removes that example and asks for each probability after its reasoning. If it is set, the reading of written probabilities
  counts only scenarios whose stored research pack lists it in `writer_switches`, from zero. The other readings are not affected.
- It is judged first on whether it does anything: the share of scenarios whose three numbers are all multiples of five, over its first 40. At
  half or more it has not worked, and is switched off. Different numbers are not better numbers. Only the reading above can show that.
