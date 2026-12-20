# The agents in the crisis replay: pre-registration, 17 Dec 2026 (expansion N6)

Written before the replay was run. The crisis replay (`tests/integration/daily_crises.py`, 45 cases) tested the correlation rules
only. This adds the two rule-based agent checks that judge a single stock's move, with no model calls:

- **The divergence detector** (`shared/utils/divergence.py`, run by `services/agents/divergence_watch.py`): does the stock's move
  count as a break from its peers, is news naming it alone ("news" or "unexplained"), and which tier (ALERT, or ELEVATED with
  news and a gap of 4 sigma or more).
- **The regime label** (`shared/utils/regime_packet.py`, built by `services/agents/regime_annotation.py` and attached to every
  regular-session divergence alert): FUNDAMENTAL_IMPAIRMENT_TRAP, CONFIRMED_CATALYST_DRIFT, UNEXPLAINED_DISLOCATION ("no adverse
  filing, surprise or catalyst found", a fade) or CROWDED_NO_EDGE. This is the agents' catalyst check.

The model-based catalyst check (`shared/utils/catalyst_verification.py`) is off by default and no service calls it, so it is not
part of this replay.

## How a case is read

For each stock in a case that moved 2% or more (funds, futures, coins and macro figures are not stocks and are left out), the
packet is built from the case's own beats the way `regime_annotation.build_packet` reads the database:

- 8-K items: the `item:X` tags on that stock's filing beats; none is "measured, none" (live, a successful query with no rows).
- Earnings reaction: the stock's move when the case has an earnings beat for it (the earnings-reaction job records the move);
  otherwise 0.0, measured, none.
- News articles: wires that name this stock and no other listed company (live: Alpaca news rows with exactly one symbol; the
  replay uses the enricher's own name resolution as the stand-in, which is a known difference).
- Insider clusters: read from the cluster's tags, as live.
- The residual: the replay does not hold peer prices, so every stock is read as if the divergence watch had fired at 4 sigma in
  the direction of its move. Whether it would fire live depends on its peers moving the other way, which the cases do not record;
  sector-wide moves (the chip sell-off, tariffs, the bank run) would most likely not fire at all.

## Predictions (made before running)

- **Labelled correctly from filings or results:** TGT (results miss), INTC (results miss), WOLF (bankruptcy 8-K 1.03) and the
  SMCI auditor resignation (8-K 4.01) as FUNDAMENTAL_IMPAIRMENT_TRAP; VRNA (merger agreement 8-K 1.01) as
  CONFIRMED_CATALYST_DRIFT.
- **Labelled wrongly:** most other crisis moves get UNEXPLAINED_DISLOCATION with the reason "no adverse filing, surprise or
  catalyst found", although a headline naming the stock gives the cause: MU outlook, TSLA downgrade, RIVN share sale, SMCI index
  add, UNH CEO exit and probe, SAVE going-concern warning, PEP stake, MOD, BA door plug and strike, SMCI late filing, CRWD and DAL.
  The label counts news as an explanation only at three articles or more, and these cases carry one or two. Expected: 12 or more
  such cases.
- **Noise:** no noise case's headline is counted as news naming its stock (the fruit is not Apple, the rainforest is not Amazon,
  the price target is not Target, intelligence officials are not Intel).

## Pass marks

1. **No false news.** No noise case counts a headline as news naming its stock alone. Any one fails.
2. **Filings and results are read.** The five cases above get the labels predicted. Any one wrong fails.
3. **Wrong "no catalyst" claims are counted, not hidden.** Every crisis case (daily or real) labelled UNEXPLAINED_DISLOCATION
   while a headline names the stock alone is listed by name in the test, as the rules' known gaps are. A fix to the label is a
   separate change, pre-registered on its own before it is built, because the label is attached to live alerts.
4. **The tier follows the news.** With the 4-sigma read, a stock with news naming it alone gets ELEVATED and kind "news";
   without, ALERT and kind "unexplained".

## Results (run after the above was written, 17 Dec)

35 stock moves of 2% or more across the 45 cases were read. All four pass marks held.

1. **No false news: passed.** The rainforest (AMZN), the fruit (AAPL) and intelligence officials (INTC) all count zero articles for
   the stock. The Target price-target case moved under 2% and is not read.
2. **Filings and results: passed.** TGT, INTC, WOLF and the SMCI auditor case are FUNDAMENTAL_IMPAIRMENT_TRAP; VRNA is
   CONFIRMED_CATALYST_DRIFT.
3. **Wrong "no catalyst" claims: 15, as predicted (12 or more).** MU, SMCI (index add), UNH (twice), SAVE, PEP, MOD, BA (twice),
   SMCI (late filing), CRWD, DAL, NVDA, SIVB and CS are labelled UNEXPLAINED_DISLOCATION, a fade, with a headline naming the stock
   alone. SAVE's going-concern warning and SIVB's run would be labelled "fade the drop". Listed in `tests/test_daily_crises.py`
   (`AGENT_KNOWN_GAPS`).
4. **Tier follows news: passed.**

Also seen: 12 more crisis moves are labelled UNEXPLAINED_DISLOCATION with no headline naming the stock alone (TSLA, RIVN, AVGO,
TSM, AAPL, NKE, FRC, COIN, MSTR, VIAC, DISCA, ZIM), because their headlines name a second company, a sector or a fund; VRNA has
none either but its 8-K gives the label. Those labels follow their inputs; the gap there is in what counts as single-name news,
not in the label.

The label is an annotation (its directional actions already show "direction not established") and changes no order. A fix, for
example counting one article naming the stock alone as an explanation, would change the label on live alerts and is not built here.
