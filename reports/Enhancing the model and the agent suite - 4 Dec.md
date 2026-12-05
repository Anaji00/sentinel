# Enhancing the stock model and the agent suite (4 December 2026, UTC)

Agent-suite session. Research and reading only: no code, test, model call, deploy or commit. Outside sources are **web-search summaries; I opened no paper.**
Builds on today's reports from the quant session (`Quant next steps - 4 Dec.md`), the coordinating session (`Catch-up and recommendations - 4 Dec.md`) and
my own (`Agent suite research - 4 Dec.md`). Nothing here is approved.

## Where we are

- **Model:** not validated at any horizon (as of 3 Dec). Monthly: rank IC 0.033 (t 3.2), net Sharpe 0.56, deflated Sharpe 0.48 against 0.95 required. The ranking
  has information; the book built on it has not cleared its own bar.
- **Where the edge sits:** in the 22-23 October trials every variant earned on the short side and lost to the market after beta on the long side. The 1 December
  buy study agrees in part: the buys beat the average scored stock, but the average stock trailed the S&P 500. The book now runs 100% long, 40% short.
- **Already tried and rejected:** fundamentals and share issuance, insider and 8-K inputs, commodity exposure, industry and beta targets, model averaging, a
  two-sided ranker, news tone, nine alternative-data tests, the drawdown rule. Five-seed averaging helped a little (+0.07 to +0.10 Sharpe) and missed its bar.
- **Agents:** none proven; 3 of 20 sessions graded.

## Model: what I would do

| # | Do | Why | Cost | Honest odds |
|---|---|---|---|---|
| M1 | **Fix the history first.** Probe whether free sources cover delisted companies, then rerun the model with them | Later-delisted names are missing, and the edge is claimed on the short side, where they matter. SEC Form 25 gives delisting dates, not prices; free sources often lack delisted prices ([summary](https://quantrocket.com/blog/survivorship-bias)) | 1 day for the probe | Likely lowers the estimate. That is the point |
| M2 | **Hold longer, trade less.** Write the grader for the fair "combined buffer" shadow now; register, but do not yet run, a longer-hold test | Buys kept gaining at about the same daily pace to 63 sessions (t about 2, 36 cells looked at: a lead). The fair rebuild cut turnover 57% and replayed 0.561 against 0.344, but failed its bootstrap and was not blind. Work on cost-aware trading rules reports the same direction ([summary](https://collaborate.princeton.edu/en/publications/smart-trading-rule-a-modular-machine-learning-framework-for-portf/)) | 1 to 2 days | Best lead there is. Saves cost; adds no new signal |
| M3 | **One new modelling trial, after M1:** blend the weekly and monthly ranks | Both horizons have rank IC with t about 3, and I found no blend trial in the trial files I searched. Literature on horizon choice is mixed ([summary](https://journal.fsv.cuni.cz/storage/1531_attachment.pdf)) | 2 to 3 days | Modest. Counts as one more trial against the same history |

**Not worth doing now:** more input features, or language-model features from filings. I found no test of filing-reading features on filings dated after the
model's training cutoff ([nearest, ten months, chatbot picks](https://arxiv.org/pdf/2603.19944v2)), and our own news and alternative-data inputs added nothing.
The quant session advises no new return trials this month; M1, M2's grader and a written registration fit that.

## Agent suite: what I would do

The suite is most likely to help the model by telling it, with quotes, what is wrong with a company it holds. It should not try to pick stocks.

| # | Do | Why | Cost | Needs |
|---|---|---|---|---|
| S1 | Tighten the promotion bar for multi-day calls before any producer reaches 20 sessions | Overlapping windows overstate t | Small | Your yes |
| S2 | **Reader, second registration:** new filings; truth includes a hand check where reader and item code disagree; an event must be newly reported | The failed run's share-sale "false alarms" were mostly item 1.01 filings, some real sales, some old ones retold | 2 days, about 1 hour of your labelling, about 500 free-tier calls | Your yes |
| S3 | Then **warnings on the book's names** (record only): dilution, delisting notice, non-reliance, with quote and date | The only link from agents to the traded book with our own evidence behind it. Starts only for types that pass S2 | 2 days | S2 passing |
| S4 | **Scenarios that can be graded:** write each confirm and rule-out condition as a typed rule that code checks | Since 27 Nov: 65 scenarios still open, 10 confirmed, 2 denied, 6 developing. Research on automated forecasting treats clear resolution rules as required ([summary](https://arxiv.org/abs/2601.22444)). No calls added | 2 to 3 days | Registration; changes a graded series |
| S5 | Shadow analyst to one sample; use the saved quota for S2 | Three samples differ by 0.009 on average | Minutes | Your yes |
| S6 | Stock agent: start from company events, drop peer text, judge only where it differs from the free rule | It agreed with the free rule 37 times of 45 | Medium | Your yes; restarts its record |
| S7 | Two open faults: hidden characters pass the text cleaner; the admission log delays rows | Found 27 Nov, still open | Half a day | Build assignment |

## Order I recommend

1. **This week:** S1, S7, S5, and M2's grader. All small, none adds a trial.
2. **Next:** M1's coverage probe and S2's registration.
3. **In January:** S3 if S2 passes, S4, then M3 on the repaired history.
4. **29 and about 30 December:** the rule review and the trading-cost review already scheduled.

Before any of it: the coordinating session's top item stands. About 77 files were uncommitted at 03:50 UTC and the backups sit on the same disk as the code.

## Limits

One pass. Five web searches, summaries only. I did not re-run any replay, reread the full code review, or read the frontier report's evidence sections. "No blend
trial found" is a text search of the trial files, not proof none was run.
