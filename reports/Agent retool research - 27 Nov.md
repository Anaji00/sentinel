# Agent retool: Reader, Checker, B1 risk reviewer (27 November 2026)

Quant-research session, at the coordinating session's request. Research only: no change to `services/` or `shared/`, no deploy, no model call, no commit. One new read-only script, `scripts/research_quant_warning_rates.py` (filing counts; reads no prices or returns). Nothing here is owner approval for a live change.

**How to read the evidence marks.** **[summary]** means I saw only a web-search summary, not the paper. **[memory]** means background knowledge I did not re-check today. **[ours]** means measured in this repository. No external paper below was read in full for this report.

## Answer first

1. **Make the Checker mostly rules, and use a second model only for what rules cannot decide.** Quote presence, company identity and number matching are exact tests that need no model.
2. **I found no evidence that debate or "try to refute this" prompting beats cheaper methods.** Test that prompt against blind re-extraction before adopting it.
3. **Never treat two models agreeing as proof.** Their errors are correlated. Measure with planted errors, free SEC labels and a small random hand sample.
4. **For the risk reviewer, start with a narrow hard-warning flag, record-only.** Our own liquid-name evidence supports dilution and delisting. It does not support auditor change or impairment. The pooled forward test could be judged in about nine months on the whole model universe, and in years on the book alone.

## 1. Verification and extraction techniques

| Technique | Measured evidence | Verdict for us |
|---|---|---|
| **Quote-constrained extraction** (quote first, code checks the quote is in the text) | Already used in `filing_extract.py`, `activist_13d.py`, `comment_letters.py` and `customer_links.py` **[ours]**. I found no benchmark scoring quote attribution on filings **[summary]**. | **Keep as the base.** It proves the sentence exists, not that it means what the model says. |
| **Rule check that the quote supports the label** | 30 Oct: a second model agreed with only 55% of guidance readings (kappa 0.39). Misses called a plain outlook or a past result "raised". `direction_supported()` was added **[ours]**. | **Keep and extend** to each fact type. The most direct evidence we hold. Its effect since has not been re-measured that I saw. |
| **Small entailment (NLI) checkers** | On [FaithBench](https://aclanthology.org/2025.naacl-short.38.pdf) most detectors are near 50% balanced accuracy (best reported 62%). [Another paper](https://aclanthology.org/2025.emnlp-industry.54.pdf) reports higher figures under a different protocol. [LettuceDetect](https://arxiv.org/pdf/2502.17125) claims a 396M model beating GPT-4 Turbo in domain; a [2026 benchmark](https://arxiv.org/html/2610.27370) shows it much weaker out of domain **[summary]**. | **Not yet.** Scores swing with the dataset. None was measured on filings. It would add a model download and CPU load. Add only if it wins our planted test. |
| **Large model as judge** | Best on some benchmarks, still under 70% balanced accuracy on adversarial FaithBench **[summary]**. | Useful second reader, not an arbiter. |
| **Self-correction** ("check your own answer") | [Huang et al.](https://arxiv.org/abs/2310.01798): without outside feedback, revision often makes answers worse (2023 models) **[summary]**. | **Do not use.** |
| **Multi-agent debate / adversarial verification** | The same paper: majority vote beats debate at equal call count. A [2026 paper](https://arxiv.org/pdf/2605.01566) reports a small debate gain (about 1.3 points on a general-knowledge benchmark) under a different compute match **[summary]**. Neither tests fact checking of filings. | **Not supported.** No multi-turn debate. A one-pass refute prompt is untested; A/B it. |
| **Self-consistency sampling** | [SelfCheckGPT](https://arxiv.org/pdf/2303.08896) detects some hallucinations; later results range from weak to fair **[summary]**. A consistent error looks reliable **[memory]**. | **Skip.** It multiplies calls on our scarcest resource and misses systematic misreadings like ours on guidance. |
| **Panels of several models** | [Nine judges gave about two effective votes](https://arxiv.org/html/2605.29800v1); [agreement overstates evidence](https://arxiv.org/pdf/2609.22512) **[summary]**. | One second model of a **different family**, at most. |
| **Cheap model vs large** | XBRL work: models [find numbers well and map them to accounting concepts badly](https://arxiv.org/html/2505.20650v5) **[summary]**. No 8-K small-model benchmark found. | Cheap hosted model reads short passages; ask for the number as written, and do unit conversion and concept mapping in code. Decide model size on our own labels. |
| **Embedding novelty / staleness** | [Tetlock 2011](https://ideas.repec.org/a/oup/rfinst/v24y2011i5p1481-1512.html): staleness is similarity to the firm's previous ten stories; stale news moves price less and then reverses, more where individuals trade **[summary]**. No large-firm result found. | **Worth recording** as a fact attribute. First rules (same company, item, amount, period), then similarity. Not a trade signal on this evidence. |
| **Forced JSON output** | Strict output formats can hurt reasoning while helping simple classification **[memory]**. | Keep the current order: quote field first, label second. |

### Proposed Checker, in order (stop at the first failure)

| Step | Test | Model calls |
|---|---|---|
| 1 | Quote is in the source, whitespace-insensitive, minimum length | 0 |
| 2 | Company: the filing's CIK matches the ticker; for headlines, the primary-entity rules | 0 |
| 3 | Every number in the typed fact appears in the quote, with scale words parsed in code | 0 |
| 4 | Direction or event words support the label (extend `direction_supported`) | 0 |
| 5 | New or repeat: same company, fact type, amount and period in the last 90 days; then similarity to the previous ten items | 0 (embedding only) |
| 6 | **Blind re-extraction** by a different model family: it sees the passage and the schema, not the first answer; code compares fields. Disagreement marks the fact "disputed", it does not pick a winner | at most 1, only for facts that pass 1-5, are in a B1 or model-universe name and carry a warning type |

Facts taken from an SEC item code or a structured field skip the Reader entirely. Failures are counted with `dropped(...)`, per CLAUDE.md.

## 2. Measuring Reader and Checker without much hand labelling

**A. Planted errors (Checker recall).** Take facts that were verified correct and corrupt one field. Classes, each reported separately: fabricated quote; number changed; scale changed (thousand/million); wrong company with a similar name; direction or negation flipped; wrong period; past result presented as guidance; analyst view presented as company statement; old news presented as new.
- Keep the same number of **untouched** facts and report the false-rejection rate on them. Recall alone is meaningless: a checker that rejects everything scores 100%.
- Pitfalls: a plant can leave a formatting clue (one study's recall [fell from 100% to 79%](https://arxiv.org/pdf/2605.29586) when a rounding clue was removed), may not actually make the fact false, and [real errors are subtler than synthetic ones](https://arxiv.org/pdf/2511.19671) **[summary]**. So planted recall is an upper bound.
- **Registered bar:** 100 plants a class and 300 clean facts. Pass a class at 95 or more caught (95% lower bound about 89%). False rejection on clean facts at most 5%. Steps 1-3 should catch 100% of fabricated quotes and changed numbers; anything less is a bug.
- Run the A/B here: step 6 blind re-extraction against a "try to refute" prompt, same plants, same model, same call count. Keep whichever catches more at equal false rejection.

**B. SEC weak labels (Reader accuracy, free).**
| Label source | Tests | Limits |
|---|---|---|
| 8-K item codes | Event type (delisting, unregistered sale, non-reliance, auditor change) | The filer's choice of item; says nothing about size or tone |
| Filing CIK | Company identity | Filings only, not headlines |
| XBRL company facts | Revenue and earnings figures read from releases | Arrives with the 10-Q or 10-K, often after the release; adjusted (non-GAAP) figures will not match; watch units |
| Offering fee tables and prospectus cover | Offering amount and security type | **[memory]** structured coverage not checked |
| Form 4 fields | Insider direction, size, plan flag | Already structured; needs no reader |

No free structured label exists for guidance direction. That one needs hand labels.

**C. Small random hand sample (the only unbiased check).** Draw at random from all Reader output, not from disagreements. 150 facts once, then 50 a month, about an hour a month (**my estimate**). With plain counting, 150 facts give about ±5 points at 90% accuracy. [Prediction-powered inference and related corrections](https://arxiv.org/html/2511.21140v3) combine this sample with many model labels to correct the model judge's bias **[summary]**. Zero errors in 100 only shows the error rate is below about 3%.
- **Registered Reader bar:** per fact type, at least 95% of hand-checked facts correct on company, type, direction and number. A type below 90% does not reach the risk reviewer.

**D. Second-model agreement:** use it to *find* items to hand-check, never to report accuracy. Our 55% agreement shows low agreement is informative; high agreement is not proof, because errors are shared.

Freeze model, prompt and code version on every stored fact, and keep one model per graded series.

## 3. B1 risk reviewer

### What predicts underperformance in names of $1bn and over

**Our own evidence is the most relevant** (G4, 7 Nov; liquid and borrowable names, 30 days, before borrow fees, 10 bps cost) **[ours]**:

| 8-K or event | All names | Liquid and borrowable | Verdict |
|---|---|---|---|
| Dilution | +1,061 bps | +324 (51 units, t 3.00) | **Survives** |
| Delisting notice | +805 | +449 (28 units, t 2.65) | **Survives** |
| Insider opportunistic sell | +148 | +91 (59, t 3.33) | **Survives** |
| Earnings reaction down | +213 | +85 (59, t 1.93) | Fails, narrowly |
| Impairment | +423 | +348 (27, t 1.57) | Not shown |
| Auditor change | +575 | +101 (25, t 1.02) | Not shown |

(Positive means the short direction earned.) These cells were selected from many and use today's liquidity and borrow flags, so read them as upper bounds. The 8-K veto on longs also made no difference to B1's Sharpe in T5 **[ours]**.

**Outside evidence** (none is shown for large firms specifically unless stated; all **[summary]**):

| Warning | Evidence | Age and caveat |
|---|---|---|
| Equity issuance | [Issuers underperformed matched firms](https://www.sciencedirect.com/science/article/pii/0304405X9400817K); a later review reports shortfalls for small and large firms, fading by year five | Mostly 1975-1990s samples; multi-year horizon |
| Late filing (NT 10-K/Q) | [Bartov and Konchitchki](https://faculty.haas.berkeley.edu/yaniv/files/Papers_Publications/SEC-Filings-Regulatory-Deadlines-Capital-Market-Consequences_Bartov-Konchitchki_AH.pdf): about -2% to -3% at filing, with continued drift; first-time filers | Older sample; skews small |
| Non-reliance (4.02) | [Announcement reaction -2.6% to -5.4%](https://papers.ssrn.com/sol3/papers.cfm?abstract_id=5118253) (preprint) | Announcement only; **no credible drift estimate found** |
| Auditor change | Negative around resignations and filings with disclosed problems; [none for others](https://core.ac.uk/download/211326746.pdf) | Mostly announcement windows, 1990s |
| Large changes in annual-report language | [Lazy Prices](https://www.nber.org/papers/w25084), 1995-2014 | Gross of costs; the model already has a filing-text-change feature |
| Guidance cut, CFO departure | **Nothing found** in my searches | Unsupported either way |

### How often each occurs **[ours]**

Distinct ticker-weeks over the stored year; model universe of 998 scored names, and today's B1 names (89 long, 95 short) looked back over the same year, which is not the book as it was held.

| Fact | Universe | Today's book names | Note |
|---|---|---|---|
| 8-K 3.02 unregistered sale | 209 | 72 | Includes small issuances; needs a size threshold |
| 424B5 takedown (since 2 Sep only) | 75 | 18 | **Includes debt.** Telling equity from debt is a real Reader job |
| Guidance lowered, model-read (since 28 Oct only) | 9 | 3 | Too short to annualise safely |
| 8-K 4.01 auditor change | 21 | 7 | |
| 8-K 2.06 impairment | 14 | 1 | |
| 8-K 3.01 delisting | 13 | 1 | Rare in large names |
| 8-K 4.02 non-reliance | 3 | 3 | Too rare to test |
| NT late filing | 0 | 0 | **No such tag in the archive;** probably not collected. Not verified |
| 8-K 5.02 officer change | 1,991 | 353 | **760 of 998 names:** useless as a warning unless the Reader isolates CFO resignation |

### Warning set (record-only)

- **Hard warning (the tested flag):** (a) common-equity dilution: a 424B5 or 3.02 read as equity, convertible or at-the-market, at least **1% of market value**; (b) delisting notice 3.01; (c) non-reliance 4.02; (d) a company guidance cut that passes the Checker; (e) NT late filing, once collected.
- **Shown, not tested:** auditor change, impairment, CFO resignation, large negative earnings reaction.
- **Left out:** news tone, all other 5.02 events, narrative "risk" opinions.

The reviewer states the fact, quote, date and source. It gives no score, no direction call and no trade advice. It changes no order, weight or veto.

### Pre-registered forward test RW1

- **Start:** warnings first stored from the day the Reader and Checker pass the section 2 bars. Nothing earlier counts. No return has been read for this rule.
- **Unit:** one per flagged name per 21 sessions (the first warning; later ones in the window are ignored).
- **Primary population:** the whole model universe on that date (point-in-time scores, market value at least $1bn).
- **Outcome:** beta-adjusted return against SPY from the first open after the warning was **stored** (not filed), over 21 sessions, **minus** the average for unflagged names the same day in the **same model score decile**. Matching on decile matters: dilutive and troubled firms are often already ranked low, and the test must show the warning adds to the model.
- **Bar:** mean difference at or below **-150 bps**, with **t at most -2.0** clustered by entry week, and negative in both halves.
- **Sample:** **250 units**. If the 21-session idiosyncratic standard deviation is 14% (**assumed, not measured**), 80% power at t 2 needs about 180 independent units for a true -300 bps, and 250 allows for clustering. For a true -150 bps it needs about 700, so a real but small effect can fail.
- **Date:** at roughly 400 qualifying units a year (**a rough estimate**: the equity share of 424B5 and the guidance-cut rate are unknown), 250 arrive in about eight months. Add one month to resolve. With a start in January 2027, judge about **September to October 2027**. If fewer than 250 by 31 December 2027, report "not judgeable".
- **Checkpoint:** at 100 units, report only counts, Reader accuracy and warning mix, **no returns**.
- **Secondary, can never pass the test:** each warning type alone; B1 longs and B1 shorts separately; 5 and 63 sessions. Book-only will reach perhaps 60 to 120 units a year (rough), so it needs two years or more.
- **Pass means:** the owner may consider using the flag in a veto or size rule, which needs a new registered book simulation and explicit approval. **Fail means:** the reviewer stays informational.
- Count RW1 as one new registered trial.

### Model calls

| Role | Trigger | Dedupe and cap | Consumer |
|---|---|---|---|
| Reader | New 8-K, 424B5 or exhibit for a model-universe name whose type a rule cannot settle | One per accession and fact type; proposed cap 100 a day | Checker |
| Checker step 6 | A fact with a warning type that passed steps 1-5 | One per fact; proposed cap 40 a day | Risk reviewer and the fact store |
| Risk reviewer | Nightly join of checked facts with the book and universe | **No model call** | Dashboard, RW1 |

Expected load is likely well under the caps outside earnings season (**not measured**). Use hosted free tiers; do not use local qwen. When a quota or timeout is hit, record the fact as unchecked; do not retry on another model.

## Suggested order

1. Checker steps 1-5 as pure code with tests.
2. Planted-error harness and the 150-fact hand sample.
3. Equity-versus-debt reading of 424B5, and check whether NT forms can be collected.
4. Record warnings; start RW1 when the bars pass.

## Not done and not verified

- No external paper was read in full. Treat their numbers as pointers.
- Several searches returned nothing: guidance-cut drift, CFO departures, constrained decoding, large-firm novelty effects, post-announcement drift after 4.02.
- I did not run the planted test, label any fact, or measure the current Reader's accuracy.
- Counts are by ticker-week from the stored archive; I did not check its completeness, or that history and live sources use the same ticker mapping.
- RW1's standard deviation and arrival rate are assumptions. Measure both without reading outcomes before the start date, and amend the sample size only before any return is read.
