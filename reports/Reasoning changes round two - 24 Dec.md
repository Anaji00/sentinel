# Reasoning layer, second round (24 Dec 2026)

## On after deploy
| Change | Why |
|---|---|
| Groq's cached prompt text no longer counts against our own quota estimate | Groq does not count it, so the estimate refused calls that had room |
| A call queues for the local model only when every hosted step has refused | Hosted calls waited behind local ones they did not need |
| Number check reads signs ("fell 5%" against +5%) | A figure with the wrong direction passed. The evidence trail restarts as version 2 |
| Confidence calibration reads its scored list once a pass, and prunes it | One Redis call a row, on a list that only grew |
| A prompt written for the local model is built to its size | A hosted-size prompt was cut from the wrong end when the call fell back |
| Alerts whose scenario was lost to the quota are counted | They disappeared silently (`reasoning.scenario_lost_to_quota`) |
| Services that use the database wait for its migrations at start | They could start on old tables |
| Predictions on oil, other futures, yields, the dollar, VIX and coins are settled | Record only, see "Scenario probabilities pre-registration - 24 Dec.md" |

## Off until Alessio decides
| Switch | What it changes |
|---|---|
| `SCENARIO_QUOTA_RANK` | Which alerts get a scenario when the quota is short: the strongest first, with a retry. |
| `SCENARIO_CITE_EVIDENCE` | Prompt: the writer names the evidence behind each statement. Restarts the two prompt trials |
| `SCENARIO_MATCH_RECORD` | Prompt: the outcome of similar past alerts. Restarts the two prompt trials |
| `SCENARIO_UNITS_GATE` | A scenario with an unsupported figure is held to 30 confidence |
| `ADVISORY_PAYOFF_LATER_DATA` | Position sizing: a backtest payoff ratio above 1 counts only if it held on later data |
| `SCENARIO_HEADLINE_SETTLE_DAILY_CAP` | Up to this many hosted calls a day to look expired predictions up in headlines. Record only |
