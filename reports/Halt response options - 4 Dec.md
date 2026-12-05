# When a trading stop fires: your options (4 December 2026)

For the owner to choose. **Nothing here is built or changed.** Paper account only.

## What a stop does today

- Stops in force since 1 December: a one-day loss over 6%, a fall of over 20% from the recorded peak, or trailing the benchmark by over 10% across 21 sessions. There are also stops for a day when over 25% of orders fail and for realised trading cost.
- A tripped stop writes a halt that only a person clears. While halted the trader **sends no orders and cancels or changes nothing at the broker**. It sells nothing.
- The consequence: the account keeps holding the 100% buy / 40% short book. Vetoes (for example on a delisting filing) are not carried out, and the monthly rebuild does not happen.
- In the replay (2018 to November 2026) the three loss stops at these limits fired about 9.4 times per 10 years. That replay checks once a day at the close.

## Your choices

Pick one default now, so it is not decided during a loss. Whatever you pick, look within one session of the halt.

| Choice | What happens | For | Against |
|---|---|---|---|
| **A. Review, then clear and carry on** | You check for a data or execution fault. If there is none, you clear the halt and the book trades again | Keeps the tested strategy; the stop acts as a review trigger | After a real loss you keep the same risk |
| **B. Review, go back to 50/50, then clear** | You remove the two size settings, restart the trader outside weekdays 14:00-21:15 UTC, then clear | Lowers market exposure after a loss; 50/50 had a smaller largest fall in the replay (-21% against -29%) | Sells after a drop; gives up the rebound if one follows; it is a sizing change |
| **C. Stay halted until the next monthly rebuild, then decide** | No orders until you decide | No decision under pressure | The old book runs unmanaged for up to a month, including past risk vetoes, and the rebuild itself waits for the halt to clear |

**My recommendation: A as the default, B only if the fall from the peak stop is the one that fired.** A one-day or trailing stop is often a market move; a 20% fall is large enough to re-decide how much risk you want. I advise against adding automatic selling: the drawdown rule that did this missed its bar on five model fits and cost Sharpe on every one.

## Before clearing, check

1. Did a price, position or account-value reading go wrong? Look at the run record and the order log for that day.
2. Was the laptop off or asleep? A gap is not a trading fault, but stale scores can follow it.
3. Is the loss mostly market? Compare with the benchmarks on the yardstick, including the expected-beta one once it is deployed.
4. After a **drawdown** halt, clearing alone is not enough: the peak is the whole record, so it fires again at the next run. Set `AUTO_TRADE_DRAWDOWN_SINCE` to the date you reviewed, and restart the trader.
5. After a **trailing** halt, it can fire again at the next run while the 21-session gap is still over the limit.

## What I have not checked

I read the halt, drawdown-date and open-order handling in `auto_trader.py`, not every path of the realised-cost stop. The exact command to clear the halt key is best taken from the runbook or the trader's log line, which names the key.
