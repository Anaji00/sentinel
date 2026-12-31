/**
 * Plain-English meanings for the few technical terms the app cannot avoid. Each says what the number is
 * and how to read it, in a sentence or two, with no further jargon.
 */

export const GLOSSARY: Record<string, string> = {
  sharpe: 'Return for each unit of risk taken. Higher is better; below about 0.5 is weak, and a high number over a short stretch can be luck.',
  'deflated sharpe': 'The Sharpe ratio corrected for how many models were tried. Read it as the chance the result is real, not luck. The bar here is 0.95.',
  ic: 'How well the model’s ranking of stocks matched what they then did. 0 is no better than chance; higher is better.',
  't-statistic': 'How many times bigger a result is than its own noise. Above about 2 is unlikely to be luck.',
  sigma: 'How many typical day-to-day swings a reading sits from its own average. Above 2 is unusual; above 4 is rare.',
  'tracking error': 'How much the portfolio’s daily results differ from the S&P 500. A small number means it moves almost like the index.',
  'information ratio': 'Gain over the S&P 500 for each unit of difference from it. Above 0.5 is good.',
  turnover: 'How much of the portfolio is replaced each time it rebalances. High turnover means more trading costs.',
  beta: 'How much a stock or portfolio moves when the market moves. 1 moves with the market; 0.5 moves half as much.',
  correlation: 'How closely two stocks\u2019 daily moves track each other. 1 means they move in lockstep, 0 means unrelated, and below 0 means they tend to move opposite ways.',
  drawdown: 'The biggest fall from a high point before it recovered.',
  // Stats & evaluation
  alpha: 'Return left over after accounting for how the overall market moved. Above zero means outperforming; short streaks are often luck.',
  'p-value': 'The chance a result this strong would appear by luck alone. Below 0.05 is conventional; lower means stronger evidence.',
  'q-value': 'A p-value adjusted for testing many ideas at once. Below 0.05 means few false alarms are expected among the winners.',
  'z-score': 'How many typical swings a reading sits above or below its usual level. Past 2 is unusual; past 3 is rare.',
  'hit rate': 'The share of calls that moved in the right direction. Above 50% helps, though the size of wins versus losses matters just as much.',
  'basis point': 'One hundredth of a percentage point (0.01%). One hundred basis points equals 1%.',
  percentile: 'Where a reading ranks from 0 to 100 against its peers or history. 90 means higher than 90% of the comparison group.',
  quintile: 'One fifth of a ranked list of stocks. Top quintile holds the highest-scoring 20%; bottom holds the lowest 20%.',
  sortino: 'Return for each unit of downside risk only, ignoring upward swings. Higher is better; useful when gains are uneven.',
  // Options & microstructure
  'put/call ratio': 'Put option trades divided by call option trades. High values show more caution or hedging; compare to the stock’s own norm.',
  'implied volatility': 'How big a yearly price swing options prices expect. High means traders expect turbulence or a big event ahead.',
  'iv skew': 'Extra cost of downside puts over upside calls. Higher skew means traders are paying more for crash protection.',
  'short interest': 'Shares borrowed and sold by traders betting on a drop. High levels show skepticism, and also risk of a sharp rebound.',
  'days to cover': 'Shorted shares divided by average daily trading volume. Estimates how many days it would take short sellers to buy back.',
  'dark pool': 'A private trading venue where large institutions buy and sell without showing orders upfront. Big prints hint at institutional interest.',
  vwap: 'Average price of a stock weighted by the number of shares traded at each level. Institutions use it to judge trade execution.',
  'open interest': 'Total option or futures contracts still open and unsettled. Rising open interest means new money is entering the market.',
  ofi: 'Order flow imbalance: net buying minus selling pressure in the order book. Strongly positive values mean buyers are lifting offers.',
  "kyle's lambda": 'Price impact per unit of order flow. A higher lambda means the order book is thin and large trades move the price sharply.',
  'funding rate': 'Periodic fee paid between perpetual futures longs and shorts to keep the contract near spot. High positive fees signal crowded longs.',
  gamma: 'How fast an option’s price sensitivity changes as the stock moves. High dealer gamma can pin or swing prices near expiry.',
  // Fundamentals & accounting
  'p/e': 'Share price divided by yearly earnings per share. High means investors expect faster growth or pay up for quality.',
  'ev/ebitda': 'Total company value (including debt) divided by operating cash profit before taxes and write-downs. Useful for comparing indebted peers.',
  'ev/sales': 'Total company value divided by yearly revenue. Helpful for valuing fast-growing firms that do not yet show steady profit.',
  'free cash flow': 'Cash a business keeps after paying its bills and maintaining equipment. Harder to dress up than accounting profit.',
  'fcf yield': 'Free cash flow divided by company value or market cap, as a percentage. Higher means more real cash per dollar invested.',
  'shareholder yield': 'Cash returned to owners each year through dividends plus share buybacks (minus new shares issued), as a percentage.',
  roic: 'Operating profit earned for each dollar of debt and equity invested in the business. Above 10% usually signals a durable edge.',
  'gross margin': 'Share of revenue left after direct production costs. Rising margins suggest pricing power or lower input costs.',
  dilution: 'When a company issues new shares, shrinking each existing owner’s slice of future profits.',
  // Filings & agencies
  '8-k': 'An unscheduled SEC filing announcing major news such as deals, leadership exits, debt changes, or earnings updates.',
  '10-k': 'A public company’s audited annual report filed with the SEC, covering results, cash flow, debt, and risk factors.',
  '10-q': 'An unaudited quarterly SEC report giving a mid-year update on sales, profits, cash, and balance-sheet health.',
  'form 4': 'An SEC report insiders must file within two business days when buying or selling their own company’s stock.',
  '13f': 'A quarterly SEC filing listing large funds’ US stock holdings. Useful for spotting crowding, though reported with a 45-day lag.',
  'schedule 13d': 'An SEC filing when an investor crosses 5% ownership and plans to push for changes at the company.',
  'schedule 13g': 'An SEC filing when an investor crosses 5% ownership as a passive holder without plans to influence control.',
  'def 14a': 'The annual shareholder meeting proxy filing detailing executive pay, board votes, and shareholder proposals.',
  edgar: 'The SEC’s public database holding official US company filings, insider trades, and fund holdings reports.',
  // Maritime, space & civic
  ais: 'The automatic radio beacon ships broadcast with position, speed, and destination. Gaps can mean poor coverage or intentional hiding.',
  mmsi: 'A unique nine-digit radio ID assigned to a vessel for tracking. Unlike a ship’s name, it rarely changes during a voyage.',
  imo: 'A permanent seven-digit number stamped on a ship’s hull record. It stays with the vessel even if name or flag changes.',
  'dark vessel': 'A ship whose location beacon stops transmitting in open water or a busy lane. Often innocent, sometimes used to hide voyages.',
  chokepoint: 'A narrow sea lane where a large share of global trade or energy passes, such as Hormuz, Suez, or Bab el-Mandeb.',
  ofac: 'The US Treasury office that publishes and enforces sanctions lists naming blocked people, companies, and vessels.',
  viirs: 'A satellite night-light sensor that spots lit vessels and refinery flares from orbit, even without a ship transponder.',
  'ads-b': 'Automatic radio broadcasts from aircraft sharing position, altitude, and callsign. Used to track flights and diversions.',
  'kp index': 'NOAA’s 0 to 9 scale of geomagnetic storm strength. High readings can disturb GPS, satellites, and radio links.',
  '287(g)': 'A federal agreement allowing local police or jails to perform certain immigration enforcement duties alongside ICE.',
  alpr: 'Automated license-plate reader cameras that log passing vehicles’ plates, times, and locations for police or private databases.',
  // Sentinel books & evidence
  'half-kelly': 'A position-sizing rule that bets half of the theoretical optimum to guard against overestimating the odds.',
  'shadow book': 'A hypothetical portfolio tracked alongside the main paper book to test an alternative rule without placing orders.',
  'industry neutral': 'Ranking and picking winners and losers inside each sector so the portfolio bets on stocks rather than whole industries.',
  'held-back signal': 'A signal recorded for grading without being acted on, testing whether it adds value before risking any position.',
  'clustered t': 'A noise-adjusted score counting one unit per signal family, stock, and day so repeat alerts do not inflate confidence.',
  'top-3 date share': 'How much of a signal’s total result came from just its three best days. High values mean the track record leans on outliers.',
  'early stop': 'A pre-set check that halts a failing test or agent early once enough sessions show it is not clearing the bar.',
  'data broker': 'A company that collects, buys, and resells personal location, identity, or behavioral records to advertisers or agencies.',
};

/** The definition for a term, case-insensitive, or null when there is none. */
export function defineTerm(term: string): string | null {
  return GLOSSARY[term.trim().toLowerCase()] ?? null;
}
