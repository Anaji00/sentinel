/**
 * Canonical plain-English names for Sentinel's distinct books and risk panels.
 *
 * NOTE: Never use this module to rename Admiralty reliability/credibility codes
 * (`B1`, `B2`, `A1`, etc.) — those are OSINT grading codes, not trading books.
 */

export const BOOK_NAMES = {
  /** Alpaca paper auto-trader driven by the nightly cross-sectional factor model. */
  modelPortfolio: 'Model portfolio',
  /** Alpaca paper trading account where the automated book executes. */
  practiceAccount: 'Practice account (Alpaca paper)',
  /** In-memory manual order simulator inside the API gateway (resets on restart). */
  manualSimulator: 'Manual order simulator',
  /** Risk analytics scoped to a single ticker rather than a multi-stock book. */
  singleStockRisk: 'Single-stock risk',
  /** Canonical benchmark label. */
  benchmarkSpy: 'S&P 500 (SPY)',
} as const;

/** Label a risk panel accurately based on whether it describes a single stock or the full book. */
export function riskPanelTitle(subjectTicker?: string | null): string {
  const sym = (subjectTicker ?? '').trim().toUpperCase();
  return sym ? `${BOOK_NAMES.singleStockRisk} (${sym})` : BOOK_NAMES.modelPortfolio;
}
