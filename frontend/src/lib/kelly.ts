/**
 * The worked Half-Kelly example on How It Works. The same arithmetic as `shared/utils/quant_calc.kelly_criterion`
 * (f = p − q/b, halved) with the 5% cap on one idea (the automatic paper trader caps a name at 3%); an edge of zero or less is
 * sized at zero.
 */

export const POSITION_CAP = 0.05;

export interface KellyWorked {
  /** Full Kelly, which can be negative. */
  full: number;
  half: number;
  /** What would actually be put in: half Kelly, never below 0 or above the cap. */
  sized: number;
  capped: boolean;
  /** The chance of winning needed to break even at this payoff. */
  breakEven: number;
}

export function halfKelly(p: number, b: number): KellyWorked {
  const win = Math.min(1, Math.max(0, p));
  const ratio = Math.max(0.01, b);
  const full = win - (1 - win) / ratio;
  const half = full * 0.5;
  const sized = Math.max(0, Math.min(POSITION_CAP, half));
  // With a tolerance: a half exactly at the cap comes out a hair above it in floating point, and it was not cut.
  return { full, half, sized, capped: half > POSITION_CAP + 1e-9, breakEven: 1 / (1 + ratio) };
}

const pct = (v: number) => `${(v * 100).toFixed(1)}%`;

export function kellySentence(p: number, b: number): string {
  const k = halfKelly(p, b);
  const lead = `If an idea wins ${Math.round(p * 100)}% of the time and a win pays ${b.toFixed(1)} times what a loss costs`;
  if (k.sized === 0) return `${lead}, nothing goes in: it needs to win more than ${pct(k.breakEven)} of the time just to break even.`;
  if (k.capped) return `${lead}, half of the formula says ${pct(k.half)}, but no single position may pass ${pct(POSITION_CAP)}, so ${pct(POSITION_CAP)} goes in.`;
  return `${lead}, ${pct(k.sized)} of the account goes in. The full formula would say ${pct(k.full)}; only half is used because the odds are never known exactly.`;
}
