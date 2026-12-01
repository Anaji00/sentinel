import { describe, expect, it } from 'vitest';
import { recordWords, signedPct, voterName } from '../lib/aiBook';

describe('AI book wording', () => {
  it('shows a missing figure as missing, never as zero', () => {
    expect(signedPct(null)).toBe('n/a');
    expect(signedPct(undefined)).toBe('n/a');
    expect(signedPct(0)).toBe('0.0%');
    expect(signedPct(-0.0873)).toBe('-8.7%');
    expect(signedPct(0.012)).toBe('+1.2%');
  });

  it('does not judge before the set number of recorded days', () => {
    expect(recordWords(0, 126)).toContain('No full day recorded yet');
    expect(recordWords(125, 126)).toContain('Too early to judge');
    expect(recordWords(126, 126)).toContain('is due');
  });

  it('writes an agent id as words', () => {
    expect(voterName('quant_trading_engine')).toBe('quant trading engine');
  });
});
