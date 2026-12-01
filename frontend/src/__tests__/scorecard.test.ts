import { describe, expect, it } from 'vitest';
import { liftWords, STANDING_WORDS, yardstickNote } from '../lib/scorecard';

describe('rule scorecard and yardstick wording', () => {
  it('shows a missing grade as missing', () => {
    expect(liftWords(null)).toBe('n/a');
    expect(liftWords({ n: 3, lift: null, verdict: null })).toBe('n/a');
    expect(liftWords({ n: 233, lift: 1.591, verdict: 'beats a headline' })).toBe('1.59x (233)');
  });

  it('never words a grade as profit', () => {
    for (const words of Object.values(STANDING_WORDS)) expect(words.toLowerCase()).not.toMatch(/profit|makes money|wins|works/);
  });

  it('says plainly when there are too few days to read', () => {
    expect(yardstickNote({ sessions: 0, readable_after: 63 })).toContain('No day at the new sizes');
    expect(yardstickNote({ sessions: 5, readable_after: 63 })).toContain('Far too few');
    expect(yardstickNote({ sessions: 63, readable_after: 63 })).toBe('63 days recorded.');
  });
});
