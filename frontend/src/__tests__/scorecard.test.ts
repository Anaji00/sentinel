import { describe, expect, it } from 'vitest';
import { liftWords, STANDING_WORDS, TRIAL_WORDS, trialEvidence, yardstickNote, type Trial } from '../lib/scorecard';

describe('rule scorecard and yardstick wording', () => {
  it('shows a missing grade as missing', () => {
    expect(liftWords(null)).toBe('n/a');
    expect(liftWords({ n: 3, lift: null, verdict: null })).toBe('n/a');
    expect(liftWords({ n: 233, lift: 1.591, verdict: 'beats a headline' })).toBe('1.59x (233)');
  });

  it('never words a grade as profit', () => {
    for (const words of [...Object.values(STANDING_WORDS), ...Object.values(TRIAL_WORDS)]) expect(words.toLowerCase()).not.toMatch(/profit|makes money|wins|works/);
  });

  it('says how far a trial is through its evidence, and never shows a result early', () => {
    const base = { alerts: 3, sampled: 12, checked: 9, right: 8, wrong: 1, sample: 20, reading: null } as unknown as Trial;
    expect(trialEvidence({ ...base, kind: 'link' })).toBe('12 of 20 alerts, 9 checked, 8 right');
    expect(trialEvidence({ ...base, kind: 'alarm' })).toBe('3 alert(s), 9 checked, 1 false');
    expect(trialEvidence({ ...base, kind: 'price' })).toBe('Not read yet');
    expect(trialEvidence({ ...base, kind: 'price', reading: { alerts: 31, days: 6 } })).toBe('31 of 50 graded alerts, 6 of 10 days');
    expect(trialEvidence({ ...base, kind: 'timing', reading: { days: 4, one_sided: 7 } })).toBe('4 of 10 nights, 7 of 20 matches on one side');
  });

  it('says plainly when there are too few days to read', () => {
    expect(yardstickNote({ sessions: 0, readable_after: 63 })).toContain('No day at the new sizes');
    expect(yardstickNote({ sessions: 5, readable_after: 63 })).toContain('Far too few');
    expect(yardstickNote({ sessions: 63, readable_after: 63 })).toBe('63 days recorded.');
  });
});
