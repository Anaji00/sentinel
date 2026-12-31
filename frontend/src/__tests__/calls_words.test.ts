import { describe, expect, it } from 'vitest';
import { confidenceWords, votesWords } from '../components/CallsWorkspace';

describe('calls page words', () => {
  it('says the weighted points out loud, with direction from the sign', () => {
    // Updated deliberately (Wave 2): `net` and `votes` are tier-weighted points
    // (proven=3, supported=2, published=1), not raw signal counts.
    expect(votesWords(-7, 7)).toBe('7 of 7 weighted points lean down');
    expect(votesWords(4, 9)).toBe('4 of 9 weighted points lean up');
    expect(votesWords(1, 1)).toBe('1 of 1 weighted point leans up');
  });

  it('puts confidence in plain words and says nothing for none', () => {
    expect(confidenceWords('higher')).toBe('strong evidence');
    expect(confidenceWords('moderate')).toBe('some evidence');
    expect(confidenceWords('low')).toBe('weak evidence');
    expect(confidenceWords('none')).toBe('');
    expect(confidenceWords(undefined)).toBe('');
  });
});
