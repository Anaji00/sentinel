import { describe, expect, it } from 'vitest';
import { cleanSummary, plainForm } from '../lib/plainFiling';

describe('plainForm', () => {
  it('names the common forms', () => {
    expect(plainForm('SCHEDULE 13G')).toBe('Large stake, passive');
    expect(plainForm('SCHEDULE 13D/A')).toBe('Large stake, with plans (update)');
    expect(plainForm('8-K')).toBe('Company news');
    expect(plainForm('4')).toBe('Insider trade');
    expect(plainForm('424B2')).toBe('Share sale paperwork');
  });
  it('keeps a code it does not know, and handles none', () => {
    expect(plainForm('XYZ-9')).toBe('XYZ-9');
    expect(plainForm('')).toBe('Filing');
    expect(plainForm(null)).toBe('Filing');
  });
});

describe('cleanSummary', () => {
  it('drops the boilerplate lead and keeps what happened', () => {
    expect(cleanSummary('Material 8-K Event for MOBX: 3.03: Material Modification to Rights')).toBe('3.03: Material Modification to Rights');
    expect(cleanSummary('8-K Event for BRK.B: 2.02: Results')).toBe('2.02: Results');
  });
  it('leaves anything else alone', () => {
    expect(cleanSummary('Annual report filed')).toBe('Annual report filed');
    expect(cleanSummary(null)).toBe('');
    expect(cleanSummary('8-K Event for X:')).toBe('8-K Event for X:');
  });
});
