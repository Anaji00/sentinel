import { describe, expect, it } from 'vitest';
import { groupOf, MARKET_GROUPS } from '../lib/marketGroups';

describe('market view groups', () => {
  it('holds each of the eight views exactly once', () => {
    const all = MARKET_GROUPS.flatMap((g) => g.views);
    expect(all.length).toBe(8);
    expect(new Set(all).size).toBe(8);
  });
  it('finds the group of a view and falls back to prices', () => {
    expect(groupOf('radar').label).toBe('Flows');
    expect(groupOf('chips').label).toBe('Prices');
    expect(groupOf('nonsense').label).toBe('Prices');
  });
});
