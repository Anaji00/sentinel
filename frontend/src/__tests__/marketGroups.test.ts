import { describe, expect, it } from 'vitest';
import { groupOf, MARKET_GROUPS } from '../lib/marketGroups';

describe('market view groups', () => {
  // Eight until 3 Dec 2026, when 'altdata' (shipping and retail) joined the Economy group.
  it('holds each of the nine views exactly once', () => {
    const all = MARKET_GROUPS.flatMap((g) => g.views);
    expect(all.length).toBe(9);
    expect(new Set(all).size).toBe(9);
  });
  it('finds the group of a view and falls back to prices', () => {
    expect(groupOf('radar').label).toBe('Flows');
    expect(groupOf('chips').label).toBe('Prices');
    expect(groupOf('nonsense').label).toBe('Prices');
  });
});
