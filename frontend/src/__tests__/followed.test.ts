import { describe, expect, it } from 'vitest';
import { followedFirst, isFollowed } from '../lib/followed';

describe('followed first', () => {
  const rows = [{ ticker: 'AAA' }, { ticker: 'bbb' }, { ticker: null }, { ticker: 'CCC' }];
  it('moves followed rows up and keeps each group in its order', () => {
    expect(followedFirst(rows, ['ccc', 'BBB']).map((r) => r.ticker)).toEqual(['bbb', 'CCC', 'AAA', null]);
    expect(followedFirst(rows, [])).toEqual(rows);
    expect(followedFirst(rows, null)).toEqual(rows);
  });
  it('never treats a missing ticker as followed', () => {
    expect(isFollowed(null, ['AAA'])).toBe(false);
    expect(isFollowed('', [''])).toBe(false);
  });
});
