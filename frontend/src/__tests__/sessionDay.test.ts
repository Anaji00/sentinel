import { describe, expect, it } from 'vitest';
import { earlierSessionLabel, newYorkToday } from '../lib/sessionDay';

// 18 Dec 2026: before the open the radar's day move is the previous session's; it must be labelled, not shown as today's.
describe('session day', () => {
  it('takes the New York date, not the UTC one', () => {
    expect(newYorkToday(new Date('2026-12-18T03:00:00Z'))).toBe('2026-12-17');
    expect(newYorkToday(new Date('2026-12-18T15:00:00Z'))).toBe('2026-12-18');
  });

  it('labels only a move from an earlier session', () => {
    expect(earlierSessionLabel('2026-12-17', '2026-12-18')).toBe('Dec 17');
    expect(earlierSessionLabel('2026-12-18', '2026-12-18')).toBeNull();
    expect(earlierSessionLabel(undefined, '2026-12-18')).toBeNull();
    expect(earlierSessionLabel('bad', '2026-12-18')).toBeNull();
  });
});
