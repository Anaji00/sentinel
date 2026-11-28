import { describe, expect, it } from 'vitest';
import { dayCaption, pinsUpTo, replayDays, type ReplayItem } from '../lib/civicReplay';

const it1 = (kind: string, at: string | null, state: string | null, title = `${kind} ${at}`): ReplayItem => ({ kind, at, state, title });

describe('replayDays', () => {
  it('lists every calendar day from first to last, keeping empty days', () => {
    const days = replayDays([it1('finding', '2026-11-03T10:00:00Z', 'IL'), it1('news', '2026-11-01', null), it1('court_case', '2026-11-03', 'TX')]);
    expect(days.map((d) => d.day)).toEqual(['2026-11-01', '2026-11-02', '2026-11-03']);
    expect(days.map((d) => d.items.length)).toEqual([1, 0, 2]);
  });
  it('is empty with nothing dated', () => {
    expect(replayDays([])).toEqual([]);
    expect(replayDays([it1('news', null, 'IL')])).toEqual([]);
  });
});

describe('pinsUpTo', () => {
  const days = replayDays([it1('finding', '2026-11-01', 'IL', 'a'), it1('finding', '2026-11-01', 'IL', 'b'), it1('news', '2026-11-02', null), it1('court_case', '2026-11-03', 'ZZ')]);
  it('places items near their state, keeps them apart, and flags the newest day', () => {
    const { pins } = pinsUpTo(days, 0);
    expect(pins).toHaveLength(2);
    expect(pins.every((p) => p.fresh && Math.abs(p.lat - 40.0) < 1.3 && Math.abs(p.lon + 89.2) < 1.7)).toBe(true);
    expect(pins[0].lat === pins[1].lat && pins[0].lon === pins[1].lon).toBe(false);
  });
  it('counts what it cannot place, and never loses an item', () => {
    const { pins, unplaced } = pinsUpTo(days, 2);
    expect(pins.length + unplaced).toBe(4);
    expect(unplaced).toBe(2);
    expect(pins.every((p) => !p.fresh)).toBe(true);
  });
  it('is repeatable', () => {
    expect(pinsUpTo(days, 0).pins[0].lat).toBe(pinsUpTo(days, 0).pins[0].lat);
  });
});

describe('dayCaption', () => {
  const label = (k: string) => (k === 'finding' ? 'Legal finding' : k);
  it('counts by kind, biggest first, and says when nothing happened', () => {
    expect(dayCaption({ day: 'd', items: [it1('finding', 'd', 'IL'), it1('finding', 'd', 'IL'), it1('news', 'd', null)] }, label)).toBe('3 new: 2 legal findings, 1 news.');
    expect(dayCaption({ day: 'd', items: [] }, label)).toBe('Nothing new this day.');
    expect(dayCaption(undefined, label)).toBe('');
  });
});
