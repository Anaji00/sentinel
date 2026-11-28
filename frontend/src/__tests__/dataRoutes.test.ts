import { describe, expect, it } from 'vitest';
import { gapMarks, gapSentence, spanLength, type GapReport } from '../lib/collectionGaps';
import { carriedWords, rankStories } from '../lib/newsRank';
import { daySentence } from '../lib/sectorWeek';
import { pointDates, thesisPins, type ThesisState } from '../lib/thesis';

const report: GapReport = {
  from: '2026-11-26T00:00:00Z',
  to: '2026-11-27T00:00:00Z',
  min_minutes: 10,
  gaps: [{ from: '2026-11-26T06:00:00Z', to: '2026-11-26T07:20:00Z', minutes: 80 }],
};

describe('collection gaps', () => {
  it('says a gap is missing data and places it on the bar', () => {
    expect(gapSentence(report)).toContain('1 h 20 min of the last 24 hours, in 1 stretch');
    expect(gapSentence(report)).toContain('not a quiet market');
    expect(gapSentence({ ...report, gaps: [] })).toContain('No stretch of 10 minutes');
    expect(gapMarks(report)[0].left).toBeCloseTo(25);
    expect(spanLength(45)).toBe('45 min');
  });
});

describe('week by sector', () => {
  it('words a day and leaves a missing figure out', () => {
    const week = { days: ['2026-11-25'], sectors: { Energy: [1.5], Utilities: [-0.25], Materials: [null] } };
    expect(daySentence(week, 0, 'Wednesday')).toBe('Wednesday: 1 of 2 sectors rose. Best was Energy (+1.50%), worst Utilities (−0.25%).');
    expect(daySentence({ days: ['x'], sectors: {} }, 0, 'Monday')).toBe('Monday: no sector figures stored.');
  });
});

describe('bull and bear pins', () => {
  const point = {
    point: 'p',
    sources: [
      { id: 'F1', text: 'F1: News on 2026-11-22: something' },
      { id: 'F2', text: "F2: ABC's price changed +1.0% over the last session." },
    ],
  };
  it('takes days only from dated facts', () => {
    expect(pointDates(point)).toEqual(['2026-11-22']);
  });
  it('puts a weekend fact on the session before and drops one off the chart', () => {
    const state = { status: 'ready', bull: [point], bear: [{ point: 'q', sources: [{ id: 'F3', text: 'F3: Unusual activity on 2026-10-01: x' }] }] } as unknown as ThesisState;
    const bars = [{ ts: '2026-11-19T00:00:00Z' }, { ts: '2026-11-20T00:00:00Z' }, { ts: '2026-11-23T00:00:00Z' }];
    expect(thesisPins(state, bars).map((p) => [p.i, p.side])).toEqual([[1, 'for']]);
    expect(thesisPins({ ...state, status: 'pending' }, bars)).toEqual([]);
  });
});

describe('story ranking', () => {
  it('puts the widely carried first and never calls it confirmed', () => {
    const rows = [
      { id: 'a', also_reported_by: [], anomaly_score: 0.9, occurred_at: '2026-11-26T10:00:00Z' },
      { id: 'b', also_reported_by: ['x'], anomaly_score: 0.1, occurred_at: '2026-11-26T09:00:00Z' },
      { id: 'c', also_reported_by: [], anomaly_score: 0.9, occurred_at: '2026-11-26T11:00:00Z' },
    ];
    expect(rankStories(rows).map((r) => r.id)).toEqual(['b', 'c', 'a']);
    expect(carriedWords([])).toBeNull();
    expect(carriedWords(['x', 'y', 'z', 'w'])).toContain('4 other feeds: x, y, z and 1 more');
    expect(carriedWords(['x'])).toContain('not confirmation');
  });
});
