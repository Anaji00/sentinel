import React from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { describe, expect, it, vi } from 'vitest';

vi.mock('swr', () => ({
  default: () => ({ data: undefined, error: undefined, mutate: () => {} }),
}));

import { PulseGrid } from '../components/MarketPulse';
import { OptionsHistoryView, latestTraded, usualBand } from '../components/OptionsHistory';
import { StoryView } from '../components/StockStory';
import { place } from '../components/SubjectConstellation';
import {
  beatMarks,
  cellWords,
  closesOnDays,
  dayRange,
  heat,
  latestDay,
  linePath,
  loudestFirst,
  notCountedYet,
  type Pulse,
  type Story,
} from '../lib/story';

describe('activity helpers', () => {
  it('rates a day from its stored surprise first, then from count against usual, and refuses to guess', () => {
    expect(heat({ events: 5, expected: 1, surprise: 3.4 })).toBe(3);
    expect(heat({ events: 5, expected: 4.5, surprise: null })).toBe(0);
    expect(heat({ events: 12, expected: 2, surprise: null })).toBe(3);
    expect(heat({ events: 3, expected: null, surprise: null })).toBeNull();
    expect(heat({ events: null, expected: 2, surprise: 1 })).toBeNull();
    expect(heat(undefined)).toBeNull();
  });

  it('builds calendar days and never carries a close across a missing day', () => {
    const days = dayRange(3, new Date('2026-12-15T18:00:00Z'));
    expect(days).toEqual(['2026-12-13', '2026-12-14', '2026-12-15']);
    expect(closesOnDays(days, [{ day: '2026-12-15', close: 10 }])).toEqual([null, null, 10]);
  });

  it('breaks the price line at gaps and draws nothing from one point', () => {
    expect(linePath([1, null, 2, 3], 30, 10)).toMatch(/^M0\.0,.*M20\.0,.*L30\.0,/);
    expect(linePath([null, 4], 10, 10)).toBe('');
  });

  it('bridges weekend gaps when asked, so a price line reads as one line', () => {
    expect(linePath([1, null, 2], 20, 10, 2, true)).not.toMatch(/M.*M/);
    expect(linePath([1, null, 2], 20, 10)).toMatch(/M.*M/);
  });

  it('words a cell plainly and lists the loudest lanes first', () => {
    expect(cellWords('filing', { day: 'x', events: 40, expected: 19.6, surprise: 2 })).toBe(
      'Filings: 40, usually about 20',
    );
    expect(cellWords('vessel_dark', undefined)).toBe('Ships gone dark: nothing recorded');
    const quiet = { kind: 'a', cells: [{ day: 'd', events: 1, expected: 1, surprise: 0 }] };
    const loud = { kind: 'b', cells: [{ day: 'd', events: 9, expected: 1, surprise: 4 }] };
    expect(loudestFirst([quiet, loud]).map((l) => l.kind)).toEqual(['b', 'a']);
  });

  it('marks beats and misses, and an unknown surprise as unknown', () => {
    expect(
      beatMarks([
        { period: 'p', surprise_pct: 3 },
        { period: 'p', surprise_pct: -1 },
        { period: 'p', surprise_pct: null },
      ]),
    ).toEqual(['beat', 'miss', 'unknown']);
    expect(beatMarks(undefined)).toEqual([]);
  });

  it('treats block trades before per-stock tagging as unknown, not quiet', () => {
    expect(notCountedYet('equity_block', '2026-12-10')).toBe(true);
    expect(notCountedYet('equity_block', '2026-12-15')).toBe(false);
    expect(notCountedYet('headline', '2026-12-10')).toBe(false);
  });

  it('ends the month on the newest stored day, not on today', () => {
    expect(
      latestDay({
        kinds: [{ kind: 'a', cells: [{ day: '2026-12-14', events: 1, expected: 1, surprise: 0 }] }],
      })
        ?.toISOString()
        .slice(0, 10),
    ).toBe('2026-12-14');
    expect(latestDay({ kinds: [] })).toBeNull();
  });
});

describe('activity views', () => {
  const story: Story = {
    ticker: 'NVDA',
    days: 90,
    closes: [
      { day: '2026-12-14', close: 100 },
      { day: '2026-12-15', close: 110 },
    ],
    lanes: [
      { kind: 'headline', cells: [{ day: '2026-12-15', events: 25, expected: 3, surprise: 4 }] },
    ],
    earnings: [{ day: '2026-12-15', eps_actual: null, eps_estimate: 1 }],
    unavailable: ['earnings'],
  };

  it('draws the story with its lanes, the move, and a part that could not be read', () => {
    const html = renderToStaticMarkup(
      <StoryView data={story} today={new Date('2026-12-15T12:00:00Z')} span={30} />,
    );
    expect(html).toContain('News');
    expect(html).toContain('+10.0%');
    expect(html).toContain('Could not read: earnings');
    expect(html).toContain('no result stored');
  });

  it('draws the month grid and says when nothing is stored', () => {
    const pulse: Pulse = {
      days: 30,
      kinds: [
        { kind: 'filing', cells: [{ day: '2026-12-14', events: 40, expected: 20, surprise: 2.5 }] },
      ],
      sectors: [],
      unavailable: [],
    };
    expect(renderToStaticMarkup(<PulseGrid data={pulse} view="kinds" shown={30} />)).toContain(
      'Filings: 40, usually about 20',
    );
    expect(renderToStaticMarkup(<PulseGrid data={pulse} view="sectors" shown={30} />)).toContain(
      'No daily counts stored yet.',
    );
  });

  it('reads options against the stock’s own range and flags old data', () => {
    const rows: { day: string; put_call_ratio: number | null; atm_iv: number | null }[] =
      Array.from({ length: 10 }, (_, i) => ({
        day: `2026-11-${String(10 + i).padStart(2, '0')}`,
        put_call_ratio: 0.5 + i * 0.01,
        atm_iv: 0.4,
      }));
    rows.push({ day: '2026-11-25', put_call_ratio: 1.4, atm_iv: 0.6 });
    rows.push({ day: '2026-11-26', put_call_ratio: null, atm_iv: 0.6 });
    expect(usualBand(rows.map((r) => r.put_call_ratio))).not.toBeNull();
    expect(usualBand([1, 2])).toBeNull();
    expect(latestTraded(rows)?.day).toBe('2026-11-25');
    const html = renderToStaticMarkup(
      <OptionsHistoryView rows={rows} now={new Date('2026-12-15T00:00:00Z')} />,
    );
    expect(html).toContain('more puts than usual');
    expect(html).toContain('20 days old');
  });

  it('places the most unusual subject furthest out', () => {
    const s = (subject: string, score: number) => ({
      subject,
      groups: [],
      score,
      readings: [{ kind: 'headline', count: 3, usual: 1, surprise: 2, events: [] }],
    });
    const [near, far] = place([s('stock:A', 1), s('stock:B', 10)]);
    const dist = (p: { x: number; y: number }) => Math.hypot(p.x - 130, p.y - 130);
    expect(dist(far)).toBeGreaterThan(dist(near));
    expect(far.spokes).toHaveLength(1);
  });
});
