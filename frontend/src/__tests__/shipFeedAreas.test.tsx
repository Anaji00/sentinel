import React from 'react';
import { renderToString } from 'react-dom/server';
import { SWRConfig } from 'swr';
import { describe, expect, it } from 'vitest';
import ShipFeedAreas, { type ShipFeed } from '../components/ShipFeedAreas';

const draw = (feed: ShipFeed) =>
  renderToString(
    <SWRConfig value={{ fallback: { '/radar/ship-areas': feed } }}>
      <ShipFeedAreas />
    </SWRConfig>,
  ).replace(/<!-- -->/g, '');

const days = (ships: number) => Array.from({ length: 8 }, (_, i) => ({ day: `2026-12-${25 - i}`, messages: ships * 10, ships }));

describe('ship feed by area', () => {
  it('says a dead area is dead and not empty', () => {
    const html = draw({
      read: true, source: 'Open Waters AIS', credit: 'Open Database License',
      areas: [
        { area: 'Strait of Malacca', state: 'delivering', last_heard_at: '2026-12-25T20:00:00+00:00', days: days(875) },
        { area: 'Strait of Hormuz', state: 'nothing ever received', last_heard_at: null, days: days(0) },
      ],
    });
    for (const text of ['875', 'nothing ever received', 'never', 'Open Database License', 'not an empty sea']) expect(html).toContain(text);
  });

  it('says when it could not be read', () => {
    expect(draw({ read: false, source: null, credit: null, areas: [] })).toContain('Not read');
  });
});
