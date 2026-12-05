import React from 'react';
import { renderToString } from 'react-dom/server';
import { SWRConfig } from 'swr';
import { describe, expect, it } from 'vitest';
import AltDataKeyed from '../components/AltDataKeyed';
import { fireAreas, publisherName } from '../lib/altData';

const fires = [
  { area: 'red_sea', day: '2026-12-03', detections: 7, frp_total: 10 },
  { area: 'red_sea', day: '2026-12-02', detections: 3, frp_total: 4 },
];

describe('keyed feeds', () => {
  it('orders each area oldest to newest for its line', () => {
    expect(fireAreas(fires)).toEqual([{ area: 'red_sea', day: '2026-12-03', latest: 7, history: [3, 7] }]);
  });

  it('spells publishers and leaves an unknown one as stored', () => {
    expect(publisherName('bls')).toBe('Bureau of Labor Statistics');
    expect(publisherName('other')).toBe('other');
  });

  it('shows ports, heat spots and publishers with their source notes', () => {
    const html = renderToString(
      <SWRConfig
        value={{
          fallback: {
            '/alt-data/keyed': { port_month: '2026-10-01', ports: [{ port: '2704', port_name: 'Los Angeles', value_usd: 25_400_000_000 }], fires, notes: { census_ports: 'Census note.', nasa_fires: 'A hot spot, not a confirmed fire.' } },
            '/alt-data/macro-sources': { from_publishers: ['UNRATE'], latest: [{ indicator: 'CPI', source: 'bls', occurred_at: '2026-12-04T13:30:00' }], note: 'Older ones show FRED.' },
          },
        }}
      >
        <AltDataKeyed />
      </SWRConfig>,
    );
    for (const text of ['Los Angeles', '25.4', 'red sea', 'not a confirmed fire', 'Bureau of Labor Statistics', 'Older ones show FRED.']) {
      expect(html).toContain(text);
    }
  });
});
