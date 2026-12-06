import React from 'react';
import { renderToString } from 'react-dom/server';
import { SWRConfig } from 'swr';
import { describe, expect, it } from 'vitest';
import AltDataBoard from '../components/AltDataBoard';
import type { AltData } from '../lib/altData';

const data: AltData = {
  health: [{ feed: 'census_ports', label: 'US Census imports by port', cadence: 'monthly', status: 'off', detail: 'Idle until the free key is set.' }],
  chokepoints: [{ id: 'chokepoint6', name: 'Strait of Hormuz', as_of: '2026-11-29', per_day: 2.6, yoy_pct: -96.1, weekly: [60, 3] }],
  ports: [],
  retail: null,
  pressure: { vintage: '2026-11-01', months: ['2026-10-01'], values: [1.26] },
  attention: null,
  series: [{ key: 'drought', label: 'Contiguous US in severe drought or worse', as_of: '2026-12-01', value: 17.8, unit: '% of area', change: -1.2, change_unit: 'pts', history: [19, 17.8] }],
  world: [{ key: 'price:POILBRE', label: 'Brent crude oil', as_of: '2026-10-01', value: 108.4, unit: '$/barrel', change: 69.4, change_unit: '%', history: [64, 108.4] }],
  rates: [{ key: 'rate:BR', label: 'Policy rate, Brazil', as_of: '2026-11-01', value: 13.75, unit: '%', change: -1.25, change_unit: 'pts', history: [15, 13.75] }],
  downloads: [],
  publisher_check: [{ series: 'UNRATE', compared: 20, agreeing: 19, largest_gap: 0.02 }],
  notes: { use: 'Context only.', satellite: 'No free source counts cars.', census_retail: 'It is not credit or debit card data.' },
};

describe('shipping and retail board', () => {
  it('says what is context, what is missing and which feed is idle', () => {
    const html = renderToString(
      <SWRConfig value={{ fallback: { '/alt-data': data } }}>
        <AltDataBoard />
      </SWRConfig>,
    );
    for (const text of ['Context only.', 'No free source counts cars.', 'Strait of Hormuz', '-96.1', 'Idle until the free key is set.', 'not credit or debit card data', 'No attention figures yet', '+1.26', 'severe drought', '-1.2 pts', 'UNRATE', 'Brent crude oil', '+69.4%', 'Policy rate, Brazil']) {
      expect(html).toContain(text);
    }
  });
});
