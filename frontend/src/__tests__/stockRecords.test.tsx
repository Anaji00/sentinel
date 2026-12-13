import React from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { describe, expect, it } from 'vitest';

import { ReadingsView } from '../components/StockRecords';
import { daysOld, recordGroups, webLink, type Dossier, type StockRecordsResponse } from '../lib/stockRecords';

const empty: Dossier = { dockets: [], sec_enforcements: [], federal_rules: [], lobbying_shocks: [], contracts: [] };
const now = new Date('2026-12-12T12:00:00Z');

describe('stock records', () => {
  it('leaves out empty groups and never prints a missing amount as zero', () => {
    expect(recordGroups(empty, String)).toEqual([]);
    const groups = recordGroups({ ...empty, lobbying_shocks: [{ year: 2026, quarter: 'Q3', current_spend_usd: null }] }, String);
    expect(groups).toHaveLength(1);
    expect(groups[0].lines[0]).toMatchObject({ text: 'Filed, amount not reported', date: '2026 Q3' });
  });

  it('follows web links only', () => {
    expect(webLink('https://example.test/a')).toBe('https://example.test/a');
    expect(webLink('javascript:alert(1)')).toBeNull();
    expect(webLink(null)).toBeNull();
  });

  it('counts the age of a reading and refuses an unreadable day', () => {
    expect(daysOld('2026-11-19', now)).toBe(23);
    expect(daysOld('', now)).toBeNull();
  });

  it('says when the option reading is old, and keeps a failed read apart from an empty one', () => {
    const data: StockRecordsResponse = {
      ticker: 'NVDA',
      earnings: [],
      options: { day: '2026-11-19', call_volume: 1200, put_volume: null, put_call_ratio: null, atm_iv: null },
      unavailable: [],
    };
    const html = renderToStaticMarkup(<ReadingsView data={data} now={now} />);
    expect(html).toContain('23 days old');
    expect(html).toContain('No results on record.');
    expect(renderToStaticMarkup(<ReadingsView data={{ ...data, options: null, unavailable: ['options'] }} now={now} />)).toContain('Could not be read just now.');
  });
});
