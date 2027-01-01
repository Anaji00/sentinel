import React from 'react';
import { renderToString } from 'react-dom/server';
import { SWRConfig } from 'swr';
import { describe, expect, it } from 'vitest';
import AlertCheck, { type AlertCheckReport } from '../components/AlertCheck';

const draw = (report: AlertCheckReport) =>
  renderToString(
    <SWRConfig value={{ fallback: { '/radar/alert-check': report } }}>
      <AlertCheck />
    </SWRConfig>,
  ).replace(/<!-- -->/g, '');

const none = { compared: 0, wrong: 0 };
const day = {
  day: '2026-12-31', alerts_raised: 900, alerts_read: 300, alerts_settled: 210, alerts_flagged: 12, events_not_read: 3,
  kinds: { side: { compared: 40, wrong: 9 }, company: none, date: none, size: none }, unread: [], checked_at: '2027-01-01T11:05:00+00:00',
};

describe('alerts against their sources', () => {
  it('shows the alert beside its source', () => {
    const html = draw({
      read: true, days: [day, { ...day, day: '2026-12-30', alerts_flagged: 7 }],
      flags: [{
        kind: 'side', code: 'bet_side', says: 'December 31 at 100%', source: 'The trade was NO at 99.9%', alerts: 9, tier: 2, rule_name: 'Asset Shift',
        rules: 3, newest_at: '2026-12-31T21:00:00+00:00', correlation_id: 'c1',
      }],
    });
    for (const text of ['12 of 210', '300 of 900', '90 of those', 'Wrong side', 'December 31 at 100%', 'The trade was NO at 99.9%', '9 alerts', 'and 2 more rules', '12-30 7/210'])
      expect(html).toContain(text);
  });

  it('shows lines it could not read, also on a day without a flag', () => {
    const unread = [
      { kind: 'options_flow', reworded: true, lines: 4, alerts: 3, example: 'TSLA calls bought' },
      { kind: 'odds moved', reworded: false, lines: 2, alerts: 2, example: 'x' },
    ];
    const html = draw({ read: true, days: [{ ...day, unread }], flags: [] });
    for (const text of ['wording has changed', 'options flow, 3 alerts', 'TSLA calls bought', 'odds moved 2']) expect(html).toContain(text);
    expect(draw({ read: true, days: [day], flags: [] })).not.toContain('wording has changed');
  });

  it('tells a clean day, no day and an unread store apart', () => {
    expect(draw({ read: true, days: [day], flags: [] })).toContain('No difference found');
    expect(draw({ read: true, days: [], flags: [] })).toContain('No day has been checked yet');
    expect(draw({ read: false, days: [], flags: [] })).toContain('Not read');
  });
});
