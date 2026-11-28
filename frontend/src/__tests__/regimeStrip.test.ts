import { describe, expect, it } from 'vitest';
import { newYorkDay, regimeStripView, weekdaysBetween } from '../lib/regimeStrip';

const at = (iso: string) => new Date(iso);
// Friday 20 Nov 2026 is the session; these are evenings in New York.
const friday = { as_of: '2026-11-20', changepoint_p3: 0.031, cov_halflife_mult: 1 };

describe('regimeStripView', () => {
  it('words the chance and the memory', () => {
    expect(regimeStripView(friday, at('2026-11-21T20:00:00Z'))).toEqual({ chance: '3%', memory: 'risk estimates keep their normal memory', asOf: '2026-11-20', stale: false });
    expect(regimeStripView({ ...friday, changepoint_p3: 0.71, cov_halflife_mult: 0.5 }, at('2026-11-21T20:00:00Z'))?.memory).toContain('twice as fast');
    expect(regimeStripView({ ...friday, changepoint_p3: 0.004 }, at('2026-11-21T20:00:00Z'))?.chance).toBe('under 1%');
  });
  it('shows nothing, never a calm reading, without a probability or a date', () => {
    const now = at('2026-11-21T20:00:00Z');
    expect(regimeStripView({ as_of: '2026-11-20', changepoint_p3: null, cov_halflife_mult: 1 }, now)).toBeNull();
    expect(regimeStripView({ as_of: '2026-11-20', cov_halflife_mult: 1 }, now)).toBeNull();
    expect(regimeStripView({ changepoint_p3: 0.1 }, now)).toBeNull();
    expect(regimeStripView({ as_of: '2026-11-20', changepoint_p3: 1.4 }, now)).toBeNull();
    expect(regimeStripView(undefined, now)).toBeNull();
  });
  it('leaves the memory out for a value it does not know', () => {
    expect(regimeStripView({ ...friday, cov_halflife_mult: 0.8 }, at('2026-11-21T20:00:00Z'))?.memory).toBeNull();
  });
  it('is not stale over a weekend or two weekdays behind, and is stale on the third', () => {
    expect(regimeStripView(friday, at('2026-11-23T20:00:00Z'))?.stale).toBe(false);
    expect(regimeStripView(friday, at('2026-11-24T20:00:00Z'))?.stale).toBe(false);
    expect(regimeStripView(friday, at('2026-11-25T20:00:00Z'))?.stale).toBe(true);
  });
});

describe('days', () => {
  it('counts weekdays only', () => {
    expect(weekdaysBetween('2026-11-20', '2026-11-22')).toBe(0);
    expect(weekdaysBetween('2026-11-20', '2026-11-25')).toBe(3);
    expect(weekdaysBetween('2026-11-25', '2026-11-20')).toBe(0);
  });
  it('takes the day in New York', () => {
    expect(newYorkDay(at('2026-11-25T02:00:00Z'))).toBe('2026-11-24');
  });
});
