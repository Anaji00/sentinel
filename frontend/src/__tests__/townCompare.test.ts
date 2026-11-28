import { describe, expect, it } from 'vitest';
import { compareRows, coverageNote, fileName, shareText, wrapText, type Side } from '../lib/townCompare';

const a: Side = { card: { agency: 'A PD', technologies: [{ technology: 'x' }], nearby_devices: { ALPR: 157 }, oversight: null }, portal: { shared_with: new Array(914).fill('x'), out_of_state_share: 647 } };
const b: Side = { card: { agency: 'B PD', technologies: [{ technology: 'x' }, { technology: 'y' }], oversight: { id: 1 } }, portal: null };

describe('compare two towns', () => {
  it('uses the same measures and never words a missing record as none', () => {
    const rows = compareRows(a, b);
    expect(rows.map((r) => [r.a, r.b])).toEqual([
      ['1', '2'],
      ['157', 'none mapped'],
      ['914', 'no sharing list published'],
      ['647', 'not known'],
      ['none on record', 'applies'],
    ]);
    expect(rows.every((r) => r.a !== 'none' && r.b !== 'none')).toBe(true);
  });
  it('warns when the two were documented to different depths', () => {
    expect(coverageNote(a, b)).toContain('different depths');
    expect(coverageNote(a, a)).toContain('not everything that exists');
  });
});

describe('the shared picture', () => {
  it('carries its date, sources and caveat', () => {
    const t = shareText('A PD', 'claim', 'detail', '2026-11-26');
    expect(t.footnote).toContain('2026-11-26');
    expect(t.footnote).toContain('not everything that exists');
    expect(t.footnote).toContain('Atlas of Surveillance');
  });
  it('wraps by measured width, keeping long words whole', () => {
    expect(wrapText('one two three', 7, (s) => s.length)).toEqual(['one two', 'three']);
    expect(wrapText('extraordinarily big', 5, (s) => s.length)).toEqual(['extraordinarily', 'big']);
    expect(wrapText('   ', 5, (s) => s.length)).toEqual([]);
  });
  it('makes a safe file name', () => {
    expect(fileName("St. Mary's / County PD!", '2026-11-26')).toBe('watchlight-st-mary-s-county-pd-2026-11-26.png');
  });
});
