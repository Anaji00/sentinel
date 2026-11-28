import { describe, expect, it } from 'vitest';
import { BRANDS, ownerFlow, periodSpan, readPicks, revealSentence, type Holder, type Picked } from '../lib/yourDay';

const h = (filer_id: string, pct: number | null, period = '2026-09-30'): Holder => ({ filer_id, filer: filer_id, pct_outstanding: pct, period });
const pick = (i: number, holders: Holder[] | null): Picked => ({ brand: BRANDS[i], holders });
const picked = [pick(0, [h('BlackRock', 8), h('Vanguard', 9.7, '2025-12-31'), h('State Street', 4), h('Other', 1)]), pick(1, [h('Vanguard', 4.3), h('BlackRock', 3)]), pick(2, [h('Vanguard', 9)]), pick(3, null)];

describe('ownerFlow', () => {
  const flow = ownerFlow(picked);
  it('keeps each company’s largest few, ranked by how often they come first', () => {
    expect(flow.brands[0].holders.map((x) => x.filer)).toEqual(['Vanguard', 'BlackRock', 'State Street']);
    expect(flow.owners[0]).toMatchObject({ name: 'Vanguard', first: 3, links: 3 });
    expect(flow.missing).toEqual([BRANDS[3].name]);
  });
  it('says among whom, never just "largest owner"', () => {
    expect(revealSentence(flow)).toBe('Of the 3 you picked, Vanguard is the largest holder, among the managers we track, for 3.');
    expect(revealSentence(ownerFlow([picked[0]]))).toContain('Among the managers we track');
    expect(revealSentence(ownerFlow([pick(0, [h('A', 1)]), pick(1, [h('B', 1)])]))).toContain('no manager we track is the largest holder of more than one');
    expect(revealSentence(ownerFlow([]))).toContain('Pick the brands');
  });
  it('says which quarters the figures come from', () => {
    expect(periodSpan(picked)).toBe('Holdings as filed for quarters ending from 2025-12-31 to 2026-09-30.');
    expect(periodSpan([picked[2]])).toBe('Holdings as filed for the quarter ending 2026-09-30.');
    expect(periodSpan([])).toBe('');
  });
});

describe('readPicks', () => {
  it('keeps only known brands, once each, and survives rubbish', () => {
    expect(readPicks('["AAPL","AAPL","NOPE",5,"KO"]')).toEqual(['AAPL', 'KO']);
    expect(readPicks('not json')).toEqual([]);
    expect(readPicks(null)).toEqual([]);
    expect(readPicks('{"a":1}')).toEqual([]);
  });
});
