import { describe, expect, it } from 'vitest';
import { ageWords, freshnessView, type FreshnessSource } from '../lib/dataAge';

const s = (source: string, age_sec: number | null, stale: boolean): FreshnessSource => ({ source, age_sec, stale, newest: age_sec == null ? null : '2026-11-25T00:00:00+00:00' });
const sources = [s('daily history', 3600, false), s('model', 7200, false), s('option chains', 7 * 86400, true), s('news', null, true)];

describe('freshnessView', () => {
  it('says everything is on time only when every wanted input is', () => {
    expect(freshnessView(sources, ['daily history', 'model'], '2026-11-25')).toMatchObject({ tone: 'ok', text: 'Model data to 2026-11-25. Everything this page uses is arriving on time.' });
  });
  it('names what is late, with its age, and says when there is no data', () => {
    const v = freshnessView(sources, ['daily history', 'option chains', 'news']);
    expect(v.tone).toBe('late');
    expect(v.text).toBe('Running late: options data (7 days old) and news (no data on record).');
    expect(v.rows).toHaveLength(3);
  });
  it('never counts an input the backend did not report as current', () => {
    expect(freshnessView(sources, ['filings']).tone).toBe('late');
  });
  it('shortens a long list and says when ages cannot be read', () => {
    expect(freshnessView([], ['a', 'b', 'c', 'd', 'e']).text).toContain('and 2 more.');
    expect(freshnessView(null, ['model']).tone).toBe('unknown');
  });
});

describe('ageWords', () => {
  it('words an age', () => {
    expect(ageWords(10)).toBe('just now');
    expect(ageWords(600)).toBe('10 minutes old');
    expect(ageWords(3600)).toBe('1 hour old');
    expect(ageWords(3 * 86400)).toBe('3 days old');
    expect(ageWords(null)).toBe('no data on record');
  });
});
