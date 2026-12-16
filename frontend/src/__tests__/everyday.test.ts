import { describe, it, expect } from 'vitest';
import { missingSources, moneyWords, parsePlace, pctWords, visibleEntries, type ComingEntry } from '../lib/everyday';

const entry = (title: string, importance: ComingEntry['importance']): ComingEntry => ({
  date: '2026-12-17', kind: 'earnings', title, detail: '', time: null, importance, ticker: null, url: null,
});

describe('morning page helpers', () => {
  it('reads a saved place and refuses anything else', () => {
    expect(parsePlace('{"state":"tx","county":"48453"}')).toEqual({ state: 'TX', county: '48453' });
    expect(parsePlace('{"state":"TX","county":"x"}')).toEqual({ state: 'TX', county: null });
    expect(parsePlace('{"state":"ZZ"}')).toBeNull();
    expect(parsePlace('not json')).toBeNull();
    expect(parsePlace(null)).toBeNull();
  });

  it('writes money and change in words', () => {
    expect(moneyWords(2.19e10)).toBe('$22 billion');
    expect(moneyWords(1.2e9)).toBe('$1.2 billion');
    expect(moneyWords(42_500_000)).toBe('$43 million');
    expect(moneyWords(16952.65)).toBe('$16,953');
    expect(moneyWords(null)).toBe('not stated');
    expect(pctWords(12.34)).toBe('up 12.3% on the year before');
    expect(pctWords(-4)).toBe('down 4.0% on the year before');
    expect(pctWords(0.01)).toBe('about the same as the year before');
    expect(pctWords(null)).toBeNull();
  });

  it('keeps every important entry and fills the rest in order', () => {
    const entries = [entry('a', 'normal'), entry('b', 'high'), entry('c', 'normal'), entry('d', 'high'), entry('e', 'low')];
    const { shown, hidden } = visibleEntries(entries, 3);
    expect(shown.map((e) => e.title)).toEqual(['a', 'b', 'd']);
    expect(hidden).toBe(2);
    expect(visibleEntries(entries, 1).shown.map((e) => e.title)).toEqual(['b', 'd']);
  });

  it('names missing sources in words', () => {
    expect(missingSources({ earnings: 'ok', fomc: 'missing', auctions: 'missing' })).toBe('the Fed calendar, Treasury auctions');
    expect(missingSources({ earnings: 'ok' })).toBe('');
    expect(missingSources(undefined)).toBe('');
  });
});
