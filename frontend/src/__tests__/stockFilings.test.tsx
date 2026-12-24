import { describe, expect, it } from 'vitest';
import { renderToStaticMarkup } from 'react-dom/server';
import { FilingsView, type CompanyFiling } from '../components/StockFilings';
import { leanRecordWords, type LeanRecord } from '../lib/leanRecord';

const filing: CompanyFiling = {
  accession: 'a-1', form: '8-K/A', filed_at: '2026-12-24T13:00:00+00:00', text_status: 'stored',
  items: [{ item: '5.02', text: 'The chief executive <b>resigned</b>.' }, { item: '6.99', text: null }],
  release_text: 'Acme today said', release_cut: true, url: 'https://www.sec.gov/a.htm', release_url: null,
};

describe('FilingsView', () => {
  it('names the items in plain words and links the filing', () => {
    const html = renderToStaticMarkup(<FilingsView filings={[filing]} />);
    expect(html).toContain('Director or officer change, Item 6.99 (update)');
    expect(html).toContain('href="https://www.sec.gov/a.htm"');
    expect(html).toContain('what the company wrote');
  });

  it('says why there is no text instead of showing nothing', () => {
    const bare = { ...filing, items: [{ item: '2.02', text: null }], release_text: null };
    expect(renderToStaticMarkup(<FilingsView filings={[{ ...bare, text_status: 'pending' }]} />)).toContain('has not been read yet');
    expect(renderToStaticMarkup(<FilingsView filings={[{ ...bare, text_status: 'parked' }]} />)).toContain('could not be read');
    expect(renderToStaticMarkup(<FilingsView filings={[]} />)).toContain('No company filing stored');
  });

  it('never links an address that is not a web page', () => {
    expect(renderToStaticMarkup(<FilingsView filings={[{ ...filing, url: 'javascript:alert(1)' }]} />)).not.toContain('javascript:');
  });
});

describe('leanRecordWords', () => {
  const base: LeanRecord = { status: 'collecting', days: 0, days_needed: 60, sessions_held: 5, days_stored: 1, stocks: 150 };
  it('gives counts and no result until the read is due', () => {
    expect(leanRecordWords(base)).toBe('Not proven: 1 session stored, judged at 60.');
    expect(leanRecordWords(undefined)).toContain('not known');
  });
  it('says a bad result as plainly as a good one', () => {
    expect(leanRecordWords({ ...base, status: 'no_edge', mean_pct: 0.1 })).toContain('no better than chance');
    expect(leanRecordWords({ ...base, status: 'wrong', mean_pct: -0.4 })).toContain('wrong way');
    expect(leanRecordWords({ ...base, status: 'right', mean_pct: 0.31 })).toContain('0.31%');
  });
});
