import { describe, it, expect } from 'vitest';
import {
  mergeLiveSeries,
  normalizeIvPct,
  isFeedSpam,
  humanizeFactText,
} from '../lib/liveSeries';
import { buildReceiptMarkdown } from '../components/ui/CopyReceiptButton';
import { extractPlainText } from '../components/StockIntelHeader';
import { formatCompact, formatCurrency, formatDuration } from '../lib/format';

describe('mergeLiveSeries', () => {
  it('preserves base array reference when no new valid live ticks apply', () => {
    const base = [
      { timestamp: '2026-10-01T10:00:00Z', price: 100 },
      { timestamp: '2026-10-01T10:01:00Z', price: 101 },
    ];
    // Duplicate / stale tick older than base should not trigger re-allocation
    const out = mergeLiveSeries(base, [{ timestamp: '2026-10-01T09:59:00Z', price: 99 }]);
    expect(out).toBe(base);
  });

  it('reverses newest-first WS ticks, deduplicates by timestamp, and sorts chronologically ascending', () => {
    const base = [
      { timestamp: '2026-10-01T10:00:00Z', price: 100 },
      { timestamp: '2026-10-01T10:01:00Z', price: 101 },
    ];
    // WebSocket buffers newest-first: 10:03 before 10:02 before duplicate 10:01
    const live = [
      { timestamp: '2026-10-01T10:03:00Z', price: 105 },
      { timestamp: '2026-10-01T10:02:00Z', price: 103 },
      { timestamp: '2026-10-01T10:01:00Z', price: 101.5 },
    ];
    const out = mergeLiveSeries(base, live);
    expect(out.map((p) => [p.timestamp.slice(11, 16), p.price])).toEqual([
      ['10:00', 100],
      ['10:01', 101],
      ['10:02', 103],
      ['10:03', 105],
    ]);
  });
});

describe('normalizeIvPct', () => {
  it('converts decimal IVs to percentage points and leaves already-percent values intact', () => {
    expect(normalizeIvPct(0.42)).toBeCloseTo(42);
    expect(normalizeIvPct(1.25)).toBeCloseTo(125);
    expect(normalizeIvPct(42)).toBeCloseTo(42);
    expect(normalizeIvPct(null)).toBeNull();
    expect(normalizeIvPct(Number.NaN)).toBeNull();
  });
});

describe('isFeedSpam', () => {
  it('flags known gambling/promo feed spam and passes real market headlines', () => {
    expect(isFeedSpam('Claim free bonus at rainbet.com right now')).toBe(true);
    expect(isFeedSpam('NVIDIA reports record data center revenue in Q3')).toBe(false);
  });
});

describe('humanizeFactText', () => {
  it('replaces leaked snake_case feature slugs, space slugs, and academic citations', () => {
    const raw =
      'Driver fil_change and comention mom 21 spiked alongside ins_npr_182 (Lopez-Lira & Tang) (Lakonishok & Lee 2001) (Scherbina & Schl';
    const cleaned = humanizeFactText(raw);
    expect(cleaned).not.toContain('fil_change');
    expect(cleaned).not.toContain('comention mom 21');
    expect(cleaned).not.toContain('ins_npr_182');
    expect(cleaned).not.toContain('(Lopez-Lira & Tang)');
    expect(cleaned).not.toContain('(Lakonishok & Lee 2001)');
    expect(cleaned).not.toContain('(Scherbina & Schl');
  });
});

describe('extractPlainText (React #31 object-child guard)', () => {
  it('safely extracts text from backend trait/contradiction objects and plain strings', () => {
    expect(extractPlainText({ feature: 'mom_12_1', rank: 0.42, text: 'Strong 12-month momentum' })).toBe(
      'Strong 12-month momentum',
    );
    expect(extractPlainText({ ticker: 'NVDA', summary: 'Agents disagree on direction' })).toBe(
      'Agents disagree on direction',
    );
    expect(extractPlainText('short_veto_squeeze')).toBe('High short-squeeze risk');
    expect(extractPlainText({})).toBeNull();
    expect(extractPlainText(null)).toBeNull();
  });
});

describe('buildReceiptMarkdown', () => {
  it('formats a clean Reddit/GitHub Markdown table with headline and source', () => {
    const md = buildReceiptMarkdown({
      kicker: 'TEST RECEIPT',
      headline: 'Two firms lead 58% of tracked stocks',
      stats: [{ label: 'Vanguard #1', value: '180 companies' }],
      source: 'Sentinel /ownership/overview',
    });
    expect(md).toContain('### Two firms lead 58% of tracked stocks');
    expect(md).toContain('| Vanguard #1 | **180 companies** |');
    expect(md).toContain('Source: Sentinel /ownership/overview');
  });
});

describe('format.ts edge-case fixes', () => {
  it('eliminates signed negative zero in compact and currency formatting', () => {
    expect(formatCompact(-0.0001, { decimals: 1 })).not.toMatch(/^-/);
    expect(formatCurrency(-0.001)).not.toMatch(/^-/);
  });

  it('rolls 119.6 seconds over cleanly to 2m 00s instead of 1m 60s', () => {
    expect(formatDuration(119.6)).toBe('2m 00s');
    expect(formatDuration(59.9)).toBe('1m 00s');
    expect(formatDuration(3599.9)).toBe('1h 00m');
  });
});
