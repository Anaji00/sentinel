import { describe, expect, it } from 'vitest';
import type { NormalizedEvent } from '../lib/types';
import { oneLinePerStockDay } from '../lib/stockLines';
import { tradeSide } from '../lib/tradeSide';

const ev = (event_id: string, ticker: string, occurred_at: string, tags: string[] = ['stock_line']) =>
  ({ event_id, occurred_at, tags, financial_data: { ticker } }) as unknown as NormalizedEvent;

describe('oneLinePerStockDay', () => {
  it('keeps the newest line of each stock and New York day', () => {
    const kept = [
      ev('tsla-new', 'TSLA', '2026-12-31T00:30:00Z'), // still 30 December in New York
      ev('nvda', 'NVDA', '2026-12-30T21:05:00Z'),
      ev('tsla-old', 'TSLA', '2026-12-30T15:00:00Z'),
      ev('tsla-before', 'TSLA', '2026-12-30T02:00:00Z'),
    ].filter(oneLinePerStockDay());
    expect(kept.map((e) => e.event_id)).toEqual(['tsla-new', 'nvda', 'tsla-before']);
  });

  it('leaves every event alone that enrichment did not tag, so nothing goes while the switch is off', () => {
    const at = '2026-12-30T15:00:00Z';
    expect([ev('a', 'TSLA', at, []), ev('b', 'TSLA', at, ['equity_block'])].filter(oneLinePerStockDay())).toHaveLength(2);
  });
});

describe('tradeSide', () => {
  it('shows no side for a block whose side is only a guess', () => {
    expect(tradeSide(['aggressor_sell'])).toBe('SELL');
    expect(tradeSide(['aggressor_sell', 'side_is_a_guess'])).toBe('UNKNOWN');
  });
});
