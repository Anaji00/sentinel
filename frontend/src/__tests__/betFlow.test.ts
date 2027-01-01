import { describe, expect, it } from 'vitest';
import type { NormalizedEvent } from '../lib/types';
import { oneLinePerFlow, withoutQuietBets } from '../lib/betFlow';

const ev = (event_id: string, source: string, data: object, tags: string[] = ['bet_flow'], live = false) =>
  ({ event_id, source, tags, [live ? 'prediction_market_data' : 'domain_data']: data }) as unknown as NormalizedEvent;

describe('oneLinePerFlow', () => {
  it('keeps the newest line of each market, from the live stream or the archive', () => {
    const fed = { market_id: 'KXFEDDECISION-27JAN-H25' };
    const kept = oneLinePerFlow([ev('new', 'kalshi', fed, ['bet_flow'], true), ev('old', 'kalshi', fed), ev('cuts', 'kalshi', { market_id: 'KXFEDDECISION-27JAN-C25' })]);
    expect(kept.map((e) => e.event_id)).toEqual(['new', 'cuts']);
  });

  it('keeps purchases, sales and the other outcome apart', () => {
    const side = (outcome: string, taker_side: string) => ({ market_id: 'm', outcome, taker_side });
    const kept = oneLinePerFlow([ev('a', 'polymarket', side('No', 'BUY')), ev('b', 'polymarket', side('No', 'SELL')), ev('c', 'polymarket', side('Yes', 'BUY')), ev('d', 'polymarket', side('No', 'BUY'))]);
    expect(kept.map((e) => e.event_id)).toEqual(['a', 'b', 'c']);
  });

  it('leaves every other event alone', () => {
    const same = [ev('a', 'kalshi', { market_id: 'm' }, []), ev('b', 'kalshi', { market_id: 'm' }, []), { event_id: 'c' } as unknown as NormalizedEvent];
    expect(oneLinePerFlow(same)).toHaveLength(3);
    expect(oneLinePerFlow([ev('x', 'kalshi', {}), ev('y', 'kalshi', {})])).toHaveLength(2);
  });
});

describe('withoutQuietBets', () => {
  it('drops only what enrichment tagged, whatever the score, so nothing goes while the switch is off', () => {
    const row = (event_id: string, anomaly_score: number, tags?: string[]) => ({ event_id, domain: 'prediction', anomaly_score, tags }) as unknown as NormalizedEvent;
    const kept = withoutQuietBets([row('quiet', 0.15, ['odds_update', 'quiet_bet']), row('small', 0.15, ['odds_update']), row('big', 0.97, ['bet_flow']), row('untagged', 0.1)]);
    expect(kept.map((e) => e.event_id)).toEqual(['small', 'big', 'untagged']);
  });
});
