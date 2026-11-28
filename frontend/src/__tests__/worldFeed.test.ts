import { describe, expect, it } from 'vitest';
import type { NormalizedEvent } from '../lib/types';
import { withoutMarketTicks } from '../lib/worldFeed';

const ev = (event_id: string, domain?: string) => ({ event_id, domain }) as unknown as NormalizedEvent;

describe('withoutMarketTicks', () => {
  it('drops price ticks and betting odds, keeps the world and anything it cannot classify', () => {
    const kept = withoutMarketTicks([ev('a', 'crypto'), ev('b', 'maritime'), ev('c', 'prediction'), ev('d', 'news'), ev('e', 'tradfi'), ev('f'), ev('g', 'aviation')]);
    expect(kept.map((e) => e.event_id)).toEqual(['b', 'd', 'f', 'g']);
  });
});
