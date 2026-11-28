import { resolveEventDomain } from './domain';
import type { NormalizedEvent } from './types';

/** The kinds that are mostly routine price movements, not things that happened in the world. */
const MARKET = new Set(['crypto', 'prediction', 'tradfi']);

/** The events without market ticks and betting odds. An event whose kind cannot be told is kept. */
export function withoutMarketTicks<T extends NormalizedEvent>(events: readonly T[]): T[] {
  return events.filter((e) => {
    const d = resolveEventDomain(e);
    return d == null || !MARKET.has(d);
  });
}
