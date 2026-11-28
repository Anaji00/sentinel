/**
 * What kind of world story a headline is, from its words and its source. This is plain word matching, not judgement: it
 * decides only what leads the open-source page, and every card says which words put it there. Anything unmatched is
 * general news, one switch away, never dropped.
 */

export type Topic = 'sanctions' | 'shipping' | 'conflict' | 'general';

export interface TopicMatch {
  topic: Topic;
  /** The word or source that put it there; empty for general news. */
  because: string;
}

const SHIPPING_SOURCES = new Set(['hellenic_shipping', 'maritime_exec', 'copernicus_sentinel1']);

const RULES: [Exclude<Topic, 'general'>, RegExp][] = [
  ['sanctions', /\b(sanction(?:s|ed|ing)?|OFAC|embargo|blacklist(?:ed)?|export controls?|asset freeze)\b/i],
  ['conflict', /\b(airstrikes?|air strikes?|missiles?|drone (?:strike|attack)s?|troops|shelling|ceasefire|invasion|militia|warships?|navy|military (?:operation|strike|drill)s?|Houthis?|hostages?)\b/i],
  ['shipping', /\b(tankers?|vessels?|shipping|cargo ships?|freight|strait|Suez|Hormuz|Panama Canal|dark fleet|shadow fleet|AIS|piracy)\b/i],
];

export function topicOf(headline: string | null | undefined, source: string | null | undefined): TopicMatch {
  const text = headline ?? '';
  for (const [topic, re] of RULES) {
    const m = re.exec(text);
    if (m) return { topic, because: `mentions “${m[0]}”` };
  }
  if (source && SHIPPING_SOURCES.has(source)) return { topic: 'shipping', because: 'from a shipping or satellite source' };
  return { topic: 'general', because: '' };
}

export const TOPIC_WORD: Record<Topic, string> = { sanctions: 'Sanctions', shipping: 'Shipping', conflict: 'Conflict', general: 'General news' };

const ORDER: Record<Topic, number> = { sanctions: 0, conflict: 1, shipping: 2, general: 3 };

/** World stories first (sanctions, then conflict, then shipping), keeping the order given inside each; general news only when asked. */
export function leadWithWorld<T extends { headline: string; source: string }>(items: readonly T[], withGeneral: boolean): (T & { match: TopicMatch })[] {
  return items
    .map((item, i) => ({ item: { ...item, match: topicOf(item.headline, item.source) }, i }))
    .filter((x) => withGeneral || x.item.match.topic !== 'general')
    .sort((a, b) => ORDER[a.item.match.topic] - ORDER[b.item.match.topic] || a.i - b.i)
    .map((x) => x.item);
}
