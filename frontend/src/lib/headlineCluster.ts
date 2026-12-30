/**
 * Client-side headline deduplication and outlet clustering ("12 outlets, 1 event").
 *
 * Groups near-identical wire/RSS/Alpaca stories within a configurable window using
 * normalized token Jaccard similarity so feeds surface one lead story with an
 * expandable outlet strip instead of repeating the same wire item.
 */

export interface ClusterableHeadline {
  id: string;
  title: string;
  source?: string | null;
  published_at?: string | null;
  url?: string | null;
}

export interface HeadlineCluster<T extends ClusterableHeadline = ClusterableHeadline> {
  lead: T;
  items: T[];
  outlets: string[];
  firstSeenAt: string | null;
}

const STOPWORDS = new Set([
  'a', 'an', 'and', 'are', 'as', 'at', 'be', 'by', 'for', 'from', 'has', 'have',
  'in', 'is', 'it', 'its', 'of', 'on', 'or', 'that', 'the', 'to', 'was', 'were',
  'will', 'with', 'after', 'amid', 'over', 'says', 'say', 'new', 'update',
]);

export function headlineTokens(title: string): Set<string> {
  const words = title
    .toLowerCase()
    .replace(/[^a-z0-9\s]/g, ' ')
    .split(/\s+/)
    .filter((w) => w.length >= 3 && !STOPWORDS.has(w));
  return new Set(words);
}

export function jaccardSimilarity(a: Set<string>, b: Set<string>): number {
  if (a.size === 0 || b.size === 0) return 0;
  let shared = 0;
  for (const w of a) {
    if (b.has(w)) shared += 1;
  }
  const union = a.size + b.size - shared;
  return union > 0 ? shared / union : 0;
}

function parseMs(ts?: string | null): number | null {
  if (!ts) return null;
  const ms = Date.parse(ts);
  return Number.isFinite(ms) ? ms : null;
}

/**
 * Group similar headlines published within `windowHours` (default 24h) and with
 * token Jaccard similarity >= `threshold` (default 0.5). Preserves input order of leads.
 */
export function clusterHeadlines<T extends ClusterableHeadline>(
  items: readonly T[],
  options: { threshold?: number; windowHours?: number } = {},
): HeadlineCluster<T>[] {
  const threshold = options.threshold ?? 0.5;
  const windowMs = (options.windowHours ?? 24) * 3600 * 1000;
  const clusters: Array<{
    lead: T;
    leadTokens: Set<string>;
    leadMs: number | null;
    items: T[];
  }> = [];

  for (const item of items) {
    const tokens = headlineTokens(item.title || '');
    const ms = parseMs(item.published_at);
    let matched: (typeof clusters)[number] | null = null;

    for (const c of clusters) {
      if (ms !== null && c.leadMs !== null && Math.abs(ms - c.leadMs) > windowMs) {
        continue;
      }
      if (jaccardSimilarity(tokens, c.leadTokens) >= threshold) {
        matched = c;
        break;
      }
    }

    if (matched) {
      matched.items.push(item);
    } else {
      clusters.push({ lead: item, leadTokens: tokens, leadMs: ms, items: [item] });
    }
  }

  return clusters.map((c) => {
    const outletSet = new Set<string>();
    let earliestMs: number | null = null;
    let earliestIso: string | null = null;
    for (const it of c.items) {
      const src = (it.source ?? '').trim();
      if (src) outletSet.add(src);
      const t = parseMs(it.published_at);
      if (t !== null && (earliestMs === null || t < earliestMs)) {
        earliestMs = t;
        earliestIso = it.published_at ?? null;
      }
    }
    return {
      lead: c.lead,
      items: c.items,
      outlets: [...outletSet],
      firstSeenAt: earliestIso ?? c.lead.published_at ?? null,
    };
  });
}
