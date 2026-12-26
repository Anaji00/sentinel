/** Sources behind a stock-page section that are frozen or read only in part (GET /stocks/source-gaps), as one sentence each. */

import { formatNumber } from './format';

export interface SectionGaps {
  recorded: number;
  frozen: { source: string; newest_item_age_days: number | null }[];
  /** Feeds in the daily source report with nothing new for too long; a null age is nothing in 60 days. */
  late?: { source: string; newest_item_age_days: number | null }[];
  partly_read: { source: string; read: number | null; total: number | null }[];
}
export interface SourceGapsResponse {
  /** False when the daily source report could not be read, or holds nothing yet. */
  report?: boolean;
  sections: Partial<Record<GapSection, SectionGaps>>;
}
/** The two live ones, then the page sections of the daily report (STOCK_SECTIONS in shared/utils/source_report.py). */
export type GapSection =
  | 'news'
  | 'options'
  | 'What happened around each move'
  | 'News'
  | 'What the company filed'
  | 'The numbers'
  | 'What changed'
  | 'Options & Short Positioning'
  | 'On record'
  | 'Alternative data'
  | 'Public data';

const n = (v: number) => formatNumber(v, { decimals: 0 });

/** Empty when every recorded source is whole and current. No record at all is said once, by the live check under What changed. */
export function gapLines(g: SectionGaps | null | undefined): string[] {
  if (!g) return [];
  if (g.recorded === 0) return g.late ? [] : ['No source has reported how much it read, so a missing item here may not mean nothing happened.'];
  const out: string[] = [];
  if (g.frozen.length > 0) {
    const names = g.frozen.map((f) => (f.newest_item_age_days != null ? `${f.source} (${n(f.newest_item_age_days)} days)` : f.source));
    out.push(`Frozen: ${names.join(', ')}. ${names.length === 1 ? 'This source answers' : 'These sources answer'} with nothing new, so stories from ${names.length === 1 ? 'it' : 'them'} are missing here.`);
  }
  for (const f of g.late ?? []) {
    const age = f.newest_item_age_days;
    out.push(`Nothing new from ${f.source} for ${age != null ? `${n(age)} days` : 'over 60 days'}, so this section may be out of date.`);
  }
  for (const p of g.partly_read) {
    out.push(p.read != null && p.total != null ? `Read in part: ${p.source}, ${n(p.read)} of ${n(p.total)}.` : `Read in part: ${p.source}.`);
  }
  return out;
}

/** Every source with a gap, once each, across all the sections of the stock page. */
export function unreadSources(r: SourceGapsResponse | null | undefined): { source: string; why: string }[] {
  const out = new Map<string, string>();
  for (const g of Object.values(r?.sections ?? {})) {
    if (!g) continue;
    for (const f of [...g.frozen, ...(g.late ?? [])]) {
      if (!out.has(f.source)) out.set(f.source, f.newest_item_age_days != null ? `Nothing new for ${n(f.newest_item_age_days)} days` : 'Nothing new for a long time');
    }
    for (const p of g.partly_read) {
      if (!out.has(p.source)) out.set(p.source, p.read != null && p.total != null ? `Read in part: ${n(p.read)} of ${n(p.total)}` : 'Read in part');
    }
  }
  return [...out].map(([source, why]) => ({ source, why }));
}
