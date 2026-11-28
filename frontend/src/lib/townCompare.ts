/**
 * Two police departments side by side on Watchlight, with the same measures in the same words, and the picture someone can
 * save to share one of them. A department that has been surveyed less can look less watched, so the comparison says so, and
 * "none on record" is never worded as "none".
 */

import { formatNumber } from './format';
import type { VerdictCard, VerdictPortal } from './watchlight';

export interface Side {
  card: VerdictCard & { state?: string; technologies?: { technology: string }[] };
  portal?: VerdictPortal | null;
}

export interface CompareRow {
  label: string;
  a: string;
  b: string;
}

const n = (v: unknown): v is number => typeof v === 'number' && Number.isFinite(v);
const count = (v: unknown, missing: string) => (n(v) ? formatNumber(v, { decimals: 0 }) : missing);

function facts({ card, portal }: Side): string[] {
  const shared = portal?.shared_with?.length;
  return [
    count(card.technologies?.length, 'not on record'),
    count(card.nearby_devices?.ALPR, 'none mapped'),
    shared ? formatNumber(shared, { decimals: 0 }) : 'no sharing list published',
    shared ? count(portal?.out_of_state_share, 'not stated') : 'not known',
    card.oversight ? 'applies' : 'none on record',
  ];
}

const LABELS = ['Kinds of surveillance documented', 'Plate readers mapped nearby', 'Agencies that can search its plate data', 'Of those, in other states', 'Local oversight law'];

export function compareRows(a: Side, b: Side): CompareRow[] {
  const [x, y] = [facts(a), facts(b)];
  return LABELS.map((label, i) => ({ label, a: x[i], b: y[i] }));
}

/** Said whenever the two have been documented to different depths. */
export function coverageNote(a: Side, b: Side): string {
  const uneven = !!a.portal?.shared_with?.length !== !!b.portal?.shared_with?.length || Math.abs((a.card.technologies?.length ?? 0) - (b.card.technologies?.length ?? 0)) >= 3;
  return uneven
    ? 'These two have been documented to different depths. A place with less on record may only have been looked at less, not be watched less.'
    : 'These figures are what public records and volunteers have documented, not everything that exists.';
}

/** Breaks text into lines no wider than `width`, using the caller's measure. A single long word gets its own line. */
export function wrapText(text: string, width: number, measure: (s: string) => number): string[] {
  const lines: string[] = [];
  let line = '';
  for (const word of text.split(/\s+/).filter(Boolean)) {
    const next = line ? `${line} ${word}` : word;
    if (line && measure(next) > width) {
      lines.push(line);
      line = word;
    } else line = next;
  }
  if (line) lines.push(line);
  return lines;
}

export interface ShareText {
  title: string;
  claim: string;
  detail: string;
  /** The caveats and sources travel with the picture, because it will be seen without the page. */
  footnote: string;
}

export function shareText(agency: string, claim: string, detail: string, day: string): ShareText {
  return {
    title: agency,
    claim,
    detail,
    footnote: `From public records and volunteer surveys as of ${day}: EFF Atlas of Surveillance, OpenStreetMap and DeFlock mappers, EyesOnFlock. It shows what has been documented, not everything that exists. Watchlight, Sentinel.`,
  };
}

export const fileName = (agency: string, day: string): string => `watchlight-${agency.toLowerCase().replace(/[^a-z0-9]+/g, '-').replace(/^-|-$/g, '').slice(0, 60)}-${day}.png`;
