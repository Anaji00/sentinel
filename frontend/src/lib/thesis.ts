/**
 * The bull and bear case for a stock (GET and POST /stocks/{ticker}/thesis),
 * written on request by the local model from facts the platform holds. A model
 * call takes a minute or more, so the page asks once and then polls.
 */

export interface ThesisSource {
  id: string;
  text: string;
}

export interface ThesisPoint {
  point: string;
  sources: ThesisSource[];
}

const DATED_FACT = /(?:News|Unusual activity) on (\d{4}-\d{2}-\d{2})/;

/** The days named by the dated facts a point rests on, oldest first. Price and rank facts carry no day. */
export function pointDates(p: ThesisPoint): string[] {
  return [...new Set(p.sources.map((s) => DATED_FACT.exec(s.text)?.[1]).filter((d): d is string => !!d))].sort();
}

export interface ThesisPin {
  i: number;
  side: 'for' | 'against';
  date: string;
  text: string;
}

/** Each dated point placed on the daily bar of its day, or the last session before it (at most four days back). */
export function thesisPins(state: ThesisState | undefined, bars: readonly { ts: string }[]): ThesisPin[] {
  if (state?.status !== 'ready') return [];
  const days = bars.map((b) => b.ts.slice(0, 10));
  const out: ThesisPin[] = [];
  const add = (side: ThesisPin['side'], points: ThesisPoint[]) => {
    for (const p of points) {
      for (const date of pointDates(p)) {
        let i = days.length - 1;
        while (i >= 0 && days[i] > date) i -= 1;
        if (i < 0 || Date.parse(date) - Date.parse(days[i]) > 4 * 86_400_000) continue;
        out.push({ i, side, date, text: p.point });
      }
    }
  };
  add('for', state.bull);
  add('against', state.bear);
  return out;
}

export type ThesisStatus = 'none' | 'pending' | 'ready' | 'failed' | 'busy' | 'limited';

export interface ThesisState {
  ticker: string;
  status: ThesisStatus;
  message: string;
  generated_at: string | null;
  model: string | null;
  bull: ThesisPoint[];
  bear: ThesisPoint[];
  would_change_it: string;
  facts_used: number;
  disclaimer: string;
}

export const PENDING_POLL_MS = 4000;

export const thesisKey = (ticker: string): string => `/stocks/${encodeURIComponent(ticker)}/thesis`;

/** Poll while it is being written, and only then. */
export const thesisRefresh = (state: ThesisState | undefined): number =>
  state?.status === 'pending' ? PENDING_POLL_MS : 0;

/** Whether the button should be offered: nothing there, or the last try did not produce one. */
export const canAsk = (state: ThesisState | undefined): boolean =>
  !state || state.status === 'none' || state.status === 'failed' || state.status === 'busy';
