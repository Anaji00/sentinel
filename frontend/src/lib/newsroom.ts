/**
 * One desk per AI analyst: its graded record added up across the topics it is scored on. These are small models, so they
 * get names for what they watch, no faces, and no verdict until enough calls have been graded.
 */

export interface Scorecard {
  agent_name: string;
  predictions_made: number | null;
  predictions_correct: number | null;
  predictions_wrong: number | null;
  standing?: string | null;
}

export interface Desk {
  agent: string;
  graded: number;
  right: number;
  topics: number;
}

/** Fewer graded calls than this says nothing about an analyst. */
export const MIN_GRADED = 20;

export function desks(cards: readonly Scorecard[] | null | undefined): Desk[] {
  const by = new Map<string, Desk>();
  for (const c of cards ?? []) {
    const d = by.get(c.agent_name) ?? { agent: c.agent_name, graded: 0, right: 0, topics: 0 };
    const right = c.predictions_correct ?? 0;
    d.graded += right + (c.predictions_wrong ?? 0);
    d.right += right;
    d.topics += 1;
    by.set(c.agent_name, d);
  }
  return [...by.values()].sort((a, b) => b.graded - a.graded || a.agent.localeCompare(b.agent));
}

export function recordWords(d: Desk): string {
  if (d.graded === 0) return 'No graded calls yet.';
  const lead = `Right on ${d.right} of ${d.graded} graded call${d.graded === 1 ? '' : 's'}`;
  return d.graded < MIN_GRADED ? `${lead}. Too few to judge.` : `${lead} (${Math.round((d.right / d.graded) * 100)}%).`;
}

export interface ConsensusBrief {
  summary?: string | null;
  contradictions?: number | null;
}

/** The backend's summary when no agent is proven enough to count (shared/utils/agent_standing.py). */
export const isRecordOnly = (c: ConsensusBrief | null | undefined): boolean => /record-only/i.test(c?.summary ?? '');

/**
 * Whether there is a combined view, in a sentence. With every analyst record-only there is none, so a count of zero
 * disagreements must not read as agreement.
 */
export function consensusLine(c: ConsensusBrief | null | undefined): string {
  if (!c) return 'No combined view is published yet.';
  if (isRecordOnly(c)) return 'There is no combined view: every analyst is record-only until it passes its test. Their calls are stored and graded, and move nothing.';
  if (c.contradictions == null) return 'Whether the analysts disagree is not reported just now.';
  return c.contradictions === 0 ? 'No two analysts disagree right now.' : `The analysts disagree on ${c.contradictions} call${c.contradictions === 1 ? '' : 's'} right now.`;
}

/** "single-agent only: CVX, NVDA" explained: those names rest on one analyst, so nothing has checked them. */
export function consensusDetail(summary: string | null | undefined): string {
  const s = (summary ?? '').trim();
  const m = /single-agent only:\s*(.+)$/i.exec(s);
  if (!m) return s;
  const rest = s.slice(0, m.index).replace(/[;,.\s]+$/, '');
  const lone = `Only one analyst has looked at ${m[1].replace(/[.\s]+$/, '')}, so no second analyst has checked those.`;
  return rest ? `${rest}. ${lone}` : lone;
}
