/** The AI book's report (services/agents/ai_book_job.py) and the words the panel puts on it. */

export interface AiSummary {
  sessions: number;
  total: number;
  sharpe: number | null;
  beta: number | null;
  alpha_daily: number | null;
  alpha_t: number | null;
  spy_total: number | null;
}

export interface AiPick {
  ticker: string;
  votes: number;
  weight: number;
}

export interface AiBlock {
  rows: { day: string }[];
  net: AiSummary;
  gross: AiSummary;
}

export interface AiBookReport {
  generated_at: string | null;
  judge_after?: number;
  calls_used?: number;
  voters?: Record<string, number>;
  first_record?: string | null;
  missed_sessions?: string[];
  replay?: AiBlock;
  forward?: { ai: AiBlock; current_picks: AiBlock };
  holds?: { formed: string; long: AiPick[]; short: AiPick[] };
}

export const signedPct = (x: number | null | undefined): string =>
  x === null || x === undefined || !Number.isFinite(x) ? 'n/a' : `${x > 0 ? '+' : ''}${(x * 100).toFixed(1)}%`;

/** How far the judged forward record has got. Nothing is judged before the last session. */
export function recordWords(sessions: number, judgeAfter: number): string {
  if (sessions <= 0) return `No full day recorded yet. It is judged once, after ${judgeAfter} recorded days.`;
  if (sessions < judgeAfter) return `${sessions} of ${judgeAfter} days recorded. Too early to judge.`;
  return `${sessions} days recorded. The one judgement, set in advance, is due.`;
}

export const voterName = (id: string): string => id.replace(/_/g, ' ');
