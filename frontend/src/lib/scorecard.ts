/** The rule scorecard and the 100/40 yardstick (shared/utils/rule_scorecard.py, shared/utils/yardstick.py) and their wording. */

export interface Grade {
  n: number;
  lift: number | null;
  verdict: string | null;
}

export interface RuleRow {
  name: string;
  kind: string;
  alerts_30d: number;
  alert_days: number;
  names_30d: number;
  standing: 'silent' | 'no_stock' | 'collecting' | 'ahead' | 'not_ahead';
  next_day: Grade | null;
  five_days: Grade | null;
}

/** One rule on trial (shared/utils/trial_progress.py). The count starts again when a change alters the rule's alerts. */
export interface Trial {
  rule_id: string;
  title: string;
  kind: 'link' | 'timing' | 'release' | 'price' | 'alarm';
  right_if: string;
  status: 'collecting' | 'watching' | 'paused' | 'passed' | 'failed' | 'too_rare';
  why: string;
  counts_from: string;
  restarts: number;
  last_restart: string | null;
  unrecorded_change: boolean;
  unsettled: boolean;
  failed_before: boolean;
  alerts: number;
  sessions: number;
  cap: number | null;
  sampled: number;
  checked: number;
  right: number;
  wrong: number;
  sample: number | null;
  load: { limit: number; median: number | null; sessions: number; needed: number } | null;
  reading: { alerts?: number; days?: number; one_sided?: number; events?: number; complete?: boolean } | null;
}

export interface Scorecard {
  generated_at: string;
  graded_on: string | null;
  rules: RuleRow[];
  /** Null when they could not be read; absent on an older server. */
  trials?: Trial[] | null;
}

export interface Yardstick {
  since: string;
  net_size: number;
  replay_beta: number;
  sessions: number;
  skipped: number;
  readable_after: number;
  account: number | null;
  spy: number | null;
  matched: number | null;
  replay_matched: number | null;
  over_matched: number | null;
  over_replay_matched: number | null;
  last_day: string | null;
  /** The third benchmark: the S&P 500 times the beta the account was expected to carry over each interval. Absent on an older server. */
  expected_beta?: number | null;
  beta_sessions?: number;
  beta_missing?: number;
  beta_matched?: number | null;
  /** The account over the same intervals as `beta_matched`; compare against this, not `account`. */
  beta_account?: number | null;
  over_beta_matched?: number | null;
  /** Intervals using an S&P 500 reading filled in afterwards rather than taken with the account read. */
  spy_approximate?: number;
}

/** None of these says a rule makes money: a grade is about the size of the move that followed, never its direction. */
export const STANDING_WORDS: Record<RuleRow['standing'], string> = {
  ahead: 'Bigger moves followed than after the stock’s own news',
  not_ahead: 'No bigger moves than after the stock’s own news',
  collecting: 'Not enough alerts yet to judge',
  silent: 'No alerts in 30 days',
  no_stock: 'No stock, so prices cannot judge it',
};

export const TRIAL_WORDS: Record<Trial['status'], string> = {
  collecting: 'Collecting evidence',
  watching: 'Watching, no deadline',
  paused: 'Paused',
  passed: 'Passed',
  failed: 'Failed, should be switched off',
  too_rare: 'Too rare to judge',
};

/** How far a trial is through the evidence it needs. */
export function trialEvidence(t: Trial): string {
  const r = t.reading;
  switch (t.kind) {
    case 'link':
      return `${t.sampled} of ${t.sample ?? 0} alerts, ${t.checked} checked, ${t.right} right`;
    case 'alarm':
      return `${t.alerts} alert(s), ${t.checked} checked, ${t.wrong} false`;
    case 'price':
      return r ? `${r.alerts ?? 0} of 50 graded alerts, ${r.days ?? 0} of 10 days` : 'Not read yet';
    case 'timing':
      return r ? `${r.days ?? 0} of 10 nights, ${r.one_sided ?? 0} of 20 matches on one side` : 'Not read yet';
    case 'release':
      return r ? `${r.events ?? 0} of 4 market days` : 'Not read yet';
  }
}

export const liftWords = (g: Grade | null): string =>
  g === null || g.lift === null || !Number.isFinite(g.lift) ? 'n/a' : `${g.lift.toFixed(2)}x (${g.n})`;

export const yardstickNote = (y: Pick<Yardstick, 'sessions' | 'readable_after'>): string =>
  y.sessions <= 0
    ? 'No day at the new sizes has been recorded yet.'
    : y.sessions < y.readable_after
      ? `${y.sessions} day(s) so far. Far too few to tell skill from luck; about ${y.readable_after} are a bare minimum.`
      : `${y.sessions} days recorded.`;
