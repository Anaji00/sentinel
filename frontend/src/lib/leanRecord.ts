/** What the stock page may say about its own positive or negative lean (GET /intel/stock-lean/record, shared/utils/lean_record.py). */

export interface LeanRecord {
  status: 'collecting' | 'right' | 'wrong' | 'no_edge';
  /** Sessions with a graded lean. */
  days: number;
  days_needed: number;
  sessions_held: number;
  /** Sessions with a stored lean, graded or not. */
  days_stored: number;
  stocks: number;
  /** Only once the read is due. */
  mean_pct?: number;
}

/** No figure before the read is due: a half-finished count reads as a result. */
export function leanRecordWords(r: LeanRecord | null | undefined): string {
  if (!r) return 'Whether this lean has been right is not known.';
  const by = `over the next ${r.sessions_held} sessions`;
  if (r.status === 'right' && r.mean_pct != null) {
    return `In ${r.days_needed} sessions of leans, it beat the average large stock by ${r.mean_pct.toFixed(2)}% ${by}, before costs.`;
  }
  if (r.status === 'wrong') return `In ${r.days_needed} sessions of leans, it has pointed the wrong way ${by}.`;
  if (r.status === 'no_edge') return `In ${r.days_needed} sessions of leans, it did no better than chance ${by}.`;
  return `Not proven: ${r.days_stored} ${r.days_stored === 1 ? 'session' : 'sessions'} stored, judged at ${r.days_needed}.`;
}
