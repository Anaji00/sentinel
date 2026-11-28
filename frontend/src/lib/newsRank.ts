/**
 * Order stories by how widely they are carried, then how unusual they scored, then how new they are.
 * Carried widely is not confirmed: several feeds can repeat one wire report.
 */

export interface Ranked {
  also_reported_by: string[];
  anomaly_score: number;
  occurred_at: string;
}

const when = (s: string) => Date.parse(s) || 0;

export function rankStories<T extends Ranked>(rows: readonly T[]): T[] {
  return [...rows].sort(
    (a, b) => b.also_reported_by.length - a.also_reported_by.length || b.anomaly_score - a.anomaly_score || when(b.occurred_at) - when(a.occurred_at),
  );
}

export function carriedWords(others: readonly string[]): string | null {
  if (others.length === 0) return null;
  const named = others.slice(0, 3).join(', ');
  const rest = others.length > 3 ? ` and ${others.length - 3} more` : '';
  return `A similar headline is on ${others.length} other ${others.length === 1 ? 'feed' : 'feeds'}: ${named}${rest}. Feeds often repeat one report, so this is not confirmation.`;
}
