/** Reading pattern findings and the daily Pattern Digest (services/pattern-runner), which arrive on /correlations with every other alert. */

import type { AlertRecord, AlertSupport } from './alertEvidence';

export interface PatternAlert {
  correlation_id: string;
  rule_name: string;
  detected_at: string;
  description: string;
  tags?: string[] | null;
  /** Sent only by a server that includes them; the card does without. */
  summary_headline?: string | null;
  primary_entity_id?: string | null;
  support?: AlertSupport | null;
  record?: AlertRecord | null;
}

const PREFIX = 'Pattern: ';

export const isDigest = (c: { rule_name?: string; tags?: string[] | null }): boolean => c.rule_name === 'Pattern Digest' || (c.tags ?? []).includes('pattern_digest');

/** A pattern finding or the digest of them. */
export const isPattern = (c: { rule_name?: string; tags?: string[] | null }): boolean =>
  isDigest(c) || Boolean(c.rule_name?.startsWith(PREFIX)) || (c.tags ?? []).includes('pattern');

export const patternTitle = (rule: string): string => (rule.startsWith(PREFIX) ? rule.slice(PREFIX.length) : rule);

const lines = (text: string | null | undefined): string[] => (text ?? '').split('\n').map((l) => l.trim()).filter(Boolean);

/** A finding's description is its likely cause, then one line for each check still to come. */
export function patternLines(description: string | null | undefined): { cause: string[]; checks: string[] } {
  const all = lines(description);
  const isCheck = (l: string) => l.startsWith('Will check after ');
  return { cause: all.filter((l) => !isCheck(l)), checks: all.filter(isCheck) };
}

export interface Digest {
  intro: string[];
  found: string[];
  dueNote: string | null;
  due: string[];
}

/** The digest body: a count line, the findings as "- " lines, then, when any came due, a heading and its "- " lines. */
export function digestParts(description: string | null | undefined): Digest {
  const out: Digest = { intro: [], found: [], dueNote: null, due: [] };
  for (const line of lines(description)) {
    if (line.startsWith('Checks that came due')) out.dueNote = line.replace(/:$/, '');
    else if (line.startsWith('- ')) (out.dueNote ? out.due : out.found).push(line.slice(2));
    else out.intro.push(line);
  }
  return out;
}

/** The newest digest apart from the findings, both newest first; older digests are kept for one tap away. */
export function splitPatterns<T extends PatternAlert>(alerts: readonly T[]): { digest: T | null; older: T[]; findings: T[] } {
  const newest = [...alerts].sort((a, b) => b.detected_at.localeCompare(a.detected_at));
  const digests = newest.filter(isDigest);
  return { digest: digests[0] ?? null, older: digests.slice(1), findings: newest.filter((a) => !isDigest(a)) };
}
