/**
 * The tug-of-war on Calls: each signal that points a way, as a dot pulling left (down) or right (up). Signals built from the
 * same kind of data move together, so they share a lane and the count that matters is lanes, not dots. Only signals the
 * board counts are drawn as counted: tested here, backed by research, or published. Ones tested here with no effect, and
 * background facts, never pull.
 */

export interface TugSignal {
  group: string;
  name: string;
  direction: number;
  status: 'proven' | 'supported' | 'published' | 'no_edge' | 'context';
  label?: string;
  shown?: string;
  display?: string;
  plain?: string;
  note?: string;
  source?: string;
  as_of?: string | null;
}

export interface Lane {
  group: string;
  down: TugSignal[];
  up: TugSignal[];
  /** Which way the lane leans on its own count: -1, 0 or 1. */
  lean: number;
}

const COUNTED: TugSignal['status'][] = ['proven', 'supported', 'published'];
const WEIGHT: Record<string, number> = { proven: 0, supported: 1, published: 2 };
const TIER_POINTS: Record<string, number> = { proven: 3, supported: 2, published: 1 };

export const STATUS_WORD: Record<TugSignal['status'], string> = {
  proven: 'Tested here: it has held up',
  supported: 'Backed by out-of-sample model',
  published: 'Published, not yet tested here',
  no_edge: 'Tested here: no effect found',
  context: 'Background',
};

/** One lane per group with a counted signal that points a way; lanes with the strongest testing first. */
export function lanes(signals: readonly TugSignal[] | null | undefined): Lane[] {
  const by = new Map<string, TugSignal[]>();
  for (const s of signals ?? []) {
    if (!COUNTED.includes(s.status) || !s.direction) continue;
    by.set(s.group, [...(by.get(s.group) ?? []), s]);
  }
  const rank = (l: Lane) => Math.min(...[...l.down, ...l.up].map((s) => WEIGHT[s.status] ?? 3));
  const points = (xs: readonly TugSignal[]) => xs.reduce((sum, s) => sum + (TIER_POINTS[s.status] ?? 0), 0);
  return [...by.entries()]
    .map(([group, list]) => {
      const ordered = [...list].sort((a, b) => (WEIGHT[a.status] ?? 3) - (WEIGHT[b.status] ?? 3));
      const down = ordered.filter((s) => s.direction < 0);
      const up = ordered.filter((s) => s.direction > 0);
      return { group, down, up, lean: Math.sign(points(up) - points(down)) };
    })
    .sort((a, b) => rank(a) - rank(b) || b.down.length + b.up.length - (a.down.length + a.up.length));
}

/** "4 kinds of data pull down, 1 pulls up and 1 is split." Says plainly when nothing pulls. */
export function tugSentence(rows: readonly Lane[]): string {
  if (rows.length === 0) return 'No counted signal points either way.';
  const down = rows.filter((r) => r.lean < 0).length;
  const up = rows.filter((r) => r.lean > 0).length;
  const split = rows.length - down - up;
  const parts: string[] = [];
  const say = (n: number, one: string, many: string) => {
    if (n > 0) parts.push(`${n} ${parts.length === 0 ? (n === 1 ? 'kind of data ' : 'kinds of data ') : ''}${n === 1 ? one : many}`);
  };
  say(down, 'pulls down', 'pull down');
  say(up, 'pulls up', 'pull up');
  say(split, 'is split', 'are split');
  return `${parts.length <= 1 ? parts[0] : `${parts.slice(0, -1).join(', ')} and ${parts[parts.length - 1]}`}.`;
}
