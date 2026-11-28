/**
 * A stock beside the stocks that usually move with it, all starting from zero on the same first day, so a break from the
 * group stands out. Lines are matched by date; a day one stock has no bar is left as a gap for it, never filled in.
 */

export interface DatedClose {
  ts: string;
  close: number;
}

export interface PeerLine {
  ticker: string;
  /** Percent from the first shared day, one entry per day on the axis; null where that stock has no bar. */
  values: (number | null)[];
}

export interface PeerChart {
  days: string[];
  lines: PeerLine[];
}

/** The first series is the stock itself and sets the days. Peers with no bar on the first day are left out. */
export function rebase(series: readonly { ticker: string; bars: readonly DatedClose[] }[]): PeerChart | null {
  const [main, ...rest] = series;
  if (!main || main.bars.length < 2) return null;
  const days = main.bars.map((b) => b.ts.slice(0, 10));
  const line = (s: { ticker: string; bars: readonly DatedClose[] }): PeerLine | null => {
    const by = new Map(s.bars.map((b) => [b.ts.slice(0, 10), b.close]));
    const base = by.get(days[0]);
    if (!base || base <= 0) return null;
    return { ticker: s.ticker, values: days.map((d) => (by.has(d) ? ((by.get(d) as number) / base - 1) * 100 : null)) };
  };
  const own = line(main);
  if (!own) return null;
  return { days, lines: [own, ...rest.map(line).filter((l): l is PeerLine => l !== null)] };
}

const lastOf = (v: (number | null)[]) => [...v].reverse().find((x): x is number => x != null) ?? null;

/** Where the stock ended against the middle of its peers. Null with no peers to compare. */
export function breakSentence(chart: PeerChart): string | null {
  const [own, ...peers] = chart.lines;
  const mine = lastOf(own.values);
  const theirs = peers.map((p) => lastOf(p.values)).filter((x): x is number => x != null).sort((a, b) => a - b);
  if (mine == null || theirs.length === 0) return null;
  const mid = theirs.length % 2 ? theirs[(theirs.length - 1) / 2] : (theirs[theirs.length / 2 - 1] + theirs[theirs.length / 2]) / 2;
  const gap = mine - mid;
  const move = (v: number) => `${v >= 0 ? 'up' : 'down'} ${Math.abs(v).toFixed(1)}%`;
  return `Since the first day shown, ${own.ticker} is ${move(mine)} and the middle of its ${theirs.length} closest peer${theirs.length === 1 ? ' is' : 's is'} ${move(mid)}, a gap of ${Math.abs(gap).toFixed(1)} points.`;
}
