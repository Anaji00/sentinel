/**
 * The pure parts of "Replay my month" on Today: the gap between the model portfolio and the S&P 500 day by day, the
 * sentence for whichever day is picked, the days with filled orders, and the shapes of the chart. The sentences are fixed
 * patterns filled from the figures, so they cannot say anything the figures do not.
 */

export interface NavPoint {
  day: string;
  nav: number;
  spy_nav: number;
}

export interface BookOrder {
  decided_on?: string;
  reason?: string | null;
  ticker: string;
  action: string;
  kind: string;
  fill_day?: string | null;
}

export interface FillDay {
  /** The index of the day on the chart. */
  index: number;
  day: string;
  count: number;
  rebalance: boolean;
  orders: BookOrder[];
}

/** The portfolio minus the S&P 500, in percentage points of return since the start. */
export const gapPoints = (p: NavPoint): number => (p.nav - p.spy_nav) * 100;

const points = (v: number): string => `${Math.abs(v).toFixed(2)} points`;
const side = (v: number): string => (v >= 0 ? 'ahead of' : 'behind');

/** The days on the chart that had orders filled, oldest first. Orders filled on a day not on the chart are left out. */
export function fillDays(nav: readonly NavPoint[], orders: readonly BookOrder[] | null | undefined): FillDay[] {
  const at = new Map(nav.map((p, i) => [p.day.slice(0, 10), i]));
  const out = new Map<string, FillDay>();
  for (const o of orders ?? []) {
    const day = o.fill_day?.slice(0, 10);
    const index = day ? at.get(day) : undefined;
    if (!day || index === undefined) continue;
    const there = out.get(day) ?? { index, day, count: 0, rebalance: false, orders: [] };
    there.count += 1;
    there.rebalance = there.rebalance || o.kind === 'rebalance';
    there.orders.push(o);
    out.set(day, there);
  }
  return [...out.values()].sort((a, b) => a.index - b.index);
}

/** The index of the day furthest behind (or, if never behind, furthest ahead). Null with no days. */
export function widestGapIndex(nav: readonly NavPoint[]): number | null {
  if (nav.length === 0) return null;
  const gaps = nav.map(gapPoints);
  // Reduced, not spread: spreading a very long list overflows the call stack.
  const behind = gaps.reduce((a, b) => Math.min(a, b), Infinity);
  return gaps.indexOf(behind < 0 ? behind : gaps.reduce((a, b) => Math.max(a, b), -Infinity));
}

/** The index of the day whose gap moved most from the day before. Null with fewer than two days. */
export function biggestSwingIndex(nav: readonly NavPoint[]): number | null {
  let best: number | null = null;
  let size = 0;
  for (let i = 1; i < nav.length; i++) {
    const d = Math.abs(gapPoints(nav[i]) - gapPoints(nav[i - 1]));
    if (d > size) {
      size = d;
      best = i;
    }
  }
  return best;
}

/** The headline with nothing picked: where the portfolio stands against the S&P 500 since the start. */
export function standingSentence(nav: readonly NavPoint[]): string {
  const last = nav[nav.length - 1];
  if (!last) return 'The model portfolio has no results yet.';
  const g = gapPoints(last);
  if (Math.abs(g) < 0.005) return 'The model portfolio is level with the S&P 500 since it began.';
  return `The model portfolio is ${points(g)} ${side(g)} the S&P 500 since it began.`;
}

/**
 * The headline for one day: where the gap stood, how the day moved it, and whether it was the widest gap, the biggest swing
 * or a day with orders. `day` turns an ISO date into words.
 */
export function daySentence(nav: readonly NavPoint[], index: number, fills: readonly FillDay[], day: (iso: string) => string): string {
  const p = nav[index];
  if (!p) return standingSentence(nav);
  const g = gapPoints(p);
  const parts = [`On ${day(p.day)} it was ${Math.abs(g) < 0.005 ? 'level with' : `${points(g)} ${side(g)}`} the S&P 500.`];
  if (index > 0) {
    const moved = g - gapPoints(nav[index - 1]);
    parts.push(Math.abs(moved) < 0.005 ? 'That day did not change the gap.' : `That day it ${moved > 0 ? 'gained' : 'lost'} ${points(moved)} against the index.`);
  } else {
    parts.push('That was its first day.');
  }
  if (nav.length > 2 && index === widestGapIndex(nav)) parts.push('That was its widest gap.');
  else if (nav.length > 2 && index === biggestSwingIndex(nav)) parts.push('That was its biggest one-day swing.');
  const f = fills.find((x) => x.index === index);
  if (f) parts.push(`${f.count} order${f.count === 1 ? '' : 's'} filled${f.rebalance ? ' in a rebalance' : ''}.`);
  return parts.join(' ');
}

export interface ChartShape {
  x: number[];
  book: number[];
  spy: number[];
}

/** Positions for both lines inside a width by height box, with a little room above and below. */
export function chartShape(nav: readonly NavPoint[], width: number, height: number, pad = 10): ChartShape {
  const all = nav.flatMap((n) => [n.nav, n.spy_nav]);
  const lo = all.length ? all.reduce((a, b) => Math.min(a, b)) : 0;
  const hi = all.length ? all.reduce((a, b) => Math.max(a, b)) : 1;
  const y = (v: number) => height - pad - ((v - lo) / (hi - lo || 1)) * (height - pad * 2);
  return {
    x: nav.map((_, i) => (nav.length > 1 ? (i / (nav.length - 1)) * width : width / 2)),
    book: nav.map((n) => y(n.nav)),
    spy: nav.map((n) => y(n.spy_nav)),
  };
}

export interface GapPiece {
  points: string;
  ahead: boolean;
}

/**
 * The shaded gap as one four-cornered piece per day step, up to day `upTo`. Where the lines cross inside a step the step is
 * split at the crossing, so no piece is coloured for the wrong side.
 */
export function gapPieces(nav: readonly NavPoint[], shape: ChartShape, upTo: number): GapPiece[] {
  const out: GapPiece[] = [];
  const f = (v: number) => v.toFixed(1);
  for (let i = 1; i <= Math.min(upTo, nav.length - 1); i++) {
    const a = gapPoints(nav[i - 1]);
    const b = gapPoints(nav[i]);
    const [x0, x1] = [shape.x[i - 1], shape.x[i]];
    if (a * b < 0) {
      const t = a / (a - b);
      const xc = x0 + (x1 - x0) * t;
      const yc = shape.book[i - 1] + (shape.book[i] - shape.book[i - 1]) * t;
      out.push({ points: `${f(x0)},${f(shape.book[i - 1])} ${f(xc)},${f(yc)} ${f(x0)},${f(shape.spy[i - 1])}`, ahead: a > 0 });
      out.push({ points: `${f(xc)},${f(yc)} ${f(x1)},${f(shape.book[i])} ${f(x1)},${f(shape.spy[i])}`, ahead: b > 0 });
    } else {
      out.push({
        points: `${f(x0)},${f(shape.book[i - 1])} ${f(x1)},${f(shape.book[i])} ${f(x1)},${f(shape.spy[i])} ${f(x0)},${f(shape.spy[i - 1])}`,
        ahead: a + b >= 0,
      });
    }
  }
  return out;
}

/** The day nearest to a position across the chart, where 0 is the left edge and 1 the right. */
export function indexAt(fraction: number, count: number): number {
  if (count <= 1) return 0;
  return Math.round(Math.min(1, Math.max(0, fraction)) * (count - 1));
}

/**
 * What the model portfolio holds, in a sentence. It is separate from the practice account, which places paper orders and can hold stocks
 * while this one is empty. When the monthly model fails its evidence checks the engine closes every
 * pick and says so on the orders (FLAT_REASON in services/agents/portfolio_engine.py), so an empty book gives that reason.
 */
export function holdingWords(longs: number, shorts: number, orders: BookOrder[] | undefined, next: number | null | undefined): string {
  if (longs + shorts > 0) {
    return `It holds ${longs} buys and ${shorts} shorts on top of an S&P 500 core${next != null ? `, and chooses again in ${next} trading days` : ''}.`;
  }
  const closing = (orders ?? []).filter((o) => o.reason?.includes('no longer passes its evidence gates'));
  if (!closing.length) return 'It holds only the S&P 500 core, with no picks of its own.';
  const day = closing.map((o) => o.decided_on ?? '').sort().at(-1);
  const on = day ? ` on ${new Date(`${day.slice(0, 10)}T00:00:00Z`).toLocaleDateString('en-GB', { day: 'numeric', month: 'long', timeZone: 'UTC' })}` : '';
  // Passing again is not enough: between scheduled dates the engine only trims a book, so an empty one stays empty until the next.
  const again = next ? `, and chooses again in ${next} trading days if the model passes then` : ', and chooses again on its next scheduled date if the model passes then';
  return `The monthly model failed one of its nightly evidence checks${on}, so this portfolio closed all its picks. It holds only the S&P 500 for now${again}.`;
}
