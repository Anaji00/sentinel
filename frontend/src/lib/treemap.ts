/**
 * Block-map layout: rectangles whose areas are proportional to a size, kept as close to square as they will go (the
 * "squarified" method). Pure geometry, so it is tested without a screen.
 */

export interface Sized {
  key: string;
  size: number;
}

export interface Rect<T> {
  item: T;
  x: number;
  y: number;
  w: number;
  h: number;
}

/** The worst aspect ratio in a row of areas laid along a side of length `side`. */
function worst(areas: number[], side: number): number {
  const sum = areas.reduce((a, b) => a + b, 0);
  const max = Math.max(...areas);
  const min = Math.min(...areas);
  return Math.max((side * side * max) / (sum * sum), (sum * sum) / (side * side * min));
}

/** Items with no positive size are left out. Largest first, filling the box from the top left. */
export function squarify<T extends Sized>(items: readonly T[], width: number, height: number): Rect<T>[] {
  const live = items.filter((i) => Number.isFinite(i.size) && i.size > 0).sort((a, b) => b.size - a.size);
  const total = live.reduce((a, b) => a + b.size, 0);
  if (live.length === 0 || width <= 0 || height <= 0 || total <= 0) return [];
  const scale = (width * height) / total;
  const out: Rect<T>[] = [];
  let x = 0;
  let y = 0;
  let w = width;
  let h = height;
  let i = 0;
  while (i < live.length) {
    const side = Math.min(w, h);
    const row = [live[i]];
    let areas = [live[i].size * scale];
    let j = i + 1;
    // Keep adding while the row's blocks get squarer.
    while (j < live.length) {
      const next = [...areas, live[j].size * scale];
      if (worst(next, side) > worst(areas, side)) break;
      areas = next;
      row.push(live[j]);
      j += 1;
    }
    const sum = areas.reduce((a, b) => a + b, 0);
    if (w >= h) {
      // A column down the left edge.
      const cw = sum / h;
      let cy = y;
      row.forEach((item, k) => {
        const ch = areas[k] / cw;
        out.push({ item, x, y: cy, w: cw, h: ch });
        cy += ch;
      });
      x += cw;
      w -= cw;
    } else {
      // A row along the top edge.
      const rh = sum / w;
      let cx = x;
      row.forEach((item, k) => {
        const cw = areas[k] / rh;
        out.push({ item, x: cx, y, w: cw, h: rh });
        cx += cw;
      });
      y += rh;
      h -= rh;
    }
    i = j;
  }
  return out;
}

/** How strongly to tint a block for a day's move: nothing under 0.25%, full at 3% and beyond. */
export function tintStrength(pct: number | null | undefined): number {
  if (pct == null || !Number.isFinite(pct) || Math.abs(pct) < 0.25) return 0;
  return Math.round(Math.min(1, Math.abs(pct) / 3) * 60) + 18;
}
