import { describe, expect, it } from 'vitest';
import { squarify, tintStrength } from '../lib/treemap';

const items = [6, 6, 4, 3, 2, 2, 1].map((size, i) => ({ key: `k${i}`, size }));

describe('squarify', () => {
  const rects = squarify(items, 600, 400);
  it('gives each block an area proportional to its size and fills the box', () => {
    expect(rects).toHaveLength(7);
    const total = items.reduce((a, b) => a + b.size, 0);
    for (const r of rects) expect(r.w * r.h).toBeCloseTo((r.item.size / total) * 240_000, 3);
  });
  it('stays inside the box with no overlaps', () => {
    for (const r of rects) {
      expect(r.x).toBeGreaterThanOrEqual(-1e-6);
      expect(r.y).toBeGreaterThanOrEqual(-1e-6);
      expect(r.x + r.w).toBeLessThanOrEqual(600 + 1e-6);
      expect(r.y + r.h).toBeLessThanOrEqual(400 + 1e-6);
    }
    for (let a = 0; a < rects.length; a++)
      for (let b = a + 1; b < rects.length; b++) {
        const [p, q] = [rects[a], rects[b]];
        const ox = Math.min(p.x + p.w, q.x + q.w) - Math.max(p.x, q.x);
        const oy = Math.min(p.y + p.h, q.y + q.h) - Math.max(p.y, q.y);
        expect(ox > 1e-6 && oy > 1e-6).toBe(false);
      }
  });
  it('leaves out blocks with no size and handles an empty box', () => {
    expect(squarify([{ key: 'a', size: 0 }, { key: 'b', size: NaN }], 10, 10)).toEqual([]);
    expect(squarify(items, 0, 10)).toEqual([]);
    expect(squarify([{ key: 'only', size: 5 }], 20, 10)[0]).toMatchObject({ x: 0, y: 0, w: 20, h: 10 });
  });
});

describe('tintStrength', () => {
  it('is nothing for a flat or missing move and caps at 3 percent', () => {
    expect(tintStrength(0.1)).toBe(0);
    expect(tintStrength(null)).toBe(0);
    expect(tintStrength(-3)).toBe(78);
    expect(tintStrength(12)).toBe(78);
    expect(tintStrength(1)).toBeGreaterThan(tintStrength(0.5));
  });
});
