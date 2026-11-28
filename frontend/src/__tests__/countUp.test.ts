import { describe, expect, it } from 'vitest';
import { countValue, easeOutCubic } from '../lib/countUp';

describe('countUp', () => {
  it('eases from 0 to 1 and clamps outside', () => {
    expect(easeOutCubic(0)).toBe(0);
    expect(easeOutCubic(1)).toBe(1);
    expect(easeOutCubic(-3)).toBe(0);
    expect(easeOutCubic(5)).toBe(1);
    expect(easeOutCubic(0.5)).toBeGreaterThan(0.5);
  });
  it('lands exactly on the target at the end and never overshoots', () => {
    expect(countValue(0, 153938, 900, 900)).toBe(153938);
    expect(countValue(0, 153938, 5000, 900)).toBe(153938);
    for (let t = 0; t <= 900; t += 50) {
      const v = countValue(0, 153938, t, 900);
      expect(v).toBeGreaterThanOrEqual(0);
      expect(v).toBeLessThanOrEqual(153938);
    }
  });
  it('counts down as well, and skips the animation for a non-number', () => {
    expect(countValue(100, 40, 450, 900)).toBeLessThan(100);
    expect(countValue(100, 40, 450, 900)).toBeGreaterThan(40);
    expect(countValue(NaN, 7, 100)).toBe(7);
  });
});
