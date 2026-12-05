import { describe, expect, it } from 'vitest';
import { changeText, feedTone, hasStockData, signed } from '../lib/altData';

describe('shipping and retail wording', () => {
  it('signs a change and never writes a signed zero', () => {
    expect(signed(4.72)).toBe('+4.7');
    expect(signed(-3)).toBe('-3.0');
    expect(signed(-0.01)).toBe('0.0');
    expect(signed(1.234, 2)).toBe('+1.23');
  });
  it('marks anything but a current feed', () => {
    expect(feedTone('ok')).toBe('text-positive');
    expect(feedTone('stale')).toBe('text-caution');
    expect(feedTone('failing')).toBe('text-caution');
    expect(feedTone('off')).toBe('text-ink-mute');
  });
  it('writes a change with its unit and hides an empty stock panel', () => {
    expect(changeText({ change: 12.34, change_unit: '%' })).toBe('+12.3%');
    expect(changeText({ change: -2, change_unit: 'pts' })).toBe('-2.0 pts');
    expect(changeText({ change: null, change_unit: '%' })).toBe('n/a');
    expect(hasStockData({ ticker: 'X', facts: [], attention: null, downloads: null, readings: [], note: '' })).toBe(false);
  });
});
