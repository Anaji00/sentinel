import { describe, it, expect, vi } from 'vitest';

vi.mock('leaflet/dist/leaflet.css', () => ({}));

import { intensityColor, KIND_LABEL } from '../components/CivicWatch';

/**
 * The surveillance page speaks plainly about devices and agencies, and its
 * privacy steps are concrete, free, and state-aware where the law differs.
 */
describe('surveillance watch', () => {
  it('names the device kinds in plain words', () => {
    expect(KIND_LABEL.ALPR).toBe('Licence-plate reader');
    expect(KIND_LABEL.gunshot_detector).toBe('Gunshot detector');
  });

  it('colours agencies by how invasive their documented toolkit is', () => {
    // 25 Dec 2026: one ramp in the chart's caution colour, in place of grey, yellow, orange and red.
    expect(intensityColor(0)).toBe('#7b939d');
    expect(intensityColor(3)).toBe('#d08bb0');
    expect(intensityColor(6)).toBe('#c04a88');
    expect(intensityColor(12)).toBe('#ab0f69');
  });

});
