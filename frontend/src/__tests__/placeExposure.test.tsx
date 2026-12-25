import { describe, expect, it, vi } from 'vitest';
import React from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { PlaceExposureLine, type PlaceExposure } from '../components/StockIntelHeader';

vi.mock('next/navigation', () => ({ useRouter: () => ({ push: () => undefined }) }));

const base: PlaceExposure = {
  place: 'hormuz', place_name: 'Strait of Hormuz', side: 'hurt', reason: 'Pays more for jet fuel when oil rises.',
  source: 'https://example.com/a', checked: '2026-12-25', range_widened: false,
};
const draw = (e: Partial<PlaceExposure>) => renderToStaticMarkup(<PlaceExposureLine e={{ ...base, ...e }} />);

describe('why a stock depends on a strait', () => {
  it('gives the place, the reason, the source and the day it was checked, and claims no change of the swing', () => {
    const html = draw({});
    for (const said of ['/places/hormuz', 'Can be hurt by a closure', base.reason, 'https://example.com/a', '2026-12-25']) expect(html).toContain(said);
    expect(html).not.toContain('wider');
  });

  it('says which side was widened, and that the step is a rule', () => {
    expect(draw({ range_widened: true })).toContain('the downside of the swing above is one 10% step wider');
    expect(draw({ range_widened: true, side: 'helped' })).toContain('the upside of the swing above is one 10% step wider');
    expect(draw({ range_widened: true, side: 'both' })).toContain('not measured from past prices');
  });

  it('links only to https', () => {
    expect(draw({ source: 'javascript:alert(1)' })).not.toContain('javascript:');
  });
});
