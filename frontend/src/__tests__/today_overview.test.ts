import { describe, it, expect } from 'vitest';
import { signedPct } from '../components/TodayOverview';
import { decodeEntities } from '../lib/format';

describe('today', () => {
  it('signs percentages and keeps a missing figure missing', () => {
    expect(signedPct(1.234)).toBe('+1.23%');
    expect(signedPct(-0.4)).toBe('-0.40%');
    expect(signedPct(null)).toBe('—');
    expect(signedPct(Number.NaN)).toBe('—');
  });
});

describe('feed text', () => {
  it('decodes escaped headlines to plain text without parsing HTML', () => {
    expect(decodeEntities('don&#39;t')).toBe("don't");
    expect(decodeEntities('AT&amp;T &quot;x&quot; &#x2014; ok')).toBe('AT&T "x" — ok');
    expect(decodeEntities('&lt;script&gt;')).toBe('<script>');
    expect(decodeEntities('&bogus; &#0;')).toBe('&bogus; &#0;');
  });
});
