import { describe, expect, it } from 'vitest';
import { safeNextPath } from '../lib/safeNext';
import { durationWords } from '../lib/marketSession';

describe('safeNextPath', () => {
  it('keeps a path on this site', () => {
    expect(safeNextPath('/calls?view=record')).toBe('/calls?view=record');
  });

  it.each([null, undefined, '', 'https://evil.test', '//evil.test', '/\\evil.test', '/\t/evil.test', 'javascript:alert(1)'])(
    'sends %j home',
    (next) => {
      expect(safeNextPath(next)).toBe('/');
    },
  );
});

describe('durationWords', () => {
  it('never says sixty minutes', () => {
    expect(durationWords(119.6)).toBe('2 h');
  });
});
