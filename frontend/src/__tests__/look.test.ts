import { describe, it, expect } from 'vitest';
import { readdirSync, readFileSync } from 'node:fs';
import { join } from 'node:path';

/** The rules that keep the sea-chart look from sliding back into a dashboard (25 Dec 2026). */

const SRC = join(__dirname, '..');
const files = (dir: string): string[] =>
  readdirSync(dir, { withFileTypes: true }).flatMap((e) =>
    e.isDirectory() ? (e.name === '__tests__' ? [] : files(join(dir, e.name))) : e.name.endsWith('.tsx') ? [join(dir, e.name)] : [],
  );
const sources = files(SRC).map((path) => ({ path, text: readFileSync(path, 'utf-8') }));

describe('the look', () => {
  it('sets nothing smaller than 13 pixels', () => {
    const css = readFileSync(join(SRC, 'app/globals.css'), 'utf-8');
    const sizes = [...css.matchAll(/--text-[a-z]+:\s*([\d.]+)(px|rem)/g)].map((m) => Number(m[1]) * (m[2] === 'rem' ? 16 : 1));
    expect(sizes.length).toBeGreaterThan(4);
    expect(Math.min(...sizes)).toBeGreaterThanOrEqual(13);
    const small = sources.filter(({ text }) => [...text.matchAll(/text-\[(\d+(?:\.\d+)?)px\]/g)].some((m) => Number(m[1]) < 13));
    expect(small.map((s) => s.path)).toEqual([]);
  });

  it('has no small spaced capital labels: capitals are for typing a ticker', () => {
    const wide = sources.filter(({ text }) => /tracking-(?:wide|\[0?\.[01])/.test(text));
    expect(wide.map((s) => s.path)).toEqual([]);
    const shouting = sources.flatMap(({ path, text }) =>
      text
        .split('\n')
        .filter((line) => /className=.*\buppercase\b/.test(line) && !/font-mono uppercase|\} w-24 font-mono uppercase|"uppercase"/.test(line))
        .map((line) => `${path}: ${line.trim()}`),
    );
    expect(shouting).toEqual([]);
  });
});
