import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import { describe, expect, it } from 'vitest';
import { escapeHtml } from '../lib/escapeHtml';

const source = (name: string) => readFileSync(join(__dirname, '..', 'components', name), 'utf8');

describe('map safety', () => {
  it('escapes markup in tooltip text', () => {
    expect(escapeHtml(`<img src=x onerror="a('b')">&`)).toBe('&lt;img src=x onerror=&quot;a(&#39;b&#39;)&quot;&gt;&amp;');
  });

  it('passes every tooltip built from outside text through the escaper', () => {
    const tooltips = source('CivicWatch.tsx').split('.bindTooltip(').slice(1).map((t) => t.trimStart());
    const raw = tooltips.filter((t) => !t.startsWith('escapeHtml(') && !t.startsWith('`${plural('));
    expect(tooltips.length).toBeGreaterThanOrEqual(4);
    expect(raw).toEqual([]);
  });

  it('keeps the region table as real entries, not text inside a comment', () => {
    const src = source('GlobalMap.tsx');
    const block = src.slice(src.indexOf('const REGION_COORDINATES_MAP'));
    const entries = block.slice(0, block.indexOf('};')).split('\n').filter((l) => /^\s+"[^"]+": \[-?[\d.]+, -?[\d.]+\],/.test(l));
    expect(entries.length).toBeGreaterThanOrEqual(30);
    expect(entries.some((l) => l.includes('"strait of hormuz"'))).toBe(true);
  });
});
