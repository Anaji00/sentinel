import { describe, expect, it } from 'vitest';
import { lanes, tugSentence, type TugSignal } from '../lib/tug';

const s = (group: string, direction: number, status: TugSignal['status'] = 'published'): TugSignal => ({ group, name: `${group}${direction}${status}`, direction, status });

describe('lanes', () => {
  const signals = [s('news', -1), s('news', -1), s('news', 1), s('options', 1, 'proven'), s('price', -1, 'context'), s('flow', -1, 'no_edge'), s('flow', 0), s('short', -1), s('short', 1)];
  it('keeps only counted signals that point a way, one lane per kind of data, tested ones first', () => {
    const l = lanes(signals);
    expect(l.map((x) => x.group)).toEqual(['options', 'news', 'short']);
    expect(l[1]).toMatchObject({ lean: -1 });
    expect(l[1].down).toHaveLength(2);
    expect(l[2].lean).toBe(0);
    expect(lanes(null)).toEqual([]);
  });
  it('counts lanes, not dots, in its sentence', () => {
    expect(tugSentence(lanes(signals))).toBe('1 kind of data pulls down, 1 pulls up and 1 is split.');
    expect(tugSentence(lanes([s('a', -1), s('b', -1)]))).toBe('2 kinds of data pull down.');
    expect(tugSentence([])).toBe('No counted signal points either way.');
  });
});
