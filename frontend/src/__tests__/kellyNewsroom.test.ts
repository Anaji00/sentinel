import { describe, expect, it } from 'vitest';
import { halfKelly, kellySentence, POSITION_CAP } from '../lib/kelly';
import { consensusDetail, consensusLine, desks, recordWords } from '../lib/newsroom';

describe('half Kelly', () => {
  it('matches f = p - q/b, halved', () => {
    const k = halfKelly(0.55, 1);
    expect(k.full).toBeCloseTo(0.1);
    expect(k.sized).toBeCloseTo(0.05);
    expect(k.capped).toBe(false);
  });
  it('caps one position and sizes no edge at zero', () => {
    expect(halfKelly(0.8, 2).sized).toBe(POSITION_CAP);
    expect(halfKelly(0.8, 2).capped).toBe(true);
    expect(halfKelly(0.4, 1).sized).toBe(0);
    expect(halfKelly(0.4, 1).breakEven).toBeCloseTo(0.5);
  });
  it('words each case', () => {
    expect(kellySentence(0.55, 1)).toContain('5.0% of the account goes in');
    // 29 Nov 2026 (owner approved): the page showed a 10% cap that nothing enforces; one idea is capped at 5%.
    expect(kellySentence(0.8, 2)).toContain('no single position may pass 5.0%');
    expect(kellySentence(0.4, 1)).toContain('nothing goes in');
  });
});

describe('newsroom desks', () => {
  const cards = [
    { agent_name: 'a', predictions_made: 5, predictions_correct: 0, predictions_wrong: 5 },
    { agent_name: 'a', predictions_made: 1, predictions_correct: 1, predictions_wrong: 0 },
    { agent_name: 'b', predictions_made: 30, predictions_correct: 18, predictions_wrong: 12 },
    { agent_name: 'c', predictions_made: 2, predictions_correct: null, predictions_wrong: null },
  ];
  it('adds each analyst up across topics, most graded first', () => {
    expect(desks(cards).map((d) => [d.agent, d.right, d.graded, d.topics])).toEqual([['b', 18, 30, 1], ['a', 1, 6, 2], ['c', 0, 0, 1]]);
    expect(desks(null)).toEqual([]);
  });
  it('gives no rate on too few calls', () => {
    const d = desks(cards);
    expect(recordWords(d[0])).toBe('Right on 18 of 30 graded calls (60%).');
    expect(recordWords(d[1])).toBe('Right on 1 of 6 graded calls. Too few to judge.');
    expect(recordWords(d[2])).toBe('No graded calls yet.');
  });
});

describe('combined view', () => {
  it('never reads record-only as agreement', () => {
    const line = consensusLine({ summary: 'No combined view: every agent is record-only until it passes the registered test.', contradictions: 0 });
    expect(line).toContain('no combined view');
    expect(line).not.toMatch(/disagree|agree right now/);
  });
  it('words a real consensus and a missing one', () => {
    expect(consensusLine({ summary: 'x', contradictions: 0 })).toBe('No two analysts disagree right now.');
    expect(consensusLine({ summary: 'x', contradictions: 2 })).toContain('disagree on 2 calls');
    expect(consensusLine({ summary: 'x' })).toContain('not reported');
    expect(consensusLine(null)).toContain('No combined view is published');
  });
  it('explains names only one analyst has seen', () => {
    expect(consensusDetail('single-agent only: CVX, NVDA')).toBe('Only one analyst has looked at CVX, NVDA, so no second analyst has checked those.');
    expect(consensusDetail('2 signals; single-agent only: PM')).toBe('2 signals. Only one analyst has looked at PM, so no second analyst has checked those.');
    expect(consensusDetail('plain')).toBe('plain');
    expect(consensusDetail(null)).toBe('');
  });
});
