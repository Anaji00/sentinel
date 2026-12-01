import { describe, expect, it } from 'vitest';
import { closeTypeRows, netEquitySentence } from '../lib/tradeRecord';

describe('close types', () => {
  it('orders by count, labels in plain words and leaves out types that never happened', () => {
    const rows = closeTypeRows({ REBALANCE: 6, VETO_8K: 2, STOP_LOSS: 0, unrecorded: 2 });
    expect(rows?.map((r) => r.key)).toEqual(['REBALANCE', 'VETO_8K', 'unrecorded']);
    expect(rows?.[0]).toMatchObject({ label: 'Routine reshuffle', count: 6, share: 0.6 });
  });

  it('tells an unreadable record from an empty one', () => {
    expect(closeTypeRows(null)).toBeNull();
    expect(closeTypeRows({ REBALANCE: 0 })).toEqual([]);
  });
});

describe('value after costs', () => {
  it('states both figures and says when a cost is missing', () => {
    const text = netEquitySentence([{ day: '2026-11-27', equity: 99964, net_equity: 99880.4, complete: false, unmeasured: ['borrow_partial'] }]);
    expect(text).toContain('$99,964');
    expect(text).toContain('$99,880');
    expect(text).toContain('approximate');
  });

  it('says nothing without a figure', () => {
    expect(netEquitySentence(null)).toBeNull();
    expect(netEquitySentence([])).toBeNull();
  });
});
