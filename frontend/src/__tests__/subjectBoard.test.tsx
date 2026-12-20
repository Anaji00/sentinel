import React from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { describe, expect, it, vi } from 'vitest';

vi.mock('../components/ui/ClockTime', () => ({ ClockTime: ({ value }: { value: string }) => <time>{value}</time> }));

import { MatrixList, lean, GROUP_ORDER, type MatrixDoc } from '../components/SignalBoard';
import { SubjectBoardView } from '../components/SubjectBoard';
import { latestInvestigations, readingLine, subjectTicker, type SubjectBoard } from '../lib/subjects';

describe('subject board', () => {
  it('words a count against its usual without inventing a baseline', () => {
    const base = { kind: 'headline', count: 26, surprise: 3.9, events: [] };
    expect(readingLine({ ...base, usual: 0.45 })).toBe('26 headlines, usually under 1');
    expect(readingLine({ ...base, usual: 0 })).toBe('26 headlines, usually none');
    expect(readingLine({ ...base, usual: null })).toBe('26 headlines, usual level not known');
    expect(readingLine({ ...base, kind: 'new_kind', usual: 12.4 })).toBe('26 new kind, usually about 12');
  });

  it('links stocks only and keeps the latest finding per subject', () => {
    expect(subjectTicker('stock:ORCL')).toBe('ORCL');
    expect(subjectTicker('market:SPY')).toBeNull();
    const inv = (subject: string, asked_at: string) => ({ subject, asked_at, claims: [{ text: subject + asked_at, records: [] }], direction: null, records: null, model: null, move_5: null });
    expect(latestInvestigations([inv('stock:A', '2'), inv('stock:A', '1'), inv('stock:B', '1')]).map((i) => i.asked_at)).toEqual(['2', '1']);
  });

  it('says it is unproven, and says so when nothing is unusual', () => {
    const empty: SubjectBoard = { as_of: null, subjects: [], investigations: [] };
    const html = renderToStaticMarkup(<SubjectBoardView data={empty} />);
    expect(html).toContain('Unproven');
    expect(html).toContain('Nothing is unusual');
  });
});

describe('rule series on the signal board', () => {
  it('shows the agents and OSINT groups, and never colours a rule-series row as a vote', () => {
    expect(GROUP_ORDER).toEqual(expect.arrayContaining(['agents', 'osint']));
    const row = { group: 'agents', name: 'rule_sides', value: 2, display: 'baseline bull, evidence bear; disagree', direction: 1, status: 'context' as const, source: 'agent_predictions', note: '', as_of: null };
    expect(lean('agents', row)).toBe(0);
    const doc: MatrixDoc = { ticker: 'NVDA', signals: [row] };
    const html = renderToStaticMarkup(<MatrixList doc={doc} />);
    expect(html).toContain('Rule series');
    expect(html).toContain('None is proven');
    expect(html).not.toContain('text-positive');
  });
});

describe('one-figure kinds (17 Dec 2026)', () => {
  it('say how rare the figure is, not a count', () => {
    const r = { kind: 'borrow_fee', count: 1, usual: null, surprise: 2.09, events: [] };
    expect(readingLine(r)).toBe('Borrow fee rise, about 1 in 123');
    expect(readingLine({ ...r, kind: 'reg_sho', surprise: null })).toBe('New on the Reg SHO threshold list');
  });
});
