import React from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { describe, expect, it } from 'vitest';

import { AlertEvidence, AlertRecord, EvidenceView } from '../components/AlertEvidence';
import { ScenarioRecordView } from '../components/ScenarioRecord';
import { SourceGapsView } from '../components/SourceGaps';
import { ModelEstimate } from '../components/ui/ModelEstimate';
import { factWords, gapWords, spanWords, supportLine, type AlertEvidence as Evidence, type CitedEvent } from '../lib/alertEvidence';
import { statementViews } from '../lib/scenarioRecord';
import { gapLines } from '../lib/sourceGaps';

const cited: CitedEvent = {
  event_id: 'a',
  role: 'supporting',
  stored: true,
  kind: 'headline',
  source: 'reuters',
  copies: 3,
  occurred_at: '2026-12-28T14:18:00+00:00',
  date_only: false,
  minutes_from_trigger: -42,
  headline: 'Acme cuts guidance',
  entity: 'Acme',
  url: 'https://example.test/a',
  facts: [{ what: 'guidance', who: 'Acme', ticker: 'ACME', direction: 'down', status: 'possible' }],
  numbers: ['$2B'],
  disputed_by: ['bbc'],
};
const support = { events: 9, distinct_events: null, sources: 2, repeats: 0, probation: true, order: null, gap_minutes: null };
const evidence: Evidence = { correlation_id: 'c', items: [cited], stored: 1, missing: 0, support, rarity: { weeks_matched: 1, weeks_checked: 4 } };
const ID = '0b7a3c1e-1111-4222-8333-444455556666';

describe('the evidence under an alert', () => {
  it('shows each event with its source, link and distance from the trigger', () => {
    const html = renderToStaticMarkup(<EvidenceView data={evidence} />);
    for (const t of ['href="https://example.test/a"', '42 minutes before the trigger', '3 reports of the same story', 'possible, not confirmed', '$2B', 'Reported the other way', '1 of the last 4 weeks', '1 of the 9 events']) expect(html).toContain(t);
  });

  it('says when an event is no longer stored, and links web pages only', () => {
    const html = renderToStaticMarkup(<EvidenceView data={{ ...evidence, rarity: null, items: [{ ...cited, stored: false }, { ...cited, event_id: 'b', url: 'javascript:alert(1)' }] }} />);
    expect(html).toContain('no longer stored');
    expect(html).not.toContain('javascript:');
    expect(html).not.toContain('of the last');
  });

  it('does not call an event lost when no event set the alert off', () => {
    const basis = 'A pattern check worked this out from stored data, so no single event set it off.';
    const none = renderToStaticMarkup(<EvidenceView data={{ ...evidence, rarity: null, basis, items: [] }} />);
    expect(none).toContain(basis);
    expect(none).not.toMatch(/no longer stored|without the events/);
    const about = renderToStaticMarkup(<EvidenceView data={{ ...evidence, basis, cites: 'alerts', items: [{ ...cited, source: null, minutes_from_trigger: null }, { ...cited, event_id: 'b', kind: null, source: null, stored: false }] }} />);
    expect(about).toContain('One earlier alert: no longer stored');
    expect(about).not.toMatch(/source not recorded|the trigger/);
  });

  it('never guesses an order it does not have', () => {
    expect(gapWords({ role: 'supporting', stored: true, date_only: true, minutes_from_trigger: null })).toContain('order is not known');
    expect(gapWords({ role: 'supporting', stored: true, date_only: false, minutes_from_trigger: 1 })).toBe('1 minute after the trigger');
    expect([spanWords(120), spanWords(-2880)]).toEqual(['2 hours', '2 days']);
    expect(factWords({ what: 'deal', who: null, ticker: 'ACME', direction: null, status: null })).toBe('deal, ACME (status not known)');
    const fact = { who: 'Acme', ticker: null, status: 'happened' };
    expect([factWords({ ...fact, what: 'deal', direction: 'down' }), factWords({ ...fact, what: 'legal', direction: 'up' }), factWords({ ...fact, what: 'policy_rate', direction: null })]).toEqual([
      'deal called off or blocked, Acme',
      'sued or under investigation, Acme',
      'policy rate held, Acme',
    ]);
    expect(factWords({ ...fact, what: 'contract', direction: 'up' })).toBe('contract, Acme');
  });

  it('puts the counts on the card and opens nothing for a hypothesis with no stored events', () => {
    expect(supportLine(support)).toBe('9 supporting events · 2 separate sources · a new rule, still on trial.');
    expect(supportLine(null)).toBe('');
    expect(renderToStaticMarkup(<AlertEvidence id={ID} support={support} />)).toContain('the events behind this alert');
    expect(renderToStaticMarkup(<AlertEvidence id="corr_stock_NQ_MSFT" />)).toBe('');
  });

  it('shows the record or the reason there is none', () => {
    const html = renderToStaticMarkup(<AlertRecord record={{ size: { text: 'Size of move: too few days', judged: false, days: null }, chance: { text: 'Chance check: 2 times', judged: true, days: 12 } }} />);
    expect(html).toContain('too few days');
    expect(html).toContain('Chance check: 2 times');
    expect(renderToStaticMarkup(<AlertRecord record={null} />)).toBe('');
  });
});

describe('percentages and predictions', () => {
  it('names whose estimate it is', () => {
    expect(renderToStaticMarkup(<ModelEstimate value={72} />)).toMatch(/Evidence for the title, .*own estimate, not checked.*72%/);
    expect(renderToStaticMarkup(<ModelEstimate value={null} />)).toContain('none given');
  });

  it('shows each prediction alone, with no total and no missing figure as zero', () => {
    const p = { n: 1, side: 'supports' as const, ticker: 'ACME', text: 'ACME falls 5%', sessions: 5, status: 'not_met' as const, decided_on: '2026-12-30', chance: { share: 0.12, windows: 240 } };
    const html = renderToStaticMarkup(
      <ScenarioRecordView data={{ scenario_id: 's', hypotheses: [{ index: 0, label: 'Cut', predictions: [p, { ...p, n: 2, status: 'open', decided_on: null, chance: null }] }], evidence: null }} />,
    );
    for (const t of ['This did not happen, settled 2026-12-30', '12% of 240 windows', 'not measured', 'Still open', 'not checked against the evidence']) expect(html).toContain(t);
    expect(html).not.toMatch(/hit rate|confirmed|1 of 2/i);
    const evidence = {
      statements: [
        { part: 'headline', text: 'Acme fell 4%', status: 'traced', items: ['e1'] },
        { part: 'mechanism', text: 'Margins were 31%', status: 'unsupported', missing: ['31%'], items: [] },
        { part: 'mechanism', text: 'It could fall 9%', status: 'projected', missing: ['9%'], items: [] },
      ],
      items: { e1: { kind: 'event', text: 'ACME fell 4.10% on Dec 28' } },
    };
    const views = statementViews({ scenario_id: 's', evidence });
    expect(views.map((v) => [v.text, v.sources, v.caution])).toEqual([
      ['Acme fell 4%', ['ACME fell 4.10% on Dec 28'], null],
      ['Margins were 31%', [], 'Not found in the evidence: 31%'],
    ]);
    expect(renderToStaticMarkup(<ScenarioRecordView data={{ scenario_id: 's', evidence }} />)).toContain('(2, 1 not found)');
    expect(renderToStaticMarkup(<ScenarioRecordView data={{ scenario_id: 's' }} />)).toContain('No checkable prediction');
  });
});

describe('sources behind a section', () => {
  it('names a frozen and a partly read source', () => {
    const html = renderToStaticMarkup(<SourceGapsView gaps={{ recorded: 2, frozen: [{ source: 'wsj markets', newest_item_age_days: 700.2 }], partly_read: [{ source: 'option chains', read: 40, total: 60 }] }} />);
    expect(html).toContain('wsj markets (700 days)');
    expect(html).toContain('option chains, 40 of 60');
  });

  it('is silent when all is whole, and says when it does not know', () => {
    expect(gapLines({ recorded: 3, frozen: [], partly_read: [] })).toEqual([]);
    expect(gapLines({ recorded: 0, frozen: [], partly_read: [] })[0]).toContain('may not mean nothing happened');
    expect(gapLines({ recorded: 0, frozen: [], partly_read: [], late: [] })).toEqual([]);
    expect(gapLines({ recorded: 2, frozen: [], partly_read: [], late: [{ source: 'daily prices', newest_item_age_days: 9 }, { source: 'congress trades', newest_item_age_days: null }] })).toEqual([
      'Nothing new from daily prices for 9 days, so this section may be out of date.',
      'Nothing new from congress trades for over 60 days, so this section may be out of date.',
    ]);
    expect(renderToStaticMarkup(<SourceGapsView failed />)).toContain('Could not check');
  });
});
