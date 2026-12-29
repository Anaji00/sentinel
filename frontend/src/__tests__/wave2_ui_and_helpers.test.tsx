import { describe, expect, it } from 'vitest';
import { renderToStaticMarkup } from 'react-dom/server';
import { GLOSSARY, defineTerm } from '../lib/glossary';
import { BOOK_NAMES, riskPanelTitle } from '../lib/bookNames';
import { MARITIME_ACTIVITY_LABELS, maritimeActivityLabel } from '../lib/maritimeLabels';
import { anomalyLevelWords, zScoreLevelWords } from '../lib/unusualWords';
import { clusterHeadlines } from '../lib/headlineCluster';
import { lanes, STATUS_WORD, type TugSignal } from '../lib/tug';
import { buttonClasses } from '../lib/ui';
import { Select } from '../components/ui/Select';
import { DataTable } from '../components/ui/DataTable';
import { ExpandableList } from '../components/ui/ExpandableList';
import { Term } from '../components/ui/Term';

describe('Wave 2 — expanded glossary and shared helpers', () => {
  it('ships 66 plain-English glossary terms within length guardrails', () => {
    expect(Object.keys(GLOSSARY).length).toBeGreaterThanOrEqual(66);
    expect(defineTerm('OFAC')).toContain('sanctions');
    expect(defineTerm('8-K')).toContain('SEC');
    expect(defineTerm('Half-Kelly')).toContain('half');
    for (const [k, v] of Object.entries(GLOSSARY)) {
      expect(v.length, k).toBeGreaterThan(30);
      expect(v.length, k).toBeLessThan(180);
    }
  });

  it('standardizes book names and single-stock risk titles', () => {
    expect(BOOK_NAMES.benchmarkSpy).toBe('S&P 500 (SPY)');
    expect(riskPanelTitle('nvda')).toBe('Single-stock risk (NVDA)');
    expect(riskPanelTitle(null)).toBe('Model portfolio');
  });

  it('unifies maritime labels and separates anomaly vs z-score words', () => {
    expect(maritimeActivityLabel('vessel_sts')).toBe(MARITIME_ACTIVITY_LABELS.vessel_sts);
    expect(anomalyLevelWords(0.92)).toBe('Very unusual');
    expect(anomalyLevelWords(0.72)).toBe('Unusual');
    expect(anomalyLevelWords(0.2)).toBe('Routine');
    expect(zScoreLevelWords(4.2)).toBe('far above its usual level');
    expect(zScoreLevelWords(-2.1)).toBe('well below its usual level');
    expect(zScoreLevelWords(null)).toBe('not enough history to compare');
  });

  it('clusters duplicate headlines across outlets within 24h', () => {
    const clusters = clusterHeadlines([
      { id: '1', title: 'OPEC considers oil output cut amid Red Sea tanker attacks', source: 'Reuters', published_at: '2026-12-28T10:00:00Z' },
      { id: '2', title: 'OPEC considers oil output cut amid Red Sea tanker disruptions', source: 'Bloomberg', published_at: '2026-12-28T10:25:00Z' },
      { id: '3', title: 'Nvidia unveils next generation inference chip', source: 'FT', published_at: '2026-12-28T11:00:00Z' },
    ]);
    expect(clusters).toHaveLength(2);
    expect(clusters[0].outlets).toEqual(['Reuters', 'Bloomberg']);
    expect(clusters[0].items).toHaveLength(2);
    expect(clusters[0].firstSeenAt).toBe('2026-12-28T10:00:00Z');
  });

  it('weights tug lanes by tier points (proven=3 > published=1) and labels supported accurately', () => {
    expect(STATUS_WORD.supported).toBe('Backed by out-of-sample model');
    const mixed: TugSignal[] = [
      { group: 'flow', name: 'proven_up', direction: 1, status: 'proven' },
      { group: 'flow', name: 'pub_down_1', direction: -1, status: 'published' },
      { group: 'flow', name: 'pub_down_2', direction: -1, status: 'published' },
    ];
    // 3 pts up vs 2 pts down => lane leans up (+1)
    expect(lanes(mixed)[0].lean).toBe(1);
  });

  it('enforces >= 24px target classes on small and icon buttons', () => {
    expect(buttonClasses('outline', 'sm')).toContain('min-h-6');
    expect(buttonClasses('ghost', 'icon')).toContain('min-h-6');
    expect(buttonClasses('ghost', 'icon')).toContain('min-w-6');
  });
});

describe('Wave 2 — zero-dep UI primitives SSR markup & ARIA', () => {
  it('renders Select in both native and searchable APG combobox modes', () => {
    const opts = [
      { value: 'a', label: 'Alpha' },
      { value: 'b', label: 'Beta' },
    ];
    const nativeHtml = renderToStaticMarkup(
      <Select label="Sort" value="a" onChange={() => {}} options={opts} />,
    );
    expect(nativeHtml).toContain('<select');
    expect(nativeHtml).toContain('Alpha');

    const comboHtml = renderToStaticMarkup(
      <Select label="Ticker" value="a" onChange={() => {}} options={opts} searchable />,
    );
    expect(comboHtml).toContain('role="combobox"');
    expect(comboHtml).toContain('aria-expanded="false"');
  });

  it('renders sortable DataTable with aria-sort and tabular numerals', () => {
    const html = renderToStaticMarkup(
      <DataTable
        caption="Sample stocks"
        rows={[
          { sym: 'AAA', move: 2.5 },
          { sym: 'BBB', move: -1.1 },
        ]}
        rowKey={(r) => r.sym}
        defaultSortKey="move"
        columns={[
          { key: 'sym', header: 'Ticker', render: (r) => r.sym },
          { key: 'move', header: 'Move', align: 'right', sortValue: (r) => r.move, render: (r) => `${r.move}%` },
        ]}
      />,
    );
    expect(html).toContain('aria-sort="descending"');
    expect(html).toContain('tabular-nums');
    expect(html).toContain('AAA');
  });

  it('renders ExpandableList with Show all N toggle when truncated', () => {
    const items = Array.from({ length: 8 }, (_, i) => `item-${i}`);
    const html = renderToStaticMarkup(
      <ExpandableList
        items={items}
        initialCount={3}
        itemLabel="filings"
        itemKey={(x) => x}
        renderItem={(x) => <div>{x}</div>}
      />,
    );
    expect(html).toContain('Show all 8 filings');
    expect(html).toContain('aria-expanded="false"');
    expect(html).not.toContain('item-7');
  });

  it('renders Term tooltip with hoverable bridge wrapper and ARIA link', () => {
    const html = renderToStaticMarkup(<Term word="ofac">OFAC</Term>);
    expect(html).toContain('role="tooltip"');
    expect(html).toContain('pt-1');
    expect(html).toContain('sanctions');
  });
});
