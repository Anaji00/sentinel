'use client';

/**
 * The filings themselves, which the filings page did not show.
 *
 * `/filings` rendered one panel: 13F institutional holdings, from
 * `/filings/13f/prominent`. `/filings/latest` serves the actual disclosure
 * stream -- 8-Ks, 424Bs, 10-Ks, Form 4s as they arrive from EDGAR -- and had no
 * caller. A page named for a domain was showing one slice of it.
 *
 * `is_material_8k` is the field worth building around. Most of what EDGAR emits
 * is routine: a 424B2 prospectus supplement is a bank registering more notes,
 * and this audit has already found it being scored like an annual report. The
 * platform decides materiality server-side, so the filter is the server's
 * judgement rather than a keyword match made here.
 */

import { splitArrivals } from '../lib/insiderTimeline';
import { Button } from './ui/Button';
import { usePreferences } from '../lib/preferences';
import { followedFirst, isFollowed } from '../lib/followed';
import React from 'react';
import useSWR from 'swr';
import { describeApiError, fetcher } from '../lib/api';
import { Card } from './ui/Card';
import { StockLink } from './StockDrawer';
import { EmptyState } from './ui/EmptyState';
import { ExportButton } from './ui/ExportButton';
import { POLL } from './ui/DataProvider';
import { IconAlert, IconDocument } from './ui/icons';
import { formatDate, formatNumber } from '../lib/format';
import { itemName } from '../lib/filingItems';
import { cleanSummary, plainForm } from '../lib/plainFiling';
import { Term } from './ui/Term';
import type { CsvColumn } from '../lib/csv';

interface Filing {
  ticker: string | null;
  company_name: string | null;
  form_type: string;
  filing_date: string;
  /** 'sec' when the filing carries its own date, 'collected' when it is the day the platform stored it. */
  filing_date_source?: 'sec' | 'collected' | '';
  is_material_8k: boolean;
  items: string[];
  summary: string;
  primary_doc_url: string | null;
}

const CSV_COLUMNS: CsvColumn<Filing>[] = [
  { label: 'filing_date', value: (f) => f.filing_date },
  { label: 'ticker', value: (f) => f.ticker },
  { label: 'company_name', value: (f) => f.company_name },
  { label: 'form_type', value: (f) => f.form_type },
  { label: 'is_material_8k', value: (f) => String(f.is_material_8k) },
  { label: 'items', value: (f) => (f.items.length ? f.items.join('; ') : null) },
  { label: 'summary', value: (f) => f.summary },
  { label: 'primary_doc_url', value: (f) => f.primary_doc_url },
];

const filingKey = (f: { ticker?: string | null; form_type: string; filing_date?: string | null; primary_doc_url?: string | null }) => `${f.ticker}|${f.form_type}|${f.filing_date}|${f.primary_doc_url ?? ''}`;

function formTermWord(formType: string): string | null {
  const norm = formType.trim().toUpperCase();
  if (norm === '8-K' || norm.startsWith('8-K/')) return '8-k';
  if (norm === '10-K' || norm.startsWith('10-K/')) return '10-k';
  if (norm === '10-Q' || norm.startsWith('10-Q/')) return '10-q';
  if (norm === '4' || norm === 'FORM 4' || norm === '4/A') return 'form 4';
  return null;
}

export default function FilingsStream() {
  // Unset until the reader chooses: material filings lead whenever there are
  // any, so the page does not open on a wall of routine 424B2 notices.
  const [materialChoice, setMaterialChoice] = React.useState<boolean | null>(null);
  const { prefs } = usePreferences();

  const { data, error, isLoading } = useSWR<Filing[]>('/filings/latest?limit=50', fetcher, {
    // EDGAR publishes in bursts through the day; this is not a tick feed.
    refreshInterval: POLL.slow,
  });

  // New filings wait behind a button, so the list never moves under someone reading it. Null until the first load.
  const [seen, setSeen] = React.useState<ReadonlySet<string> | null>(null);
  if (seen === null && Array.isArray(data) && data.length > 0) setSeen(new Set(data.map(filingKey)));
  const arrivals = splitArrivals(Array.isArray(data) ? data : [], seen, filingKey);

  const materialCount = (Array.isArray(data) ? data : []).filter((f) => f.is_material_8k).length;
  const materialOnly = materialChoice ?? materialCount > 0;

  const filings = React.useMemo(() => {
    const rows = arrivals.shown;
    return followedFirst(materialOnly ? rows.filter((f) => f.is_material_8k) : rows, prefs?.tickers);
  }, [arrivals.shown, materialOnly, prefs?.tickers]);

  if (error) {
    return (
      <Card className="h-full">
        <EmptyState
          kind="error"
          title="Filings unavailable"
          detail={describeApiError(error) ?? undefined}
        />
      </Card>
    );
  }

  return (
    <Card noPadding className="flex h-full flex-col overflow-hidden">
      <div className="panel-header shrink-0">
        <div className="min-w-0">
          <h2 className="panel-title flex items-center gap-1.5">
            <IconDocument />
            Filing stream
          </h2>
          <p className="panel-subtitle">
            {data
              ? `${formatNumber(data.length, { decimals: 0 })} recent, ${formatNumber(materialCount, { decimals: 0 })} flagged material`
              : 'SEC EDGAR disclosures as they arrive'}
          </p>
        </div>
        <div className="flex items-center gap-1.5">
          <ExportButton subject="filings" rows={filings} columns={CSV_COLUMNS} />
          <button
            onClick={() => setMaterialChoice(!materialOnly)}
            aria-pressed={materialOnly}
            className={`cursor-pointer rounded-md border px-2 py-0.5 text-micro font-medium transition-colors ${
              materialOnly
                ? 'border-line-accent bg-accent-dim text-accent'
                : 'border-line text-ink-mute hover:text-ink-dim'
            }`}
          >
            Material only
          </button>
        </div>
      </div>

      {arrivals.waiting > 0 && (
        <Button variant="secondary" size="sm" onClick={() => setSeen(new Set((data ?? []).map(filingKey)))} className="mx-3 my-2 self-center rounded-full px-3 py-1 text-xs">
          {arrivals.waiting} new filing{arrivals.waiting === 1 ? '' : 's'}: show
        </Button>
      )}
      <div className="min-h-0 flex-1 overflow-y-auto">
        {isLoading && !data ? (
          <EmptyState kind="loading" title="Reading EDGAR" />
        ) : filings.length === 0 ? (
          <EmptyState
            kind="empty"
            title={materialOnly ? 'Nothing flagged material' : 'No recent filings'}
            detail={
              materialOnly
                ? 'Routine filings are still arriving; none of them carries a material 8-K item.'
                : 'The collector has published nothing recently.'
            }
          />
        ) : (
          <ul className="text-xs">
            {filings.map((f, i) => (
              <li key={`${f.ticker}-${f.form_type}-${f.filing_date}-${i}`} className="border-b border-line/60 px-3 py-2.5 hover:bg-overlay">
                <div className="flex flex-wrap items-baseline gap-x-2 gap-y-0.5">
                  {f.ticker ? (
                    <StockLink ticker={f.ticker} className="symbol text-accent hover:underline" />
                  ) : (
                    <span className="symbol text-accent">—</span>
                  )}
                  {isFollowed(f.ticker, prefs?.tickers) && <span className="rounded-full border border-accent/60 bg-accent-dim px-1.5 text-micro text-accent">You follow</span>}
                  <span className="min-w-0 truncate text-ink" title={f.company_name ?? ''}>
                    {f.company_name ?? '—'}
                  </span>
                  <span
                    className="ml-auto whitespace-nowrap font-mono text-micro text-ink-mute"
                    title={f.filing_date_source === 'collected' ? 'The day we stored this filing. The filing itself may be dated a day earlier.' : undefined}
                  >
                    {/* A filing date is a calendar day, sent as midnight UTC. As a
                        clock time it read "20:00" on every row -- the evening
                        before, in Eastern time. */}
                    {f.filing_date ? formatDate(f.filing_date) : <span className="font-sans">date not recorded</span>}
                    {f.filing_date_source === 'collected' && <span className="ml-1 font-sans" aria-hidden>~</span>}
                  </span>
                </div>
                <div className="mt-1 flex flex-wrap items-baseline gap-x-2 gap-y-1 text-ink-dim" title={f.summary || undefined}>
                  {/* Only a material filing earns a badge; a routine one is a quiet label, so the badge still means something. */}
                  {(() => {
                    const termWord = formTermWord(f.form_type);
                    const label = plainForm(f.form_type);
                    return (
                      <span
                        className={f.is_material_8k ? 'badge tone-caution' : 'text-micro text-ink-mute'}
                        title={`${f.form_type}. ${f.is_material_8k ? 'The platform judged this a material 8-K.' : 'Routine disclosure.'}`}
                      >
                        {f.is_material_8k && <IconAlert />}
                        {termWord ? <Term word={termWord}>{label}</Term> : label}
                      </span>
                    );
                  })()}
                  {/* The document, not a copy of it. The summary is the
                      platform's; the filing is the SEC's, and an analyst
                      acting on one needs the second. */}
                  {f.primary_doc_url ? (
                    <a
                      href={f.primary_doc_url}
                      target="_blank"
                      rel="noreferrer noopener"
                      className="min-w-0 flex-1 basis-56 text-ink-dim underline decoration-line-strong underline-offset-2 hover:text-accent"
                    >
                      <span className="line-clamp-2">{cleanSummary(f.summary) || 'Open the filing'}</span>
                    </a>
                  ) : (
                    <span className="min-w-0 flex-1 basis-56">{cleanSummary(f.summary)}</span>
                  )}
                  {f.items.length > 0 && (
                    <span className="flex flex-wrap gap-1 text-micro text-ink-mute">
                      {f.items.map((code) => {
                        const clean = code.trim();
                        const label = itemName(clean);
                        return (
                          <span
                            key={clean}
                            title={`SEC Item ${clean}`}
                            className="rounded border border-line bg-inset px-1.5 py-0.5"
                          >
                            {label} ({clean})
                          </span>
                        );
                      })}
                    </span>
                  )}
                </div>
              </li>
            ))}
          </ul>
        )}
      </div>
    </Card>
  );
}
