'use client';

/** A company's latest 8-K filings in its own words (/intel/eight-k; services/collector-filings/eight_k_text.py). Shown as plain text only. */

import React from 'react';
import useSWR from 'swr';
import { fetcher } from '../lib/api';
import { failedWithout } from '../lib/dataHealth';
import { itemName } from '../lib/filingItems';
import { formatDateTime } from '../lib/format';
import { safeUrl } from '../lib/whatChanged';
import { Disclosure } from './ui/Disclosure';
import { POLL } from './ui/DataProvider';
import { PanelError } from './ui/PanelError';
import { LoadingLines } from './ui/Skeleton';

export interface CompanyFiling {
  accession: string;
  form: string;
  filed_at: string | null;
  text_status: 'stored' | 'pending' | 'no_text' | 'parked';
  items: { item: string; text: string | null }[];
  release_text: string | null;
  release_cut: boolean;
  url: string | null;
  release_url: string | null;
}

const NO_TEXT: Record<string, string> = {
  pending: 'The text has not been read yet.',
  parked: 'The text could not be read.',
  no_text: 'No passage was found in the filing.',
};

function Source({ url, children }: { url: string | null; children: React.ReactNode }) {
  const href = safeUrl(url);
  return href ? (
    <a href={href} target="_blank" rel="noopener noreferrer" className="text-micro text-accent hover:underline">
      {children}
    </a>
  ) : null;
}

export function FilingsView({ filings }: { filings: CompanyFiling[] }) {
  if (filings.length === 0) {
    return <p className="text-xs text-ink-mute">No company filing stored. Filings are kept from 24 December 2026.</p>;
  }
  return (
    <ul className="divide-y divide-line/60">
      {filings.map((f) => {
        const said = f.items.filter((i) => i.text);
        const names = f.items.map((i) => itemName(i.item)).join(', ') || 'Company news';
        return (
          <li key={f.accession} className="space-y-1 py-2 text-xs">
            <p className="font-semibold text-ink">
              {names}
              {/\/A$/i.test(f.form) ? ' (update)' : ''}
            </p>
            <p className="flex flex-wrap items-center gap-x-3 text-micro text-ink-mute">
              <span>{f.filed_at ? formatDateTime(f.filed_at, 'America/New_York') : 'Filing time not known'}</span>
              <Source url={f.url}>Filing at the SEC</Source>
            </p>
            {f.text_status !== 'stored' && <p className="text-ink-mute">{NO_TEXT[f.text_status]}</p>}
            {(said.length > 0 || f.release_text) && (
              <Disclosure label="what the company wrote">
                {said.map((i) => (
                  <div key={i.item} className="space-y-0.5">
                    <h4 className="text-base font-semibold text-ink">{itemName(i.item)}</h4>
                    <p className="whitespace-pre-line break-words text-ink-dim">{i.text}</p>
                  </div>
                ))}
                {f.release_text && (
                  <div className="space-y-0.5">
                    <h4 className="text-base font-semibold text-ink">Press release</h4>
                    <p className="whitespace-pre-line break-words text-ink-dim">{f.release_text}</p>
                    {f.release_cut && <p className="text-micro text-ink-mute">Only the opening is stored.</p>}
                    <Source url={f.release_url}>Full release at the SEC</Source>
                  </div>
                )}
              </Disclosure>
            )}
          </li>
        );
      })}
    </ul>
  );
}

export function StockFilings({ ticker }: { ticker: string }) {
  const { data, error, mutate } = useSWR<{ filings: CompanyFiling[] }>(`/intel/eight-k/${encodeURIComponent(ticker)}`, fetcher, {
    refreshInterval: POLL.slow,
  });
  return (
    <section className="panel p-4 space-y-2">
      <h2 className="title-3 text-ink">What the company filed</h2>
      {failedWithout(error, data) ? (
        <PanelError inline what="the company's filings" onRetry={() => void mutate()} />
      ) : !data ? (
        <LoadingLines />
      ) : (
        <FilingsView filings={data.filings} />
      )}
    </section>
  );
}

export default StockFilings;
