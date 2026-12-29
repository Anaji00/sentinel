'use client';

/**
 * Activist and large stakes near you (reports/Everyday reader features - 16 Dec.md, F4): who filed a 13D (activist) or 13G (passive)
 * stake in a company headquartered in the reader's state over the last 30 days, by city. Placed by the company's business address on
 * EDGAR; a company with no US address is placed nowhere. Public filings, shown as filed.
 */

import React from 'react';
import useSWR from 'swr';
import { fetcher } from '../lib/api';
import { failedWithout } from '../lib/dataHealth';
import { formWords, stakeWords, type Stakes } from '../lib/everyday';
import { Button } from './ui/Button';
import { PanelError } from './ui/PanelError';
import { LoadingLines } from './ui/Skeleton';
import { StockLink } from './StockDrawer';

export default function LocalStakes({ state }: { state: string }) {
  const { data, error } = useSWR<Stakes>(`/everyday/local/stakes?state=${state}`, fetcher, {
    revalidateOnFocus: false,
    // Company addresses are read every few hours; look again now and then while some are still to read.
    refreshInterval: (d) => (d && d.addresses_pending > 0 ? 600000 : 0),
  });
  const [city, setCity] = React.useState<string | null>(null);
  const [activistOnly, setActivistOnly] = React.useState(false);
  if (failedWithout(error, data)) return <PanelError what="stakes in local companies" inline />;
  if (!data) return <LoadingLines lines={4} label="Reading stake filings" />;
  if (data.status !== 'ok') return <p role="status" className="text-xs text-ink-mute">Stake filings for {data.state_name} could not be read just now.</p>;
  const rows = data.rows.filter((r) => (!city || r.city === city) && (!activistOnly || r.activist));
  const { summary } = data;
  return (
    <div className="space-y-2">
      <p className="text-xs text-ink">
        {summary.activist + summary.passive === 0
          ? `No stake filings on companies based in ${data.state_name} in the last ${data.days} days.`
          : `${summary.activist} activist and ${summary.passive} passive stake filings on ${summary.companies} companies based in ${data.state_name} in the last ${data.days} days.`}
      </p>
      {data.addresses_pending > 0 && (
        <p role="status" className="text-micro text-ink-mute">{data.addresses_pending} filings not placed yet; company addresses are read from EDGAR every few hours.</p>
      )}
      {summary.by_city.length > 0 && (
        <div className="flex flex-wrap items-center gap-1 text-micro">
          <Button variant="ghost" size="sm" pressed={activistOnly} onClick={() => setActivistOnly(!activistOnly)}>activist only</Button>
          <span className="text-ink-mute">City:</span>
          <Button variant="ghost" size="sm" pressed={city == null} onClick={() => setCity(null)}>all</Button>
          {summary.by_city.slice(0, 8).map((c) => (
            <Button key={c.city} variant="ghost" size="sm" pressed={city === c.city} onClick={() => setCity(c.city)}>
              {c.city} ({c.filings})
            </Button>
          ))}
        </div>
      )}
      <ul className="max-h-96 space-y-1 overflow-y-auto pr-1">
        {rows.slice(0, 60).map((r, i) => (
          <li key={r.accession ?? `${r.cik}-${i}`} className="text-micro">
            {r.url ? <a href={r.url} target="_blank" rel="noreferrer" className="text-ink hover:text-accent">{r.company ?? r.ticker ?? `CIK ${r.cik}`}</a>
              : <span className="text-ink">{r.company ?? r.ticker ?? `CIK ${r.cik}`}</span>}
            {r.ticker && (
              <>
                {' '}
                <StockLink ticker={r.ticker} className="font-mono text-ink-mute hover:text-accent" />
              </>
            )}
            <span className="text-ink-mute">
              {' · '}{r.city ?? 'city not stated'} · {r.holder ?? 'holder not stated'} · {stakeWords(r)} · {formWords(r)}
              {r.filed ? ` · filed ${r.filed}` : ''}
            </span>
          </li>
        ))}
      </ul>
      <p className="text-micro text-ink-mute">
        {data.basis} A 13D is filed by a holder of more than 5% who may seek to influence the company; a 13G by one who does not.
      </p>
    </div>
  );
}
