'use client';

/**
 * Companies based near you (17 Dec 2026, expansions N3 and N8): stocks with a numbers card whose EDGAR business address is in the
 * reader's state, by city, with their last 30 days of filings and insider trades and their next report date. The address is the
 * company's head office, not where it operates. Public records, shown as filed.
 */

import React from 'react';
import useSWR from 'swr';
import { fetcher } from '../lib/api';
import { failedWithout } from '../lib/dataHealth';
import { reportWords, type LocalCompanies as Companies } from '../lib/everyday';
import { Button } from './ui/Button';
import { PanelError } from './ui/PanelError';
import { StockLink } from './StockDrawer';
import { LoadingLines } from './ui/Skeleton';

export default function LocalCompanies({ state }: { state: string }) {
  const [city, setCity] = React.useState<string | null>(null);
  const url = `/everyday/local/companies?state=${state}${city ? `&city=${encodeURIComponent(city)}` : ''}`;
  const { data, error } = useSWR<Companies>(url, fetcher, { revalidateOnFocus: false });
  React.useEffect(() => setCity(null), [state]);
  if (failedWithout(error, data)) return <PanelError what="companies near you" inline />;
  if (!data) return <LoadingLines lines={4} label="Reading local companies" />;
  if (data.status === 'not_collected')
    return <p role="status" className="text-xs text-ink-mute">Company addresses are still being read from EDGAR; this fills in within a day.</p>;
  if (data.status !== 'ok') return <p role="status" className="text-xs text-ink-mute">Companies in {data.state_name} could not be read just now.</p>;
  return (
    <div className="space-y-2">
      <p className="text-xs text-ink">
        {data.companies_in_state === 0
          ? `No covered company has its head office in ${data.state_name}.`
          : `${data.companies_in_state} covered companies have their head office in ${data.state_name}.`}
      </p>
      {data.by_city.length > 1 && (
        <div className="flex flex-wrap items-center gap-1 text-micro">
          <span className="text-ink-mute">City:</span>
          <Button variant="ghost" size="sm" pressed={city == null} onClick={() => setCity(null)}>all</Button>
          {data.by_city.slice(0, 10).map((c) => (
            <Button key={c.city} variant="ghost" size="sm" pressed={city === c.city} onClick={() => setCity(c.city)}>
              {c.city} ({c.companies})
            </Button>
          ))}
        </div>
      )}
      <ul className="max-h-96 space-y-2 overflow-y-auto pr-1">
        {data.rows.slice(0, 80).map((r) => (
          <li key={r.ticker} className="text-micro">
            <StockLink ticker={r.ticker} className="font-mono font-semibold text-ink hover:text-accent" />
            <span className="text-ink-dim"> {r.name ?? ''}</span>
            <span className="text-ink-mute"> · {r.city ?? 'city not stated'}{reportWords(r.next_report) ? ` · ${reportWords(r.next_report)}` : ''}</span>
            {[...r.filings.map((f) => ({ ...f, kind: f.form ?? 'Filing' })), ...r.insider_trades.map((f) => ({ ...f, kind: 'Insider' }))].map((f, i) => (
              <span key={i} className="block truncate pl-3 text-ink-mute">
                {f.at ? `${f.at.slice(0, 10)} · ` : ''}{f.kind}:{' '}
                {f.url ? <a href={f.url} target="_blank" rel="noreferrer" className="hover:text-accent">{f.headline ?? 'filing'}</a> : f.headline}
              </span>
            ))}
          </li>
        ))}
      </ul>
      <p className="text-micro text-ink-mute">{data.basis} Filings and insider trades from the last {data.days} days, three of each at most.</p>
    </div>
  );
}
