'use client';

/**
 * Money where you live: federal spending in your state's counties (USAspending, by where the work is done), one county's agencies and
 * largest awards, and the private money raised by companies and funds in your state (SEC Form D): private equity, venture, hedge and
 * real-estate funds, and companies. The place you pick is kept in this browser only.
 */

import React from 'react';
import useSWR from 'swr';
import { fetcher } from '../lib/api';
import { failedWithout } from '../lib/dataHealth';
import {
  PLACE_KEY, STATES, missingSources, moneyWords, parsePlace, pctWords,
  type Counties, type CountyDetail, type Place, type Raises,
} from '../lib/everyday';
import { PanelError } from './ui/PanelError';
import { LoadingLines } from './ui/Skeleton';

function usePlace(): [Place | null, (p: Place | null) => void] {
  const [place, setPlace] = React.useState<Place | null>(null);
  React.useEffect(() => {
    try {
      setPlace(parsePlace(window.localStorage.getItem(PLACE_KEY)));
    } catch {
      setPlace(null);
    }
  }, []);
  const save = React.useCallback((p: Place | null) => {
    setPlace(p);
    try {
      if (p) window.localStorage.setItem(PLACE_KEY, JSON.stringify(p));
      else window.localStorage.removeItem(PLACE_KEY);
    } catch {
      /* private mode: the choice lasts for this visit only */
    }
  }, []);
  return [place, save];
}

function Awards({ title, rows }: { title: string; rows: CountyDetail['contracts'] }) {
  if (rows.length === 0) return null;
  return (
    <div className="space-y-1">
      <h4 className="text-xs font-semibold text-ink">{title}</h4>
      <ul className="space-y-1">
        {rows.slice(0, 6).map((a, i) => (
          <li key={`${a.award_id}-${i}`} className="text-micro">
            <span className="font-mono tabular-nums text-ink">{moneyWords(a.amount)}</span>{' '}
            {a.url ? <a href={a.url} target="_blank" rel="noreferrer" className="text-ink hover:text-accent">{a.recipient}</a> : <span className="text-ink">{a.recipient}</span>}
            <span className="text-ink-mute"> · {a.agency ?? 'agency not stated'}{a.description ? ` · ${a.description.toLowerCase()}` : ''}</span>
          </li>
        ))}
      </ul>
    </div>
  );
}

function County({ fips }: { fips: string }) {
  const { data, error } = useSWR<CountyDetail>(`/everyday/local/county/${fips}`, fetcher, { revalidateOnFocus: false });
  if (failedWithout(error, data)) return <PanelError what="this county" inline />;
  if (!data) return <LoadingLines lines={3} label="Loading the county" />;
  const missing = missingSources(data.sources);
  const change = pctWords(data.change_pct);
  return (
    <div className="space-y-3 rounded border border-line p-3">
      <div>
        <h3 className="text-sm font-semibold text-ink">{data.name ?? `County ${data.fips}`}, {data.state_name}</h3>
        <p className="text-xs text-ink">
          {moneyWords(data.amount)} of federal money in fiscal {data.fiscal_year}
          {data.per_capita != null ? `, ${moneyWords(data.per_capita)} a resident` : ''}
          {change ? `, ${change}` : ''}.
        </p>
        {data.rank && (
          <p className="text-micro text-ink-mute">
            {data.rank.per_capita ? `#${data.rank.per_capita} per resident and ` : ''}#{data.rank.total} in total of {data.rank.of} counties in the state.
          </p>
        )}
        {missing && <p role="status" className="text-micro text-ink-mute">Could not be read just now: {missing}.</p>}
      </div>
      {data.agencies.length > 0 && (
        <div className="space-y-1">
          <h4 className="text-xs font-semibold text-ink">Which agencies</h4>
          <ul className="space-y-0.5">
            {data.agencies.slice(0, 6).map((a) => (
              <li key={a.agency} className="flex justify-between gap-2 text-micro">
                <span className="truncate text-ink">{a.agency}</span>
                <span className="shrink-0 font-mono tabular-nums text-ink-mute">{moneyWords(a.amount)}</span>
              </li>
            ))}
          </ul>
        </div>
      )}
      <Awards title="Largest contracts" rows={data.contracts} />
      <Awards title="Largest grants" rows={data.grants} />
      <p className="text-micro text-ink-mute">Award amounts are each award&apos;s full value over its life, for awards with spending in the year.</p>
    </div>
  );
}

function CountyList({ state, county, onCounty }: { state: string; county: string | null; onCounty: (f: string) => void }) {
  const { data, error } = useSWR<Counties>(`/everyday/local/counties?state=${state}`, fetcher, { revalidateOnFocus: false });
  const [all, setAll] = React.useState(false);
  if (failedWithout(error, data)) return <PanelError what="county spending" inline />;
  if (!data) return <LoadingLines lines={4} label="Loading county spending" />;
  if (data.counties.length === 0) return <p role="status" className="text-xs text-ink-mute">USAspending lists no county spending for {data.state_name}.</p>;
  const rows = all ? data.counties : data.counties.slice(0, 12);
  return (
    <div className="space-y-2">
      <p className="text-micro text-ink-mute">Fiscal {data.fiscal_year} (October to September), most per resident first. Pick a county for its agencies and awards.</p>
      <ul className="space-y-0.5">
        {rows.map((c) => (
          <li key={c.fips}>
            <button type="button" onClick={() => onCounty(c.fips)}
              className={`flex w-full justify-between gap-2 rounded px-1 text-left text-micro hover:bg-accent/10 ${county === c.fips ? 'bg-accent/15' : ''}`}>
              <span className="truncate text-ink">{c.name}</span>
              <span className="shrink-0 font-mono tabular-nums text-ink-mute">
                {c.per_capita != null ? `${moneyWords(c.per_capita)}/person · ` : ''}{moneyWords(c.amount)}
              </span>
            </button>
          </li>
        ))}
      </ul>
      {!all && data.counties.length > 12 && (
        <button type="button" onClick={() => setAll(true)} className="text-micro text-accent hover:underline">All {data.counties.length} counties</button>
      )}
    </div>
  );
}

function PrivateRaises({ state }: { state: string }) {
  const { data, error } = useSWR<Raises>(`/everyday/local/raises?state=${state}&days=14`, fetcher, {
    revalidateOnFocus: false,
    // Documents are read a few dozen at a time; ask again while some are still to read.
    refreshInterval: (d) => (d && d.details_pending > 0 ? 20000 : 0),
  });
  const [city, setCity] = React.useState<string | null>(null);
  if (failedWithout(error, data)) return <PanelError what="private raises" inline />;
  if (!data) return <LoadingLines lines={4} label="Reading SEC Form D filings" />;
  const rows = data.rows.filter((r) => !city || r.city === city);
  return (
    <div className="space-y-2">
      <p className="text-xs text-ink">
        {data.total_filed} private-offering notices filed by issuers in {data.state_name} from {data.from} to {data.to}
        {data.listed < data.total_filed ? ` (the latest ${data.listed} listed)` : ''}.
      </p>
      {data.details_pending > 0 && <p role="status" className="text-micro text-ink-mute">Reading {data.details_pending} more filings from the SEC…</p>}
      <div className="flex flex-wrap gap-1">
        {data.summary.by_category.map((c) => (
          <span key={c.category} className="rounded border border-line px-1.5 py-0.5 text-micro text-ink-mute">
            {c.label}: {c.count}{c.amount_sold > 0 ? ` · ${moneyWords(c.amount_sold)} sold` : ''}
          </span>
        ))}
      </div>
      <div className="flex flex-wrap items-center gap-1 text-micro">
        <span className="text-ink-mute">City:</span>
        <button type="button" onClick={() => setCity(null)} className={city == null ? 'text-accent' : 'text-ink-mute hover:text-ink'}>all</button>
        {data.summary.by_city.slice(0, 10).map((c) => (
          <button key={c.city} type="button" onClick={() => setCity(c.city)}
            className={city === c.city ? 'text-accent' : 'text-ink-mute hover:text-ink'}>
            {c.city} ({c.count})
          </button>
        ))}
      </div>
      <ul className="max-h-96 space-y-1 overflow-y-auto pr-1">
        {rows.slice(0, 80).map((r) => (
          <li key={r.accession} className="text-micro">
            <a href={r.url} target="_blank" rel="noreferrer" className="text-ink hover:text-accent">{r.name}</a>
            <span className="text-ink-mute">
              {' · '}{r.city ?? 'city not stated'}
              {r.label ? ` · ${r.label}` : ''}
              {r.industry && r.category === 'company' ? ` (${r.industry})` : ''}
              {r.amount_sold != null && r.amount_sold > 0 ? ` · ${moneyWords(r.amount_sold)} sold` : ''}
              {r.investors ? ` · ${r.investors} investor${r.investors === 1 ? '' : 's'}` : ''}
              {r.amendment ? ' · update to an earlier filing' : ''}
            </span>
          </li>
        ))}
      </ul>
      <p className="text-micro text-ink-mute">{data.basis} Only the issuer is shown; the people named on a filing are not.</p>
    </div>
  );
}

export default function LocalMoney() {
  const [place, setPlace] = usePlace();
  const state = place?.state ?? '';
  return (
    <section aria-label="Money where you live" className="space-y-3 rounded-md border border-line bg-raised p-4">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <h2 className="text-sm font-semibold text-ink">Money where you live</h2>
        <label className="flex items-center gap-2 text-micro text-ink-mute">
          State
          <select value={state} onChange={(e) => setPlace(e.target.value ? { state: e.target.value, county: null } : null)}
            className="rounded border border-line bg-base px-1 py-0.5 text-xs text-ink">
            <option value="">Pick a state</option>
            {STATES.map(([code, name]) => <option key={code} value={code}>{name}</option>)}
          </select>
        </label>
      </div>
      {!place ? (
        <p className="text-xs text-ink-mute">Pick your state to see where federal money goes in its counties and who raised private money there. Your choice stays in this browser.</p>
      ) : (
        <div className="grid gap-4 lg:grid-cols-2">
          <div className="space-y-3">
            <h3 className="text-xs font-semibold text-ink">Federal spending by county</h3>
            {place.county && <County fips={place.county} />}
            <CountyList state={place.state} county={place.county} onCounty={(f) => setPlace({ state: place.state, county: f })} />
          </div>
          <div className="space-y-3">
            <h3 className="text-xs font-semibold text-ink">Private money raised (last two weeks)</h3>
            <PrivateRaises state={place.state} />
          </div>
        </div>
      )}
      <p className="text-micro text-ink-mute">
        Federal figures: USAspending.gov, by where the work is done. Private raises: SEC Form D notices, which funds and companies file
        when they sell securities privately. Public records, shown as filed; nothing here is advice.
      </p>
    </section>
  );
}
