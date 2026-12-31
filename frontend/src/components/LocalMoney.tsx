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
  PLACE_KEY, STATES, missingSources, moneyWords, oneAwardWords, parsePlace, pctWords, placeText, type CountySort,
  type Counties, type CountyDetail, type Place, type Raises,
} from '../lib/everyday';
import { usePreferences } from '../lib/preferences';
import CountyJobs from './CountyJobs';
import LocalCompanies from './LocalCompanies';
import LocalStakes from './LocalStakes';
import { Button } from './ui/Button';
import { PanelError } from './ui/PanelError';
import { LoadingLines } from './ui/Skeleton';

const VALID_STATE_CODES = new Set<string>(STATES.map(([code]) => code));

function usePlace(): [Place | null, (p: Place | null) => void] {
  const { prefs } = usePreferences();
  const [place, setPlace] = React.useState<Place | null>(null);
  const [loaded, setLoaded] = React.useState(false);
  const [cleared, setCleared] = React.useState(false);
  React.useEffect(() => {
    try {
      setPlace(parsePlace(window.localStorage.getItem(PLACE_KEY)));
    } catch {
      setPlace(null);
    } finally {
      setLoaded(true);
    }
  }, []);
  const save = React.useCallback((p: Place | null) => {
    setCleared(p === null);
    setPlace(p);
    try {
      if (p) window.localStorage.setItem(PLACE_KEY, placeText(p));
      else window.localStorage.removeItem(PLACE_KEY);
    } catch {
      /* private mode: the choice lasts for this visit only */
    }
  }, []);
  const accountState = prefs?.town?.state?.trim().toUpperCase() ?? '';
  const effectivePlace =
    place ?? (loaded && !cleared && VALID_STATE_CODES.has(accountState) ? { state: accountState, county: null } : null);
  return [effectivePlace, save];
}

function Awards({ title, rows }: { title: string; rows: CountyDetail['contracts'] }) {
  if (rows.length === 0) return null;
  return (
    <div className="space-y-1">
      <h4 className="text-base font-semibold text-ink">{title}</h4>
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
  const notYet = missingSources(data.sources, ['not_collected']);
  const change = pctWords(data.change_pct);
  return (
    <div className="border-t border-line py-3 space-y-3">
      <div>
        <h3 className="text-head font-bold leading-tight text-ink">{data.name ?? `County ${data.fips}`}, {data.state_name}</h3>
        <p className="text-xs text-ink">
          {moneyWords(data.amount)} of federal money in fiscal {data.fiscal_year}
          {data.per_capita != null ? `, ${moneyWords(data.per_capita)} a resident` : ''}
          {change ? `, ${change}` : ''}.
        </p>
        {data.rank && (
          <p className="text-micro text-ink-mute">
            {/* A per-resident rank driven by one recipient would read as the county getting the most help, so it is left out. */}
            {data.rank.per_capita && !data.one_award ? `#${data.rank.per_capita} per resident and ` : ''}#{data.rank.total} in total of {data.rank.of} counties in the state.
          </p>
        )}
        {data.one_award && (
          <p role="note" className="text-micro text-caution">
            {oneAwardWords(data.one_award)}. Most of this county&apos;s figure is that one recipient, not spending spread across residents.
            {data.one_award.url && <> <a href={data.one_award.url} target="_blank" rel="noreferrer" className="underline">See the award</a>.</>}
          </p>
        )}
        {missing && <p role="status" className="text-micro text-ink-mute">Could not be read: {missing}.</p>}
        {notYet && <p role="status" className="text-micro text-ink-mute">Not collected yet: {notYet}. Counties are filled in a batch every few hours, the most money first.</p>}
      </div>
      {data.agencies.length > 0 && (
        <div className="space-y-1">
          <h4 className="text-base font-semibold text-ink">Which agencies</h4>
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
  const [sort, setSort] = React.useState<CountySort>('total');
  const { data, error } = useSWR<Counties>(`/everyday/local/counties?state=${state}&sort=${sort}`, fetcher, { revalidateOnFocus: false });
  const [all, setAll] = React.useState(false);
  if (failedWithout(error, data)) return <PanelError what="county spending" inline />;
  if (!data) return <LoadingLines lines={4} label="Loading county spending" />;
  if (data.status === 'not_collected') return <p role="status" className="text-xs text-ink-mute">County spending for {data.state_name} is not collected yet; it is gathered once a day.</p>;
  if (data.status !== 'ok') return <p role="status" className="text-xs text-ink-mute">County spending for {data.state_name} could not be read just now.</p>;
  if (data.counties.length === 0) return <p role="status" className="text-xs text-ink-mute">USAspending lists no county spending for {data.state_name}.</p>;
  const rows = all ? data.counties : data.counties.slice(0, 12);
  const unchecked = data.counties.length - data.checked;
  return (
    <div className="space-y-2">
      <div className="flex flex-wrap items-center gap-1 text-micro">
        <span className="text-ink-mute">Order:</span>
        <Button variant="ghost" size="sm" pressed={sort === 'total'} onClick={() => setSort('total')}>most dollars</Button>
        <Button variant="ghost" size="sm" pressed={sort === 'per_resident'} onClick={() => setSort('per_resident')}>most per resident</Button>
      </div>
      <p className="text-micro text-ink-mute">
        Fiscal {data.fiscal_year} (October to September). Pick a county for its agencies and awards.
        {sort === 'per_resident' && ' Per resident leaves out any single recipient that got more than half a county\'s money.'}
        {sort === 'per_resident' && unchecked > 0 && ` ${unchecked} counties not checked for that yet are listed last.`}
      </p>
      <ul className="space-y-0.5">
        {rows.map((c) => (
          <li key={c.fips}>
            <Button variant="ghost" size="sm" pressed={county === c.fips} onClick={() => onCounty(c.fips)}
              className="w-full justify-between! gap-2 px-1! text-left hover:bg-accent/10">
              <span className="truncate text-ink">
                {c.name}
                {c.one_award && <span className="text-caution"> · {Math.round(c.one_award.share_pct)}% one recipient</span>}
                {sort === 'per_resident' && !c.checked && <span className="text-ink-mute"> · not checked yet</span>}
              </span>
              <span className="shrink-0 font-mono tabular-nums text-ink-mute">
                {sort === 'per_resident' && c.one_award
                  ? `${moneyWords(c.per_capita_without_one_award)}/person without it · `
                  : c.per_capita != null ? `${moneyWords(c.per_capita)}/person · ` : ''}
                {moneyWords(c.amount)}
              </span>
            </Button>
          </li>
        ))}
      </ul>
      {!all && data.counties.length > 12 && (
        <Button variant="link" onClick={() => setAll(true)} className="text-micro">All {data.counties.length} counties</Button>
      )}
    </div>
  );
}

function PrivateRaises({ state }: { state: string }) {
  const { data, error } = useSWR<Raises>(`/everyday/local/raises?state=${state}`, fetcher, {
    revalidateOnFocus: false,
    // The job reads filing documents every few hours; look again now and then while some are still to read.
    refreshInterval: (d) => (d && d.details_pending > 0 ? 600000 : 0),
  });
  const [city, setCity] = React.useState<string | null>(null);
  if (failedWithout(error, data)) return <PanelError what="private raises" inline />;
  if (!data) return <LoadingLines lines={4} label="Reading SEC Form D filings" />;
  if (data.status === 'not_collected' || data.total_filed == null) {
    return (
      <p role="status" className="text-xs text-ink-mute">
        {data.status === 'not_collected' ? `Filings for ${data.state_name} are not collected yet; they are gathered every few hours.`
          : `Filings for ${data.state_name} could not be read just now.`}
      </p>
    );
  }
  const rows = data.rows.filter((r) => !city || r.city === city);
  return (
    <div className="space-y-2">
      <p className="text-xs text-ink">
        {data.total_filed} private-offering notices filed by issuers in {data.state_name} from {data.from} to {data.to}
        {data.listed < data.total_filed ? ` (the latest ${data.listed} listed)` : ''}.
      </p>
      {data.details_pending > 0 && <p role="status" className="text-micro text-ink-mute">{data.details_pending} filings not read yet; the SEC documents are read every few hours.</p>}
      <div className="flex flex-wrap gap-1">
        {data.summary.by_category.map((c) => (
          <span key={c.category} className="rounded border border-line px-1.5 py-0.5 text-micro text-ink-mute">
            {c.label}: {c.count}{c.amount_sold > 0 ? ` · ${moneyWords(c.amount_sold)} sold` : ''}
          </span>
        ))}
      </div>
      <div className="flex flex-wrap items-center gap-1 text-micro">
        <span className="text-ink-mute">City:</span>
        <Button variant="ghost" size="sm" pressed={city == null} onClick={() => setCity(null)}>all</Button>
        {data.summary.by_city.slice(0, 10).map((c) => (
          <Button key={c.city} variant="ghost" size="sm" pressed={city === c.city} onClick={() => setCity(c.city)}>
            {c.city} ({c.count})
          </Button>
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
    <section aria-label="Money where you live" className="space-y-3 border-t border-line py-4">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <h2 className="title-3 text-ink">Money where you live</h2>
        <label className="flex items-center gap-2 text-micro text-ink-mute">
          State
          <select value={state} onChange={(e) => setPlace(e.target.value ? { state: e.target.value, county: null } : null)}
            className="rounded border border-line bg-page px-1 py-0.5 text-xs text-ink">
            <option value="">Pick a state</option>
            {STATES.map(([code, name]) => <option key={code} value={code}>{name}</option>)}
          </select>
        </label>
      </div>
      {!place ? (
        <p className="text-xs text-ink-mute">Pick your state to see where federal money goes in its counties, who raised private money there, jobs by county, and who took big stakes in local companies. Your choice stays in this browser.</p>
      ) : (
        <div className="grid gap-4 lg:grid-cols-2">
          <div className="space-y-3">
            <h3 className="text-head font-bold leading-tight text-ink">Federal spending by county</h3>
            {place.county && <County fips={place.county} />}
            <CountyList state={place.state} county={place.county} onCounty={(f) => setPlace({ state: place.state, county: f })} />
          </div>
          <div className="space-y-3">
            <h3 className="text-head font-bold leading-tight text-ink">Private money raised (last two weeks)</h3>
            <PrivateRaises key={place.state} state={place.state} />
          </div>
          <div className="space-y-3">
            <h3 className="text-head font-bold leading-tight text-ink">Jobs and unemployment by county</h3>
            <CountyJobs state={place.state} county={place.county} onCounty={(f) => setPlace({ state: place.state, county: f })} />
          </div>
          <div className="space-y-3">
            <h3 className="text-head font-bold leading-tight text-ink">Big stakes in local companies (last 30 days)</h3>
            <LocalStakes key={place.state} state={place.state} />
          </div>
          <div className="space-y-3">
            <h3 className="text-head font-bold leading-tight text-ink">Companies based here (last 30 days)</h3>
            <LocalCompanies state={place.state} />
          </div>
        </div>
      )}
      <p className="text-micro text-ink-mute">
        Federal figures: USAspending.gov, by where the work is done. Private raises: SEC Form D notices, which funds and companies file
        when they sell securities privately. Jobs: BLS county estimates. Stakes: SEC Schedule 13D and 13G filings. Public records, shown
        as filed; nothing here is advice.
      </p>
    </section>
  );
}
