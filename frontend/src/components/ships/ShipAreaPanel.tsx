'use client';

/**
 * One watched place: what the newest satellite pass found, its chart, and the ship or hull picked on it. `ShipDesk` is the same in a
 * dialog over the world map, with the other places and the list of marked ships beside it.
 */

import React, { useEffect, useRef, useState } from 'react';
import useSWR from 'swr';
import { fetcher } from '../../lib/api';
import { capitalised, formatNumber } from '../../lib/format';
import { byLength, lengthNote, lengthWords, lengthUnclear } from '../../lib/places';
import {
  isLargeShip,
  MARK_LABEL,
  passWords,
  reportingWords,
  trackerLowWords,
  insideLowWords,
  shipName,
  verdictWords,
  type MarkKind,
  type Ship,
  type ShipArea,
  type ShipAreaResponse,
  type ShipContactDetail,
  type ShipDetail,
  type ShipRegisterResponse,
  type Sighting,
} from '../../lib/ships';
import { safeUrl } from '../../lib/whatChanged';
import { Button } from '../ui/Button';
import { ClockTime } from '../ui/ClockTime';
import { POLL } from '../ui/DataProvider';
import { EmptyState } from '../ui/EmptyState';
import { Input } from '../ui/Input';
import { useDialog } from '../ui/useDialog';
import { HeardShips } from './HeardShips';
import { ShipChart } from './ShipChart';

const LISTED = 12;

type Picked = { kind: 'contact'; label: string } | { kind: 'ship'; key: string } | null;

function Marks({ ship }: { ship: Ship }) {
  if (ship.marks.length === 0) return null;
  return (
    <ul className="space-y-1.5">
      {ship.marks.map((m) => {
        const link = safeUrl(m.url);
        const tone = m.mark === 'sanctioned' ? 'border-negative/60' : m.mark === 'gulf_regular' ? 'border-line-strong' : 'border-caution/60';
        return (
          <li key={`${m.mark}:${m.source}`} className={`border-l-2 pl-2 ${tone}`}>
            <span className="font-semibold text-ink">{MARK_LABEL[m.mark]}</span>
            <span className="block text-ink-dim">
              {m.why}{' '}
              {link && (
                <a href={link} target="_blank" rel="noopener noreferrer" className="text-accent underline">
                  Source
                </a>
              )}
            </span>
          </li>
        );
      })}
    </ul>
  );
}

function ShipFacts({ ship }: { ship: Ship }) {
  const facts = [
    ship.vessel_type,
    ship.flag && `flag ${ship.flag}`,
    ship.length_m && `${formatNumber(ship.length_m, { decimals: 0 })} m`,
    ship.imo && `IMO ${ship.imo}`,
    ship.destination && `says it is going to ${ship.destination}`,
  ].filter(Boolean);
  return (
    <>
      {facts.length > 0 && <p className="text-ink-dim">{facts.join(', ')}</p>}
      {ship.last_seen && (
        <p className="text-ink-dim">
          Last reported <ClockTime value={ship.last_seen} withDate withZone seconds={false} />
          {ship.speed_kn !== null && `, at ${formatNumber(ship.speed_kn, { decimals: 0 })} knots`}
        </p>
      )}
    </>
  );
}

function Seen({ history }: { history: Sighting[] }) {
  const days = Array.from(new Set(history.map((h) => h.seen_at.slice(0, 10))));
  if (days.length < 2) return null;
  return (
    <p className="text-ink-dim">
      Seen on {days.length} days since {days[days.length - 1]}.
    </p>
  );
}

function ContactCard({ label }: { label: string }) {
  const { data, error } = useSWR<ShipContactDetail>(`/ships/contacts/${label}`, fetcher);
  if (error) return <EmptyState kind="error" title="This ship could not be loaded" />;
  if (!data) return <EmptyState kind="loading" title="Loading the ship" />;
  return (
    <div className="space-y-2 text-xs">
      <p className="text-sm font-semibold text-ink">{data.verdict === 'one' && data.ship ? shipName(data.ship) : `Contact ${data.label}`}</p>
      {data.picture && (
        <figure>
          {/* A 10 m satellite crop delivered as data: there is no address for an image loader to resize. */}
          {/* eslint-disable-next-line @next/next/no-img-element */}
          <img src={data.picture} alt={`Satellite picture of ${data.label}`} className="w-full rounded border border-line" />
          <figcaption className="mt-1 text-micro text-ink-mute">
            Taken from space <ClockTime value={data.picture_taken} withDate withZone seconds={false} />. The camera sees nothing smaller than about 10 m.
          </figcaption>
        </figure>
      )}
      <p className="text-ink-dim">
        {data.fixed ? 'Seen in' : `${capitalised(lengthWords(data))}${lengthUnclear(data) ? '' : ' long'}, measured from`} the {data.source === 'photo' ? 'photo' : 'radar picture'} at{' '}
        <ClockTime value={data.seen_at} withDate withZone seconds={false} />. {!data.fixed && lengthNote(data)}
      </p>
      <p className="text-ink">{verdictWords(data)}</p>
      {data.ship && (
        <>
          <ShipFacts ship={data.ship} />
          <Marks ship={data.ship} />
        </>
      )}
      <Seen history={data.history} />
    </div>
  );
}

function ShipCard({ shipKey }: { shipKey: string }) {
  const { data, error } = useSWR<ShipDetail>(`/ships/register/${shipKey}`, fetcher);
  if (error) return <EmptyState kind="error" title="This ship could not be loaded" />;
  if (!data) return <EmptyState kind="loading" title="Loading the ship" />;
  return (
    <div className="space-y-2 text-xs">
      <p className="text-sm font-semibold text-ink">{shipName(data)}</p>
      <ShipFacts ship={data} />
      <Marks ship={data} />
      <Seen history={data.history} />
    </div>
  );
}

const KEY: [string, string][] = [
  ['text-ink', 'Ship with no name'],
  ['text-accent', 'Ship we can name'],
  ['text-negative', 'On the US sanctions list'],
  ['text-caution', 'Marked for another reason'],
  ['text-positive', 'Reported position, a ring'],
];

export function ShipAreaPanel({ areaKey, initialShip = null }: { areaKey: string; initialShip?: string | null }) {
  const { data, error } = useSWR<ShipAreaResponse>(`/ships/areas/${areaKey}`, fetcher, { refreshInterval: POLL.slow });
  const [picked, setPicked] = useState<Picked>(initialShip ? { kind: 'ship', key: initialShip } : null);
  const card = useRef<HTMLElement>(null);
  // On a phone the card is below the chart, so a tap would seem to do nothing.
  useEffect(() => {
    if (picked) card.current?.scrollIntoView?.({ block: 'nearest', behavior: 'smooth' });
  }, [picked]);
  if (error && !data) return <EmptyState kind="error" title="The ships here could not be loaded" detail="The satellite record did not answer. It is tried again on its own." />;
  if (!data) return <EmptyState kind="loading" title="Loading the ships" />;

  const usable = data.passes.filter((p) => p.status === 'done');
  // The chart shows the newest pass that could see the water, which may be older than the newest pass.
  const shown = usable.find((p) => p.scene === data.latest?.scene) ?? usable[0] ?? null;
  const clouded = data.latest !== null && data.latest.status !== 'done' && shown !== null;
  const reporting = reportingWords(shown);
  const trackerLow = trackerLowWords(data.tracker_low) ?? insideLowWords(data.inside_low);
  const listed = [...data.contacts].filter(isLargeShip).sort((a, b) => Number(b.verdict === 'one') - Number(a.verdict === 'one') || byLength(a, b));

  return (
    <div className="grid gap-4 lg:grid-cols-[minmax(0,1fr)_18rem]">
      <div className="min-w-0 space-y-2">
        <p className="text-sm text-ink">
          {clouded && `${passWords(data.latest)} Before that: `}
          {passWords(shown ?? data.latest)}
          {shown?.seen_at && (
            <span className="text-ink-mute">
              {' '}
              <ClockTime value={shown.seen_at} withDate withZone seconds={false} />
            </span>
          )}
        </p>
        <ShipChart
          area={data}
          selected={picked ? (picked.kind === 'contact' ? picked.label : picked.key) : null}
          onContact={(label) => setPicked({ kind: 'contact', label })}
          onShip={(key) => setPicked({ kind: 'ship', key })}
        />
        <ul className="flex flex-wrap gap-x-4 gap-y-1 text-micro text-ink-dim">
          {KEY.map(([tone, words]) => (
            <li key={words} className="flex items-center gap-1.5">
              <span aria-hidden="true" className={`${tone} ${tone === 'text-positive' ? 'h-2 w-2 rounded-full border border-current' : 'h-1.5 w-3 rounded-sm bg-current'}`} />
              {words}
            </li>
          ))}
        </ul>
        <p className="text-micro text-ink-mute">Ships are drawn larger than life so that you can see them.</p>
        {trackerLow && <p className="text-xs text-caution">{trackerLow}</p>}
        {reporting && <p className="text-xs text-ink-dim">{reporting}</p>}
        <p className="text-micro text-ink-mute">
          Open sky for photos here in November and December: {data.clear}. Radar sees through cloud. {data.credit}
        </p>
      </div>

      <div className="min-w-0 space-y-4">
        {picked ? (
          <section ref={card} className="min-h-80 rounded-md border border-line p-3">
            {picked.kind === 'contact' ? <ContactCard key={picked.label} label={picked.label} /> : <ShipCard key={picked.key} shipKey={picked.key} />}
          </section>
        ) : (
          <p className="text-xs text-ink-dim">Pick a ship on the chart to see its photo, its name if we have one, and why it is marked.</p>
        )}
        {listed.length > 0 && (
          <section>
            <h3 className="text-head font-bold leading-tight text-ink">Large ships in the picture</h3>
            <ul className="mt-1 divide-y divide-line">
              {listed.slice(0, LISTED).map((c) => (
                <li key={c.label}>
                  <Button variant="ghost" size="sm" className="w-full" onClick={() => setPicked({ kind: 'contact', label: c.label })}>
                    <span className="flex w-full items-baseline justify-between gap-2 py-0.5 text-left text-xs">
                      <span className="min-w-0 truncate">{c.verdict === 'one' && c.ship ? shipName(c.ship) : c.label}</span>
                      <span className="shrink-0 tabular-nums">{lengthWords(c)}</span>
                    </span>
                  </Button>
                </li>
              ))}
            </ul>
            {listed.length > LISTED && <p className="pt-1 text-micro text-ink-mute">{listed.length - LISTED} more are on the chart.</p>}
          </section>
        )}
        <HeardShips heard={data.heard_last} />
        {usable.length > 1 && (
          <section>
            <h3 className="text-head font-bold leading-tight text-ink">Large ships, pass by pass</h3>
            <ul className="mt-1 space-y-0.5 text-xs text-ink-dim">
              {usable.slice(0, 8).map((p) => (
                <li key={p.scene} className="flex justify-between gap-2">
                  <span>
                    <ClockTime value={p.seen_at} withDate seconds={false} />, {p.source}
                    {p.searched !== null && p.searched < 0.95 && `, ${Math.round(p.searched * 100)}% visible`}
                  </span>
                  <span className="tabular-nums text-ink">{p.large_hulls ?? 0}</span>
                </li>
              ))}
            </ul>
            {usable.some((p) => p.source === 'radar') && (
              <p className="pt-1 text-micro text-ink-mute">Radar counts leave out ships tied up at a jetty or terminal, because radar can&apos;t tell them apart from it.</p>
            )}
          </section>
        )}
      </div>
    </div>
  );
}

function MarkedShips() {
  const [mark, setMark] = useState<MarkKind | ''>('');
  const [typed, setTyped] = useState('');
  const [open, setOpen] = useState<string | null>(null);
  const q = typed.trim();
  const params = new URLSearchParams({ limit: '100' });
  if (mark) params.set('mark', mark);
  if (q.length >= 2) params.set('q', q);
  const { data, error } = useSWR<ShipRegisterResponse>(`/ships/register?${params.toString()}`, fetcher, { keepPreviousData: true });
  return (
    <div className="space-y-3">
      <div className="flex flex-wrap items-end gap-2">
        <Input label="Find a ship by name, IMO or radio number" value={typed} maxLength={60} onChange={(e) => setTyped(e.target.value)} containerClassName="w-full sm:w-80" />
        {(Object.keys(MARK_LABEL) as MarkKind[])
          .filter((m) => data?.marked[m])
          .map((m) => (
            <Button key={m} size="sm" pressed={mark === m} onClick={() => setMark(mark === m ? '' : m)}>
              {MARK_LABEL[m]} ({data?.marked[m]})
            </Button>
          ))}
      </div>
      {error && !data ? (
        <EmptyState kind="error" title="The ship list could not be loaded" />
      ) : !data ? (
        <EmptyState kind="loading" title="Loading the ship list" />
      ) : data.ships.length === 0 ? (
        <EmptyState kind="empty" title="No ship matches" detail={data.total === 0 ? 'Names come from the public ship tracker, which is not switched on yet.' : undefined} />
      ) : (
        <ul className="divide-y divide-line">
          {data.ships.map((s) => (
            <li key={s.ship_key}>
              <Button
                variant="ghost"
                size="sm"
                className="w-full"
                aria-expanded={open === s.ship_key}
                onClick={() => setOpen(open === s.ship_key ? null : s.ship_key)}
              >
                <span className="flex w-full flex-wrap items-baseline justify-between gap-x-3 py-1 text-left text-xs">
                  <span className="font-semibold text-ink">{shipName(s)}</span>
                  <span className="text-ink-dim">{s.marks.map((m) => MARK_LABEL[m.mark]).join(', ')}</span>
                </span>
              </Button>
              {open === s.ship_key && (
                <div className="pb-3">
                  <ShipCard shipKey={s.ship_key} />
                </div>
              )}
            </li>
          ))}
        </ul>
      )}
    </div>
  );
}

/** Which view the desk opens on: a place, a place with one ship picked, or the list. */
export interface ShipDeskView {
  area: string | null;
  ship?: string | null;
}

export function ShipDesk({ areas, view, onView, onClose }: { areas: ShipArea[]; view: ShipDeskView; onView: (v: ShipDeskView) => void; onClose: () => void }) {
  const area = areas.find((a) => a.key === view.area) ?? null;
  const title = area ? `Ships: ${area.name}` : 'Ships we know';
  const dialog = useDialog(true, onClose, title);
  return (
    <div className="fade-in fixed inset-0 z-[80] flex items-start justify-center overflow-y-auto bg-black/60 p-3 sm:p-6" {...dialog.overlayProps}>
      <div className="w-full max-w-6xl space-y-4 rounded-lg border border-line-strong bg-raised p-5 shadow-overlay" {...dialog.panelProps}>
        <div className="flex items-center justify-between gap-3">
          <h2 className="title-3 text-ink">{title}</h2>
          <Button size="sm" onClick={onClose}>
            Close
          </Button>
        </div>
        <div className="flex flex-wrap gap-1.5">
          {areas.map((a) => (
            <Button key={a.key} size="sm" pressed={a.key === view.area} onClick={() => onView({ area: a.key })}>
              {a.name}
            </Button>
          ))}
          <Button size="sm" pressed={!area} onClick={() => onView({ area: null })}>
            All ships
          </Button>
        </div>
        {area ? (
          <ShipAreaPanel key={`${area.key}:${view.ship ?? ''}`} areaKey={area.key} initialShip={view.ship ?? null} />
        ) : view.ship ? (
          <ShipCard key={view.ship} shipKey={view.ship} />
        ) : (
          <MarkedShips />
        )}
      </div>
    </div>
  );
}
