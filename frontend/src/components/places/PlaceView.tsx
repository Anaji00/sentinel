'use client';

/**
 * One sensitive place: a verdict, why, the map, then what each source says. Every section takes its own slice of the data,
 * so the page can be laid out again without touching how anything is read.
 */

import React from 'react';
import useSWR from 'swr';
import { fetcher, getBaseUrl } from '../../lib/api';
import { formatNumber } from '../../lib/format';
import { failedWithout } from '../../lib/dataHealth';
import {
  attackOutcome,
  countWords,
  emptyWords,
  hullWords,
  plantWords,
  shipsADay,
  shipsSeen,
  shipWords,
  VERDICT_WORDS,
  type MilitaryAircraft,
  type PlacePage,
  type PlantHeat,
  type PlaceReplay,
  type SearchedWater,
  type SeenHull,
  type ShipAttack,
} from '../../lib/places';
import { useReplay } from '../../lib/useReplay';
import { ClockTime } from '../ui/ClockTime';
import { POLL } from '../ui/DataProvider';
import { Disclosure } from '../ui/Disclosure';
import { PageHeader } from '../ui/PageHeader';
import { PanelError } from '../ui/PanelError';
import { LoadingLines } from '../ui/Skeleton';
import { TimeScrubber } from '../ui/TimeScrubber';
import { Updated } from '../ui/Updated';
import { PlaceMap, type LayerKey } from './PlaceMap';
import { ShipsSection } from './ShipsSection';
import { TimeChart } from './TimeChart';

const CRISES: Record<string, { day: string; label: string }[]> = {
  hormuz: [{ day: '2026-02-28', label: 'War begins' }],
  'bab-el-mandeb': [
    { day: '2023-11-19', label: 'Houthi attacks begin' },
    { day: '2026-07-22', label: 'Blockade announced' },
  ],
  suez: [
    { day: '2023-11-19', label: 'Houthi attacks begin' },
    { day: '2026-07-22', label: 'Blockade announced' },
  ],
  'black-sea': [{ day: '2022-02-24', label: 'Invasion begins' }],
};

function Section({ title, children }: { title: string; children: React.ReactNode }) {
  return (
    <section aria-label={title} className="space-y-3">
      <h2 className="font-serif text-2xl text-ink">{title}</h2>
      {children}
    </section>
  );
}

export function VerdictLine({ place }: { place: Pick<PlacePage, 'verdict' | 'headline' | 'reasons'> }) {
  const v = VERDICT_WORDS[place.verdict];
  return (
    <div className="space-y-2">
      <p className={`font-serif text-4xl ${v.tone}`}>{v.word}</p>
      <p className="max-w-prose text-base text-ink">{place.headline}</p>
      <ul className="max-w-prose space-y-0.5 text-xs text-ink-dim">
        {place.reasons.map((r) => (
          <li key={r}>{r}</li>
        ))}
      </ul>
      <Disclosure label="how this word is chosen">
        <p className="max-w-prose text-xs text-ink-mute">
          Fixed rules, not a model. Open: at least 70% of normal traffic and no attack on a ship this week. Closed: under 10% on every
          count, with at least two counts. Restricted: anything between, or normal traffic with attacks. Unclear: no fresh count, one low
          count alone, or counts that disagree completely. The highest count decides, because every count misses ships that switch off their
          signal and none invents ships.
        </p>
      </Disclosure>
    </div>
  );
}

function Tile({ label, value, note }: { label: string; value: string; note?: string }) {
  return (
    <div className="space-y-0.5 border-t border-line pt-2">
      <p className="text-xs text-ink-mute">{label}</p>
      <p className="text-xl tabular-nums text-ink">{value}</p>
      {note && <p className="text-xs text-ink-dim">{note}</p>}
    </div>
  );
}

function Tiles({ place }: { place: PlacePage }) {
  const planes = place.aircraft;
  const circling = planes.items.filter((a) => a.circling).length;
  const red = place.jamming.items.filter((c) => c.tier === 'red').length;
  return (
    <div className="grid grid-cols-2 gap-4 md:grid-cols-3 lg:grid-cols-6">
      {place.counts.map((c) => (
        <Tile
          key={c.source}
          label={c.source === 'tracker' ? 'Ships a day, tracker' : 'Ships a day, IMF'}
          value={c.fresh ? shipsADay(c.per_day) : 'not read'}
          note={c.fresh && c.ratio !== null ? `${Math.round(c.ratio * 100)}% of normal (${shipsADay(c.normal_per_day)})` : c.newest ? `last count ${c.newest}` : undefined}
        />
      ))}
      <Tile
        label="Attacks, last 7 days"
        value={place.attacks ? (place.attacks_7d === null ? 'not read' : String(place.attacks_7d)) : 'no source'}
        note={place.attacks ? undefined : 'No free source lists them here'}
      />
      <Tile label="Military aircraft now" value={countWords(planes)} note={planes.read && circling > 0 ? `${circling} flying in circles` : undefined} />
      <Tile
        label="GPS jamming"
        value={place.jamming.read ? (red > 0 ? 'severe' : place.jamming.items.length > 0 ? 'some' : 'none seen') : 'not read'}
        note={place.jamming.read && place.jamming.items.length > 0 ? `${place.jamming.items.length} map cells, ${red} severe` : undefined}
      />
      <Tile label="Airspace warnings" value={countWords(place.airspace)} />
    </div>
  );
}

function Picked({ aircraft, attack, hull }: { aircraft: MilitaryAircraft | null; attack: ShipAttack | null; hull: SeenHull | null }) {
  if (aircraft)
    return (
      <p className="text-xs text-ink-dim">
        <span className="font-semibold text-ink">
          {aircraft.role}: {aircraft.type_name ?? aircraft.type_code ?? 'type unknown'}
        </span>
        {aircraft.operator && `, ${aircraft.operator}`}
        {aircraft.altitude_ft !== null && `, ${formatNumber(aircraft.altitude_ft, { decimals: 0 })} ft`}
        {aircraft.speed_kn !== null && `, ${aircraft.speed_kn} knots`}
        {aircraft.circling && '. Flying in circles for at least 20 minutes, which tankers and surveillance aircraft do routinely.'}
      </p>
    );
  if (attack)
    return (
      <p className="text-xs text-ink-dim">
        <span className="font-semibold text-ink">{attack.kind}</span>, <ClockTime value={attack.occurred_at} withDate seconds={false} />. {attack.report}
      </p>
    );
  if (hull)
    return (
      <p className="text-xs text-ink-dim">
        <span className="font-semibold text-ink">Ship of about {Math.round(hull.length_m)} metres</span>, <ClockTime value={hull.seen_at} withDate seconds={false} withZone />.{' '}
        {hullWords(hull)}.
      </p>
    );
  return <p className="text-xs text-ink-mute">Select a ship, an aircraft or a cross to read about it. Scroll to zoom, drag to move.</p>;
}

function MapSection({ place }: { place: PlacePage }) {
  const [shown, setShown] = React.useState<Record<LayerKey, boolean>>({ ships: true, attacks: true, aircraft: true, jamming: true, airspace: true });
  const [replaying, setReplaying] = React.useState(false);
  const [aircraft, setAircraft] = React.useState<MilitaryAircraft | null>(null);
  const [attack, setAttack] = React.useState<ShipAttack | null>(null);
  const [hull, setHull] = React.useState<SeenHull | null>(null);
  // One failed water leaves the others on the map; the section below says which was not read.
  const waters = useSWR<SearchedWater[]>(
    place.ship_areas.length ? ['place-waters', ...place.ship_areas] : null,
    async () => {
      const read = await Promise.allSettled(place.ship_areas.map((a) => fetcher(`/ships/areas/${a}`) as Promise<SearchedWater>));
      return read.flatMap((r) => (r.status === 'fulfilled' ? [r.value] : []));
    },
    { refreshInterval: POLL.rare },
  );
  const looked = (waters.data ?? []).filter((w) => w.passes.length > 0);
  const hulls = looked.flatMap(shipsSeen);
  const past = useSWR<PlaceReplay>(replaying ? `/places/${place.key}/replay?days=14` : null, fetcher, { revalidateOnFocus: false });
  const frames = past.data?.frames ?? [];
  const replay = useReplay(frames.length, 14_000);
  const frame = frames[replay.index ?? frames.length - 1];
  const layers: [LayerKey, string, string][] = [
    ['ships', 'Ships by satellite', !place.ship_areas.length ? 'not surveyed' : !waters.data ? '…' : looked.length ? String(hulls.length) : 'not read'],
    ['attacks', 'Attacks on ships, 30 days', place.attacks ? (place.attacks.read ? String(place.attacks.items.filter((a) => a.attack).length) : 'not read') : 'no source'],
    ['aircraft', 'Military aircraft', countWords(place.aircraft)],
    ['jamming', 'GPS jamming', countWords(place.jamming)],
    ['airspace', 'Airspace warnings', countWords(place.airspace)],
  ];
  return (
    <Section title={replaying ? 'Where ships were' : 'The map now'}>
      <div className="flex flex-wrap items-center gap-2 text-xs">
        {!replaying &&
          layers.map(([key, label, n]) => (
            <button
              key={key}
              type="button"
              aria-pressed={shown[key]}
              onClick={() => setShown((s) => ({ ...s, [key]: !s[key] }))}
              className={`rounded-md border px-2.5 py-1 ${shown[key] ? 'border-line-strong bg-raised text-ink' : 'border-line text-ink-mute'}`}
            >
              {label}: {n}
            </button>
          ))}
        <button type="button" onClick={() => setReplaying((v) => !v)} className="ml-auto rounded-md border border-accent/50 px-2.5 py-1 text-accent">
          {replaying ? 'Back to the map now' : 'Replay two weeks of ships'}
        </button>
      </div>
      <PlaceMap
        place={place}
        shown={shown}
        replayShips={replaying ? (frame?.ships ?? []) : null}
        hulls={hulls}
        onHull={(h) => {
          setAttack(null);
          setAircraft(null);
          setHull(h);
        }}
        onAircraft={(a) => {
          setAttack(null);
          setHull(null);
          setAircraft(a);
        }}
        onAttack={(a) => {
          setAircraft(null);
          setHull(null);
          setAttack(a);
        }}
      />
      {!replaying ? (
        <Picked aircraft={aircraft} attack={attack} hull={hull} />
      ) : failedWithout(past.error, past.data) ? (
        <PanelError what="the stored ship positions" onRetry={() => void past.mutate()} />
      ) : !past.data ? (
        <LoadingLines lines={2} label="Loading stored ship positions" />
      ) : (
        <div className="space-y-2 text-xs text-ink-dim">
          {frame ? (
            <>
              <p>
                <ClockTime value={frame.at} withDate seconds={false} withZone />: {frame.ships.length} ships, {frame.ships.filter((s) => s[2]).length} of them known
                tankers (amber).
              </p>
              <TimeScrubber replay={replay} count={frames.length} label="Time of the replay" valueText={frame.at} resetLabel="Last frame" />
            </>
          ) : (
            <p>{past.data.read ? 'The feed heard no ship here in these two weeks. Ships were there; no receiver was near.' : 'Not read: no ship positions are stored.'}</p>
          )}
          <p className="text-ink-mute">
            {past.data.note}
            {past.data.end && ` The last stored position is from ${past.data.end.slice(0, 10)}.`}
            {past.data.cut && ' There were too many ships to load, so the last frames are incomplete.'}
          </p>
        </div>
      )}
    </Section>
  );
}

function TrafficSection({ place }: { place: PlacePage }) {
  const events = CRISES[place.key] ?? [];
  const normal = place.counts.find((c) => c.source === 'portwatch')?.normal_per_day ?? null;
  const weeks = (source: 'portwatch' | 'tracker') => (place.history[source] ?? []).map((w) => ({ day: w.week_ending, value: w.per_day }));
  const first = weeks('portwatch')[0]?.day ?? '2025-01-01';
  const oil = place.prices?.oil ?? [];
  const recent = place.counts.find((c) => c.recent_ratio !== null);
  return (
    <Section title="Ships passing">
      <TimeChart
        title={`Ships a day through ${place.name}`}
        unit="weekly average"
        from={first}
        events={events}
        level={normal ? { value: normal, label: `normal: ${shipsADay(normal)}` } : null}
        lines={[
          { name: 'IMF PortWatch', points: weeks('portwatch'), main: true },
          { name: 'Hormuz tracker', points: weeks('tracker') },
        ]}
        format={(n) => (n >= 10 || n === 0 ? n.toFixed(0) : n.toFixed(1))}
      />
      {place.prices && (
        <>
          <TimeChart title="US gasoline price" unit="dollars a gallon, regular" from={first} events={events} lines={[{ name: 'average', points: place.prices.gasoline, main: true }]} format={(n) => `$${n.toFixed(2)}`} />
          <TimeChart title="Brent oil" unit="dollars a barrel" from={first} events={events} lines={[{ name: 'close', points: oil, main: true }]} format={(n) => `$${n.toFixed(0)}`} />
          <p className="max-w-prose text-xs text-ink-mute">The three charts share one time line. They show what moved together, not what caused what.</p>
        </>
      )}
      <p className="max-w-prose text-xs text-ink-mute">
        Normal is {place.normal_label}.
        {recent && place.recent_label && ` Against ${place.recent_label}, traffic is at ${Math.round((recent.recent_ratio ?? 0) * 100)}%.`} Sources: IMF PortWatch
        {place.history.tracker && ', hormuz.data-tracking.net (CC BY 4.0)'}
        {place.prices && ', US Energy Information Administration'}.
      </p>
    </Section>
  );
}

function Plant({ plant }: { plant: PlantHeat }) {
  const lit = (day: string) => plant.days.find((d) => d.day === day)?.lit;
  const pictures = plant.reference_pictures.map((p, i) => ({ ...p, when: i === 0 ? 'Before the war' : 'The first weeks', src: `/places/plants/${plant.key}-${p.day.replace(/-/g, '')}.webp` }));
  if (plant.picture_day)
    pictures.push({ day: plant.picture_day, lit: lit(plant.picture_day) ?? 0, when: 'Newest clear pass', src: `${getBaseUrl()}/places/plants/${plant.key}/picture?day=${plant.picture_day}` });
  return (
    <div className="space-y-3">
      <div>
        <h3 className="text-base font-semibold text-ink">{plant.name}</h3>
        <p className="max-w-prose text-sm text-ink-dim">
          {plantWords(plant)} {plant.what}
        </p>
      </div>
      <div className="grid gap-3 md:grid-cols-3">
        {pictures.map((p) => (
          <figure key={p.day} className="space-y-1">
            {/* eslint-disable-next-line @next/next/no-img-element -- stored pictures, already at the size shown */}
            <img src={p.src} alt={`${plant.name} from space on ${p.day}, ${p.lit} flare spots marked`} loading="lazy" className="w-full rounded-md border border-line" />
            <figcaption className="text-xs text-ink-dim">
              {p.when}, {p.day}: {p.lit} burning
            </figcaption>
          </figure>
        ))}
      </div>
      <TimeChart
        title={`Flare spots burning at ${plant.name}`}
        unit="each clear pass"
        from={plant.days[0]?.day ?? '2026-01-01'}
        events={CRISES.hormuz}
        level={{ value: plant.before, label: `before the war: ${Math.round(plant.before)}` }}
        lines={[{ name: 'burning', points: plant.days.map((d) => ({ day: d.day, value: d.lit })), main: true }]}
        format={(n) => n.toFixed(0)}
      />
    </div>
  );
}

function PlantSection({ place }: { place: PlacePage }) {
  if (!place.plants) return null;
  return (
    <Section title="Gas plants, seen from space">
      {!place.plants.read && <p className="text-sm text-ink-dim">Newer passes are not read at the moment. What follows ends at the last one read.</p>}
      {place.plants.items.map((p) => (
        <Plant key={p.key} plant={p} />
      ))}
      <p className="max-w-prose text-xs text-ink-mute">
        Infrared pictures: flames show orange, and a white frame marks each one counted. This is a sign of activity, not of output. A plant flares more when it stops
        suddenly, and one flare can serve several units. {place.plants.credit}.
      </p>
    </Section>
  );
}

function AttacksSection({ place }: { place: PlacePage }) {
  if (!place.attacks) return null;
  const attacks = place.attacks.items.filter((a) => a.attack);
  return (
    <Section title="Attacks on ships, last 30 days">
      {attacks.length === 0 ? (
        <p className="text-sm text-ink-dim">{emptyWords(place.attacks, 'None reported.')}</p>
      ) : (
        <ul className="divide-y divide-line">
          {attacks.slice(0, 12).map((a) => (
            <li key={a.incident_id} className="space-y-1 py-2 text-sm">
              <p className="text-ink">
                <span className="font-semibold">{a.kind}</span> on {shipWords(a.vessel_type)}, {a.place}
                {attackOutcome(a) && <span className="text-negative">: {attackOutcome(a)}</span>}
                <span className="ml-2 text-xs text-ink-mute">
                  <ClockTime value={a.occurred_at} withDate seconds={false} />
                </span>
              </p>
              <Disclosure label="the report">
                <p className="max-w-prose text-xs text-ink-dim">{a.report}</p>
              </Disclosure>
            </li>
          ))}
        </ul>
      )}
      {attacks.length > 12 && <p className="text-xs text-ink-mute">The 12 newest of {attacks.length}. All are on the map.</p>}
      <p className="text-xs text-ink-mute">{place.attacks.credit}</p>
    </Section>
  );
}

function SeaSection({ place }: { place: PlacePage }) {
  const { items, note, credit } = place.sea_warnings;
  return (
    <Section title="Official warnings to ships">
      {items.length === 0 ? (
        <p className="text-sm text-ink-dim">{emptyWords(place.sea_warnings, 'No current warning about danger here.')}</p>
      ) : (
        <ul className="divide-y divide-line">
          {items.slice(0, 10).map((w) => (
            <li key={w.warning_id} className="py-2">
              <Disclosure label={`${w.warning_id}${w.issued ? `, issued ${w.issued}` : ''}`}>
                <p className="max-w-prose whitespace-pre-line text-xs text-ink-dim">{w.text}</p>
              </Disclosure>
            </li>
          ))}
        </ul>
      )}
      <p className="text-xs text-ink-mute">
        {items.length > 10 && `The first 10 of ${items.length}. `}
        {note && `${note} `}
        {credit}
      </p>
    </Section>
  );
}

function SkySection({ place }: { place: PlacePage }) {
  const outages = place.blackouts;
  return (
    <div className="grid gap-8 md:grid-cols-2">
      <Section title="Airspace">
        {place.airspace.items.length === 0 ? (
          <p className="text-sm text-ink-dim">{emptyWords(place.airspace, 'No active warning to airlines covers this area.')}</p>
        ) : (
          <ul className="space-y-1.5 text-sm">
            {place.airspace.items.map((w) => (
              <li key={w.title}>
                {w.link?.startsWith('https://') ? (
                  <a href={w.link} target="_blank" rel="noreferrer" className="text-ink underline decoration-line-strong underline-offset-2 hover:text-accent">
                    {w.title}
                  </a>
                ) : (
                  <span className="text-ink">{w.title}</span>
                )}
                {w.valid_until && <span className="text-xs text-ink-mute"> until {w.valid_until}</span>}
              </li>
            ))}
          </ul>
        )}
        <p className="text-xs text-ink-mute">{place.airspace.credit}. Advice to airlines about where not to fly.</p>
      </Section>
      <Section title="Internet blackouts">
        {outages.items.length === 0 ? (
          <p className="text-sm text-ink-dim">{emptyWords(outages, `None in the last 24 hours in ${Object.values(place.countries).join(', ')}.`)}</p>
        ) : (
          <ul className="space-y-1.5 text-sm">
            {outages.items.map((b) => (
              <li key={b.country_code} className="text-ink">
                {b.country}: {b.drop_pct !== null ? `down ${Math.round(b.drop_pct)}%` : b.level}
                <span className="ml-2 text-xs text-ink-mute">
                  since <ClockTime value={b.since} withDate seconds={false} />
                </span>
              </li>
            ))}
          </ul>
        )}
        <p className="text-xs text-ink-mute">
          {outages.credit}. {outages.note}
        </p>
      </Section>
    </div>
  );
}

export default function PlaceView({ placeKey }: { placeKey: string }) {
  const url = `/places/${placeKey}`;
  const { data: place, error, mutate } = useSWR<PlacePage>(url, fetcher, { refreshInterval: POLL.rare });
  return (
    <div className="flex w-full flex-col gap-8 pb-8">
      <PageHeader
        title={place?.name ?? 'Sensitive place'}
        description={place?.why ?? 'What is happening there now, against what is normal.'}
        related={[
          { href: '/places', label: 'All places' },
          { href: '/intel', label: 'World map' },
        ]}
      />
      {failedWithout(error, place) ? (
        <PanelError what="this place" onRetry={() => void mutate()} />
      ) : !place ? (
        <LoadingLines lines={8} label="Loading this place" />
      ) : (
        <>
          <VerdictLine place={place} />
          <Tiles place={place} />
          <MapSection place={place} />
          <ShipsSection areas={place.ship_areas} />
          <TrafficSection place={place} />
          <PlantSection place={place} />
          <AttacksSection place={place} />
          <SeaSection place={place} />
          <SkySection place={place} />
          <Updated source={url} pollMs={POLL.rare} />
        </>
      )}
    </div>
  );
}
